//! Shared integration test harness: builds the real router against a real
//! Postgres database (provisioned per test by `#[sqlx::test]`) and drives it
//! through the full HTTP stack, including Pubky AuthToken auth.
#![allow(dead_code)]

pub mod attestor_records;
pub mod connector_provider;
pub mod fx_feed;
pub mod lock_order;
pub mod paykit_review;
pub mod paykit_server_67_75;
pub mod paykit_server_u4;
pub mod review_orders;
pub mod shopify_fake;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::Router;
use chrono::{DateTime, Utc};
use http_body_util::BodyExt;
use pubky_common::auth::AuthToken;
use pubky_common::capabilities::Capability;
use pubky_common::crypto::Keypair;
use serde_json::{json, Value};
use sqlx::PgPool;
use tower::util::ServiceExt;

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use marketplace_service::attestor::Attestor;
use marketplace_service::clock::{AdjustableClock, Clock};
use marketplace_service::config::Config;
use marketplace_service::grant::test_support::GrantTestAuthority;
use marketplace_service::homeserver::{HomeserverListingClient, HttpHomeserverClient};
use marketplace_service::http::build_router;
use marketplace_service::locks::{
    LocksClientBinding, LocksKeys, LocksLifecycleClient, LocksLookupOutcome, LocksRuntime,
};
use marketplace_service::payments::{
    paykit_signature_preimage, PaykitApi, PaykitClient, PaykitStatusOutcome, PaykitStatusSource,
    PaymentsRuntime, PaypalIpnVerifier, SellerSecretCipher,
};
use marketplace_service::pickup::PickupKeys;
use marketplace_service::AppState;
use tokio::sync::{Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard};

/// The fixed test instant used by the TypeScript prototype suite.
pub const NOW: &str = "2026-08-19T22:00:00Z";
pub const REGISTER_COMMAND_ID: &str = "018f47d2-6a27-7c23-a49d-6b21bb770120";

pub struct TestApp {
    pub router: Router,
    pub pool: PgPool,
    pub clock: Arc<AdjustableClock>,
    pub state: AppState,
}

pub async fn test_app(pool: PgPool) -> TestApp {
    test_app_with_config(pool, Config::for_tests()).await
}

pub async fn test_app_with_config(pool: PgPool, config: Config) -> TestApp {
    test_app_full(pool, config, None).await
}

/// Deterministic attestor identity for tests (secret and order salt as the
/// production env vars would carry them, hex).
pub const TEST_ATTESTOR_SECRET: &str =
    "0707070707070707070707070707070707070707070707070707070707070707";
pub const TEST_ATTESTOR_SALT: &str =
    "4242424242424242424242424242424242424242424242424242424242424242";

pub fn test_attestor() -> Arc<Attestor> {
    Arc::new(Attestor::from_hex(TEST_ATTESTOR_SECRET, TEST_ATTESTOR_SALT).expect("test attestor"))
}

pub async fn test_app_with_attestor(pool: PgPool) -> TestApp {
    test_app_full(pool, Config::for_tests(), Some(test_attestor())).await
}

pub async fn test_app_with_grant(pool: PgPool) -> (TestApp, GrantTestAuthority) {
    test_app_with_grant_authority(
        pool,
        GrantTestAuthority::generate(Config::for_tests().session_ttl_seconds),
    )
    .await
}

pub async fn test_app_with_grant_authority(
    pool: PgPool,
    authority: GrantTestAuthority,
) -> (TestApp, GrantTestAuthority) {
    let now: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let state = AppState::new(pool.clone(), clock.clone(), Config::for_tests())
        .with_homeserver(Some(Arc::new(CommandMirrorHomeserver)))
        .with_grant(Some(authority.runtime.clone()));
    (
        TestApp {
            router: build_router(state.clone()).layer(
                axum::extract::connect_info::MockConnectInfo(
                    "127.0.0.1:41000"
                        .parse::<std::net::SocketAddr>()
                        .expect("test peer address"),
                ),
            ),
            pool,
            clock,
            state,
        },
        authority,
    )
}

static REFUSAL_AUDIT_WRITER_LOGIN: AsyncMutex<()> = AsyncMutex::const_new(());
static REFUSAL_AUDIT_RETENTION_LOGIN: AsyncMutex<()> = AsyncMutex::const_new(());

pub struct RefusalAuditWriterLogin {
    pub url: String,
    _guard: AsyncMutexGuard<'static, ()>,
}

pub struct RefusalAuditRetentionLogin {
    pub url: String,
    _guard: AsyncMutexGuard<'static, ()>,
}

/// Host and port from `DATABASE_URL`. Named logins must use the same server
/// as `#[sqlx::test]`. CI publishes Postgres on localhost:5432; a local gate
/// may publish it on another port when 5432 is already taken.
pub fn test_pg_authority() -> String {
    let url = std::env::var("DATABASE_URL").unwrap_or_default();
    let after_at = url.rsplit_once('@').map(|(_, rest)| rest).unwrap_or("");
    let authority = after_at.split(['/', '?']).next().unwrap_or("");
    if authority.contains(':') {
        authority.to_string()
    } else if !authority.is_empty() {
        format!("{authority}:5432")
    } else {
        "localhost:5432".to_string()
    }
}

async fn claim_named_login(
    pool: &PgPool,
    role: &str,
    guard: AsyncMutexGuard<'static, ()>,
) -> (String, AsyncMutexGuard<'static, ()>) {
    let database: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(pool)
        .await
        .expect("database name");
    let password = format!("test-only-{}", uuid::Uuid::new_v4());
    sqlx::query(&format!(
        "ALTER ROLE {role} PASSWORD '{}'",
        password.replace('\'', "''")
    ))
    .execute(pool)
    .await
    .expect("set isolated test login password");
    let quoted_database = format!("\"{}\"", database.replace('"', "\"\""));
    sqlx::query(&format!(
        "GRANT CONNECT ON DATABASE {quoted_database} TO {role}"
    ))
    .execute(pool)
    .await
    .expect("grant test database connect");
    (
        format!(
            "postgres://{role}:{password}@{}/{database}",
            test_pg_authority()
        ),
        guard,
    )
}

pub async fn claim_refusal_audit_writer_login(pool: &PgPool) -> RefusalAuditWriterLogin {
    let (url, guard) = claim_named_login(
        pool,
        "marketplace_refusal_audit_writer_login",
        REFUSAL_AUDIT_WRITER_LOGIN.lock().await,
    )
    .await;
    RefusalAuditWriterLogin { url, _guard: guard }
}

pub async fn claim_refusal_audit_retention_login(pool: &PgPool) -> RefusalAuditRetentionLogin {
    let (url, guard) = claim_named_login(
        pool,
        "marketplace_refusal_audit_retention",
        REFUSAL_AUDIT_RETENTION_LOGIN.lock().await,
    )
    .await;
    RefusalAuditRetentionLogin { url, _guard: guard }
}

/// 0032 is fail-closed on retention `CONNECTION LIMIT 1`. 0037 raises that
/// cluster-global limit to 2, so a later catalog replay of 0032 aborts
/// unless the 0032-era limit is restored first.
pub async fn restore_0032_retention_connlimit(pool: &PgPool) {
    sqlx::query(
        "DO $restore$
         BEGIN
           IF EXISTS (
             SELECT 1 FROM pg_catalog.pg_roles
             WHERE rolname = 'marketplace_refusal_audit_retention'
           ) THEN
             ALTER ROLE marketplace_refusal_audit_retention CONNECTION LIMIT 1;
           END IF;
         END $restore$;",
    )
    .execute(pool)
    .await
    .expect("restore 0032-era retention CONNECTION LIMIT");
}

pub async fn pool_with_limit(url: &str, max_connections: u32) -> PgPool {
    let mut last_error = None;
    for _ in 0..20 {
        match sqlx::postgres::PgPoolOptions::new()
            .max_connections(max_connections)
            .min_connections(0)
            .acquire_timeout(std::time::Duration::from_millis(100))
            .idle_timeout(Some(std::time::Duration::from_secs(60)))
            .connect(url)
            .await
        {
            Ok(pool) => return pool,
            Err(error) => {
                last_error = Some(error);
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    }
    panic!("named login connects: {last_error:?}")
}

pub async fn test_app_full(
    pool: PgPool,
    config: Config,
    attestor: Option<Arc<Attestor>>,
) -> TestApp {
    let now: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let state = AppState::new(pool.clone(), clock.clone(), config)
        .with_attestor(attestor)
        .with_homeserver(Some(Arc::new(CommandMirrorHomeserver)));
    TestApp {
        router: build_router(state.clone()),
        pool,
        clock,
        state,
    }
}

pub async fn test_app_without_homeserver(pool: PgPool) -> TestApp {
    let now: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let state = AppState::new(pool.clone(), clock.clone(), Config::for_tests());
    TestApp {
        router: build_router(state.clone()),
        pool,
        clock,
        state,
    }
}

/// Deterministic test keys for the Locks correlation store (distinct
/// encryption and HMAC keys, as production requires).
pub const TEST_LOCKS_ENCRYPTION_KEY: &str =
    "1111111111111111111111111111111111111111111111111111111111111111";
pub const TEST_LOCKS_HMAC_KEY: &str =
    "2222222222222222222222222222222222222222222222222222222222222222";

/// A canonical Locks bundle id (26-character Crockford base32 of 16 bytes).
pub const TEST_BUNDLE_ID: &str = "000G40R40M30E209185GR38E1W";
/// A canonical Locks lock id (52-character Crockford base32).
pub const TEST_LOCK_ID: &str = "000G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RFG";

pub fn test_locks_keys() -> LocksKeys {
    LocksKeys::from_hex(TEST_LOCKS_ENCRYPTION_KEY, TEST_LOCKS_HMAC_KEY)
        .expect("test locks keys parse")
}

/// Deterministic test keys for the pickup-details seal (distinct from the
/// Locks key material, as production requires).
pub const TEST_PICKUP_ENCRYPTION_KEY: &str =
    "3333333333333333333333333333333333333333333333333333333333333333";
/// The previous key for dual-key rotation tests.
pub const TEST_PICKUP_PREVIOUS_ENCRYPTION_KEY: &str =
    "4444444444444444444444444444444444444444444444444444444444444444";

pub fn test_pickup_keys() -> Arc<PickupKeys> {
    Arc::new(PickupKeys::from_hex(TEST_PICKUP_ENCRYPTION_KEY, None).expect("test pickup keys"))
}

pub fn test_pickup_keys_with_previous() -> Arc<PickupKeys> {
    Arc::new(
        PickupKeys::from_hex(
            TEST_PICKUP_ENCRYPTION_KEY,
            Some(TEST_PICKUP_PREVIOUS_ENCRYPTION_KEY),
        )
        .expect("test pickup keys with previous"),
    )
}

// ---------------------------------------------------------------------------
// Tracing capture (alert-log assertions)
// ---------------------------------------------------------------------------

struct LogWriter(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("log buffer lock")
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn log_buffer() -> Arc<Mutex<Vec<u8>>> {
    static BUFFER: std::sync::OnceLock<Arc<Mutex<Vec<u8>>>> = std::sync::OnceLock::new();
    BUFFER
        .get_or_init(|| Arc::new(Mutex::new(Vec::new())))
        .clone()
}

/// Installs the process-global tracing subscriber writing into a shared
/// buffer (first call wins; later calls are no-ops). Wall-clock timestamps
/// are omitted so microsecond digits cannot produce false substring hits in
/// negative log assertions. Tests assert on distinctive markers
/// (order/invoice ids), never on global ordering.
pub fn install_log_capture() {
    let _ = tracing_subscriber::fmt()
        .with_writer(|| LogWriter(log_buffer()))
        .with_ansi(false)
        .without_time()
        .try_init();
}

pub fn captured_logs() -> String {
    String::from_utf8_lossy(&log_buffer().lock().expect("log buffer lock").clone()).into_owned()
}

/// A `Config::for_tests` variant with the sandbox deployment boundary off,
/// so pickup commands and the buyer reveal are permitted.
pub fn config_durable() -> Config {
    let mut config = Config::for_tests();
    config.sandbox_payments_enabled = false;
    config
}

/// A test app with the pickup seal configured. `sandbox` steers the
/// deployment boundary: pickup writes and reveals are refused while it is
/// on (the flag-toggle window tests rebuild the app on the same pool).
pub async fn test_app_with_pickup(pool: PgPool, sandbox: bool) -> TestApp {
    let mut config = config_durable();
    config.sandbox_payments_enabled = sandbox;
    let now: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let locks = Arc::new(LocksRuntime {
        keys: test_locks_keys(),
        client: Arc::new(FakeLocksClient::default()),
    });
    let state = AppState::new(pool.clone(), clock.clone(), config)
        .with_locks(Some(locks))
        .with_homeserver(Some(Arc::new(TestLocksHomeserver)))
        .with_pickup(Some(test_pickup_keys()));
    TestApp {
        router: build_router(state.clone()),
        pool,
        clock,
        state,
    }
}

/// A test app with pickup sealing AND the payments runtime (sandbox off):
/// orders confirm through a verified PayPal IPN, so their pinned adapter is a
/// real rail and the buyer reveal is permitted. Pickup orders carry no Locks
/// policy (a Locks listing is digital-only), so PayPal is their confirmation
/// seam.
pub async fn test_app_with_pickup_and_paypal(pool: PgPool) -> TestApp {
    let now: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let state = AppState::new(pool.clone(), clock.clone(), config_durable())
        .with_payments(Some(fake_payments_runtime().await))
        .with_homeserver(Some(Arc::new(CommandMirrorHomeserver)))
        .with_pickup(Some(test_pickup_keys()));
    TestApp {
        router: build_router(state.clone()),
        pool,
        clock,
        state,
    }
}

/// The payments runtime wired to the fake PayPal IPN verifier and fake Paykit.
pub async fn fake_payments_runtime() -> Arc<PaymentsRuntime> {
    let ipn = spawn_fake_paypal_ipn().await;
    let paykit = spawn_fake_paykit().await;
    Arc::new(PaymentsRuntime {
        secret_cipher: SellerSecretCipher::from_hex(TEST_SELLER_SECRET_KEY)
            .expect("test seller secret key parses"),
        paykit: Some(
            PaykitClient::new(&paykit.base_url, TEST_PAYKIT_SIGNING_SEED)
                .expect("fake paykit client builds")
                .with_api(PaykitApi::Fork),
        ),
        paypal_ipn: PaypalIpnVerifier::new(&ipn.base_url).expect("fake ipn verifier builds"),
    })
}

/// Binds a pending order to the PayPal method the way the buyer does: the
/// seller's PayPal email is configured, then the buyer binds. Returns the
/// order's exact total in minor units, the figure the IPN must report.
pub async fn bind_paypal_method(
    app: &TestApp,
    seller: &TestActor,
    buyer: &TestActor,
    order_id: &str,
) -> i64 {
    let (status, body) = send(
        app.router.clone(),
        "PUT",
        "/v0/sellers/me/payment-config",
        Some(&seller.token),
        &json!({ "bitcoin_enabled": false, "paypal_merchant_email": "merchant@example.com" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "payment config failed: {body}");
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&buyer.token),
        &json!({ "method": "paypal" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "paypal bind failed: {body}");
    let (status, order) = send(
        app.router.clone(),
        "GET",
        &format!("/v1/orders/{order_id}"),
        Some(&buyer.token),
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "order read failed: {order}");
    order["total"]["amount_minor"]
        .as_i64()
        .expect("order total")
}

/// Delivers a verified `completed.ipn` for `total_minor` and returns the
/// HTTP status PayPal would see. `payment_txn` is the IPN's `txn_id`.
pub async fn post_completed_ipn(
    app: &TestApp,
    order_id: &str,
    payment_txn: &str,
    total_minor: i64,
) -> StatusCode {
    let gross = format!("{}.{:02}", total_minor / 100, total_minor % 100);
    let path = format!(
        "{}/tests/fixtures/paypal_ipn/completed.ipn",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (field, value) in url::form_urlencoded::parse(text.trim_end().as_bytes()) {
        let value = match field.as_ref() {
            _ if value == "{{ORDER_ID}}" => order_id.to_string(),
            "txn_id" => payment_txn.to_string(),
            "mc_gross" | "payment_gross" => gross.clone(),
            _ => value.into_owned(),
        };
        serializer.append_pair(&field, &value);
    }
    let (status, _) = send_bytes(
        app.router.clone(),
        "POST",
        "/v0/paypal/ipn",
        serializer.finish().into_bytes(),
    )
    .await;
    status
}

/// Confirms a pending order's payment the way PayPal does: bind the PayPal
/// method, then a verified completed IPN for the order's exact total arrives.
pub async fn confirm_via_paypal(
    app: &TestApp,
    seller: &TestActor,
    buyer: &TestActor,
    order_id: &str,
    payment_txn: &str,
) {
    let total_minor = bind_paypal_method(app, seller, buyer, order_id).await;
    let status = post_completed_ipn(app, order_id, payment_txn, total_minor).await;
    assert_eq!(status, StatusCode::OK, "completed IPN was not accepted");
}

/// Programmable Lock Server lifecycle double for tests. Outcomes are keyed
/// by bundle id; a lifecycle the test never announced is `NotFound`, exactly
/// what the real route reports for an unsubmitted bundle. This type exists
/// only in the test harness — production constructs the HTTP client alone.
#[derive(Default)]
pub struct FakeLocksClient {
    outcomes: Mutex<HashMap<String, LocksLookupOutcome>>,
    lookups: Mutex<Vec<(String, String)>>,
    parked: Mutex<Option<Arc<tokio::sync::Notify>>>,
}

impl FakeLocksClient {
    pub fn set_outcome(&self, bundle_id: &str, outcome: LocksLookupOutcome) {
        self.outcomes
            .lock()
            .expect("fake outcomes lock")
            .insert(bundle_id.to_string(), outcome);
    }

    /// Scripts a completed task whose echoed `client_binding` equals the
    /// terms the service prepared for `payment_id`, in the Lock Server's own
    /// form (`pubky<creator>/pub/...`). Tests that are not about the binding
    /// use it to model a Lock Server holding the bundle the Shop submitted;
    /// tests of the binding script `LocksClientBinding` values directly.
    pub async fn complete_matching(&self, pool: &PgPool, bundle_id: &str, payment_id: &str) {
        let payment_uuid: uuid::Uuid = payment_id.parse().expect("payment id is a uuid");
        let (reference, resource, criterion): (Vec<u8>, Vec<u8>, String) = sqlx::query_as(
            "SELECT client_reference_ciphertext, expected_resource_ciphertext, criterion_id \
             FROM payment_locks_correlations WHERE payment_id = $1",
        )
        .bind(payment_uuid)
        .fetch_one(pool)
        .await
        .expect("the payment has a prepared correlation");
        let expected = test_locks_keys()
            .open_expected_binding(payment_uuid, &reference, &resource, &criterion)
            .expect("the prepared binding opens under the test keys");
        self.set_outcome(
            bundle_id,
            LocksLookupOutcome::Completed(Some(LocksClientBinding {
                client_reference: expected.client_reference,
                pubky_lock_resource: format!("pubky{}", expected.lock_resource),
                criterion_ids: vec![expected.criterion_id],
            })),
        );
    }

    /// Parks the next lookup after it is recorded and before it answers, until
    /// the returned handle is notified: the Lock Server response is then in
    /// flight while the test advances the clock, sweeps windows or runs a
    /// second pass. Later lookups answer immediately.
    pub fn park_next_lookup(&self) -> Arc<tokio::sync::Notify> {
        let release = Arc::new(tokio::sync::Notify::new());
        *self.parked.lock().expect("fake park lock") = Some(release.clone());
        release
    }

    pub fn lookup_count(&self) -> usize {
        self.lookups.lock().expect("fake lookups lock").len()
    }

    /// The `(creator, bundle_id)` pairs the service actually sent upstream.
    pub fn lookups(&self) -> Vec<(String, String)> {
        self.lookups.lock().expect("fake lookups lock").clone()
    }
}

impl LocksLifecycleClient for FakeLocksClient {
    fn lookup<'a>(
        &'a self,
        creator: &'a str,
        bundle_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = LocksLookupOutcome> + Send + 'a>> {
        Box::pin(async move {
            self.lookups
                .lock()
                .expect("fake lookups lock")
                .push((creator.to_string(), bundle_id.to_string()));
            let parked = self.parked.lock().expect("fake park lock").take();
            if let Some(release) = parked {
                release.notified().await;
            }
            self.outcomes
                .lock()
                .expect("fake outcomes lock")
                .get(bundle_id)
                .cloned()
                .unwrap_or(LocksLookupOutcome::NotFound)
        })
    }
}

/// A test app with Locks verification enabled, driven by the programmable
/// fake lifecycle client.
pub async fn test_app_with_locks(pool: PgPool) -> (TestApp, Arc<FakeLocksClient>) {
    let now: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let fake = Arc::new(FakeLocksClient::default());
    let runtime = Arc::new(LocksRuntime {
        keys: test_locks_keys(),
        client: fake.clone(),
    });
    let state = AppState::new(pool.clone(), clock.clone(), Config::for_tests())
        .with_locks(Some(runtime))
        .with_homeserver(Some(Arc::new(TestLocksHomeserver)));
    (
        TestApp {
            router: build_router(state.clone()),
            pool,
            clock,
            state,
        },
        fake,
    )
}

/// The canonical addressed lock resource for a seller's test lock.
pub fn lock_resource_for(seller_pubky: &str) -> String {
    lock_resource_for_payment(seller_pubky, 13_700, "USD")
}

pub fn lock_resource_for_payment(seller_pubky: &str, amount: i64, asset: &str) -> String {
    let document = lock_document_for(seller_pubky, amount, asset);
    let lock: marketplace_service::content_lock::ContentLock =
        serde_json::from_value(document).expect("test lock document matches the upstream schema");
    let lock_id = lock.lock_id().expect("test lock canonicalizes");
    format!("{seller_pubky}/pub/locks.app/{lock_id}.json")
}

/// A full upstream-shaped content-lock document: every field upstream's
/// strict typed `ContentLock` requires (`pubky/locks@ba49a777:locks-core/src/lock_policy.rs:35-59`),
/// with the creator and recipient already in normalized `pubky<z32>` form,
/// so the raw canonical bytes equal the typed canonical bytes.
pub fn lock_document_for(seller_pubky: &str, amount: i64, asset: &str) -> Value {
    json!({
        "version": 1,
        "creator": format!("pubky{seller_pubky}"),
        "primary_resource": {
            "path": "/priv/locks.app/content/post.json",
            "hash": "0W3GE1R70W3GE1R70W3GE1R70W3GE1R70W3GE1R70W3GE1R70W3G",
            "content_type": "application/json",
            "size": 5,
        },
        "criteria": [{
            "criterion_id": "paykit",
            "verifier_type": "paykit-payment",
            "params": {
                "amount": amount.to_string(),
                "asset": asset,
                "recipient_pubky": format!("pubky{seller_pubky}"),
            },
        }],
        "lock_logic": { "type": "all", "criteria": ["paykit"] },
        "access_policy": { "requested_credential_ttl_seconds": 900 },
        "lock_server": { "override": null },
        "created_at": "2026-05-29T12:00:00Z",
    })
}

/// The content-lock-serving homeserver double used by every Locks-enabled
/// test app: it answers `fetch_content_lock` for exactly the resources
/// [`lock_resource_for_payment`] derives at the listed `(amount, asset)`
/// fixtures, and serves listing records as [`CommandMirrorHomeserver`] does.
pub fn test_locks_homeserver() -> Arc<dyn HomeserverListingClient> {
    Arc::new(TestLocksHomeserver)
}

struct TestLocksHomeserver;

impl HomeserverListingClient for TestLocksHomeserver {
    fn fetch_listing<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        CommandMirrorHomeserver.fetch_listing(seller_pubky, listing_id)
    }

    fn fetch_listing_raw<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverRawFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        CommandMirrorHomeserver.fetch_listing_raw(seller_pubky, listing_id)
    }

    fn fetch_drop<'a>(
        &'a self,
        _seller_pubky: &'a str,
        _drop_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { marketplace_service::homeserver::HomeserverFetchOutcome::NotFound })
    }

    fn fetch_content_lock<'a>(
        &'a self,
        creator_pubky: &'a str,
        content_path: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            for (amount, asset) in [(13_700, "USD"), (12_500, "USD"), (25_000, "USD")] {
                let resource = lock_resource_for_payment(creator_pubky, amount, asset);
                if resource.strip_prefix(creator_pubky) == Some(content_path) {
                    return marketplace_service::homeserver::HomeserverFetchOutcome::Found(
                        lock_document_for(creator_pubky, amount, asset),
                    );
                }
            }
            marketplace_service::homeserver::HomeserverFetchOutcome::NotFound
        })
    }
}

type HomeserverRecordMap = Arc<Mutex<HashMap<(String, String), Value>>>;

fn command_mirror_records() -> &'static Mutex<HashMap<(String, String), Value>> {
    static RECORDS: std::sync::OnceLock<Mutex<HashMap<(String, String), Value>>> =
        std::sync::OnceLock::new();
    RECORDS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub struct CommandMirrorHomeserver;

impl HomeserverListingClient for CommandMirrorHomeserver {
    fn fetch_listing<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            command_mirror_records()
                .lock()
                .expect("command mirror records lock")
                .get(&(seller_pubky.to_string(), listing_id.to_string()))
                .cloned()
                .map(marketplace_service::homeserver::HomeserverFetchOutcome::Found)
                .unwrap_or(marketplace_service::homeserver::HomeserverFetchOutcome::NotFound)
        })
    }

    fn fetch_listing_raw<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverRawFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let record = command_mirror_records()
                .lock()
                .expect("command mirror records lock")
                .get(&(seller_pubky.to_string(), listing_id.to_string()))
                .cloned();
            match record {
                Some(record) => marketplace_service::homeserver::HomeserverRawFetchOutcome::Found(
                    serde_json::to_vec(&record).expect("command mirror record serializes"),
                ),
                None => marketplace_service::homeserver::HomeserverRawFetchOutcome::NotFound,
            }
        })
    }

    fn fetch_drop<'a>(
        &'a self,
        _seller_pubky: &'a str,
        _drop_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { marketplace_service::homeserver::HomeserverFetchOutcome::NotFound })
    }

    fn fetch_content_lock<'a>(
        &'a self,
        _creator_pubky: &'a str,
        _content_path: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { marketplace_service::homeserver::HomeserverFetchOutcome::NotFound })
    }
}

/// A minimal local homeserver double: a real axum listener serving canonical
/// camelCase listing and drop records at the production paths, keyed by the
/// `pubky-host` header and record id — exactly how the real homeserver
/// addresses seller-owned records. Tests reach it through the REAL
/// [`HttpHomeserverClient`], so header handling, status mapping, and JSON
/// parsing are exercised end to end.
pub struct FakeHomeserver {
    shops: Arc<Mutex<HashMap<String, Value>>>,
    profiles: HomeserverProfileMap,
    records: HomeserverRecordMap,
    drop_records: HomeserverRecordMap,
    events: HomeserverEventLog,
    delay_ms: Arc<std::sync::atomic::AtomicU64>,
    failing: HomeserverFailingRecords,
    throttled: HomeserverThrottledStreams,
    pub base_url: String,
}

/// Users whose `/events-stream` answers 429, each with the `Retry-After`
/// header to send (none when `None`), and every stream request the
/// homeserver received per user.
#[derive(Default)]
pub struct HomeserverThrottle {
    users: HashMap<String, Option<String>>,
    requests: HashMap<String, usize>,
}

type HomeserverThrottledStreams = Arc<Mutex<HomeserverThrottle>>;

/// The exact bytes of each seller's shipping profile records, by
/// `(seller, profile_id)`.
type HomeserverProfileMap = Arc<Mutex<HashMap<(String, String), Vec<u8>>>>;

/// Records whose fetch answers 500, as a failing homeserver would.
type HomeserverFailingRecords = Arc<Mutex<std::collections::HashSet<(String, String)>>>;

/// The homeserver's event table: users it hosts and every write, in cursor
/// order. `/events-stream` serves it the way
/// `pubky-homeserver/src/client_server/routes/events.rs` does.
#[derive(Default)]
pub struct FakeEventLog {
    hosted: std::collections::HashSet<String>,
    entries: Vec<FakeEvent>,
    next_cursor: u64,
}

#[derive(Clone)]
struct FakeEvent {
    user: String,
    kind: &'static str,
    path: String,
    cursor: u64,
}

type HomeserverEventLog = Arc<Mutex<FakeEventLog>>;

impl FakeEventLog {
    fn record(&mut self, user: &str, kind: &'static str, path: String) {
        self.hosted.insert(user.to_string());
        self.next_cursor += 1;
        self.entries.push(FakeEvent {
            user: user.to_string(),
            kind,
            path,
            cursor: self.next_cursor,
        });
    }
}

impl FakeHomeserver {
    pub fn put_record(&self, seller_pubky: &str, listing_id: &str, mut record: Value) {
        record["recordType"] = json!("listing");
        record["schemaVersion"] = json!(1);
        record["ownerPubky"] = json!(seller_pubky);
        record["listingId"] = json!(listing_id);
        self.records
            .lock()
            .expect("fake homeserver records lock")
            .insert((seller_pubky.to_string(), listing_id.to_string()), record);
        self.events.lock().expect("fake event log lock").record(
            seller_pubky,
            "PUT",
            format!("/pub/pubky.app/marketplace/v1/listings/{listing_id}"),
        );
    }

    /// Publishes the record a seller writes before issuing this
    /// `listing.register` command.
    pub fn publish_registration(&self, command: &Value) {
        let (seller_pubky, listing_id, record) =
            registration_record(command).expect("a listing.register command");
        self.put_record(&seller_pubky, &listing_id, record);
    }

    /// The seller deletes the record: the fetch 404s and the event stream
    /// gains a `DEL`.
    pub fn delete_record(&self, seller_pubky: &str, listing_id: &str) {
        self.records
            .lock()
            .expect("fake homeserver records lock")
            .remove(&(seller_pubky.to_string(), listing_id.to_string()));
        self.events.lock().expect("fake event log lock").record(
            seller_pubky,
            "DEL",
            format!("/pub/pubky.app/marketplace/v1/listings/{listing_id}"),
        );
    }

    /// A record removed without the homeserver recording its delete: the
    /// fetch 404s but no `DEL` exists.
    pub fn drop_record_silently(&self, seller_pubky: &str, listing_id: &str) {
        self.records
            .lock()
            .expect("fake homeserver records lock")
            .remove(&(seller_pubky.to_string(), listing_id.to_string()));
    }

    /// Answers 500 for this record's fetch until [`Self::heal_record`].
    pub fn fail_record(&self, seller_pubky: &str, listing_id: &str) {
        self.failing
            .lock()
            .expect("fake homeserver failing lock")
            .insert((seller_pubky.to_string(), listing_id.to_string()));
    }

    pub fn heal_record(&self, seller_pubky: &str, listing_id: &str) {
        self.failing
            .lock()
            .expect("fake homeserver failing lock")
            .remove(&(seller_pubky.to_string(), listing_id.to_string()));
    }

    /// Delays every response, as a slow homeserver would.
    pub fn set_delay(&self, delay: std::time::Duration) {
        self.delay_ms.store(
            delay.as_millis() as u64,
            std::sync::atomic::Ordering::SeqCst,
        );
    }

    /// Writes an unrelated file so the user is hosted with some history.
    pub fn put_other_file(&self, user: &str, path: &str) {
        self.events
            .lock()
            .expect("fake event log lock")
            .record(user, "PUT", path.to_string());
    }

    /// Publishes a shipping profile record and returns the SHA-256 (lowercase
    /// hex) of the bytes served, which is what a buyer pins.
    pub fn put_shipping_profile(
        &self,
        seller_pubky: &str,
        profile_id: &str,
        record: &Value,
    ) -> String {
        let bytes = serde_json::to_vec(record).expect("shipping profile serializes");
        let sha256 = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&bytes));
        self.profiles
            .lock()
            .expect("fake homeserver profiles lock")
            .insert((seller_pubky.to_string(), profile_id.to_string()), bytes);
        sha256
    }

    pub fn delete_shipping_profile(&self, seller_pubky: &str, profile_id: &str) {
        self.profiles
            .lock()
            .expect("fake homeserver profiles lock")
            .remove(&(seller_pubky.to_string(), profile_id.to_string()));
    }

    /// Answers 500 for this profile's fetch until [`Self::heal_record`].
    pub fn fail_shipping_profile(&self, seller_pubky: &str, profile_id: &str) {
        self.fail_record(seller_pubky, profile_id);
    }

    /// Publishes the seller's shop record at `shop.json`.
    pub fn put_shop_record(&self, seller_pubky: &str, record: Value) {
        self.shops
            .lock()
            .expect("fake homeserver shops lock")
            .insert(seller_pubky.to_string(), record);
    }

    pub fn delete_shop_record(&self, seller_pubky: &str) {
        self.shops
            .lock()
            .expect("fake homeserver shops lock")
            .remove(seller_pubky);
    }

    /// Answers 500 for this seller's shop record until [`Self::heal_shop_record`].
    pub fn fail_shop_record(&self, seller_pubky: &str) {
        self.fail_record(seller_pubky, "shop.json");
    }

    pub fn heal_shop_record(&self, seller_pubky: &str) {
        self.heal_record(seller_pubky, "shop.json");
    }

    pub fn put_drop_record(&self, seller_pubky: &str, drop_id: &str, record: Value) {
        self.drop_records
            .lock()
            .expect("fake homeserver drop records lock")
            .insert((seller_pubky.to_string(), drop_id.to_string()), record);
    }

    /// Answers 429 to this user's event stream, with `Retry-After` when
    /// given, until [`Self::stop_throttling_events`].
    pub fn throttle_events(&self, user: &str, retry_after: Option<&str>) {
        self.throttled
            .lock()
            .expect("fake homeserver throttle lock")
            .users
            .insert(user.to_string(), retry_after.map(str::to_string));
    }

    pub fn stop_throttling_events(&self, user: &str) {
        self.throttled
            .lock()
            .expect("fake homeserver throttle lock")
            .users
            .remove(user);
    }

    /// Event-stream requests received for this user, throttled or not.
    pub fn event_stream_requests(&self, user: &str) -> usize {
        self.throttled
            .lock()
            .expect("fake homeserver throttle lock")
            .requests
            .get(user)
            .copied()
            .unwrap_or(0)
    }

    pub fn client(&self) -> Arc<dyn HomeserverListingClient> {
        Arc::new(HttpHomeserverClient::new(&self.base_url).expect("fake homeserver client builds"))
    }
}

async fn homeserver_delay(delay_ms: &std::sync::atomic::AtomicU64) {
    let delay = delay_ms.load(std::sync::atomic::Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
    }
}

async fn serve_homeserver_record(
    axum::extract::State(records): axum::extract::State<HomeserverRecordMap>,
    axum::Extension(delay_ms): axum::Extension<Arc<std::sync::atomic::AtomicU64>>,
    axum::Extension(failing): axum::Extension<HomeserverFailingRecords>,
    axum::extract::Path(listing_id): axum::extract::Path<String>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    homeserver_delay(&delay_ms).await;
    let seller = headers
        .get("pubky-host")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    if failing
        .lock()
        .expect("fake homeserver failing lock")
        .contains(&(seller.clone(), listing_id.clone()))
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let stored = records
        .lock()
        .expect("fake homeserver records lock")
        .get(&(seller, listing_id))
        .cloned();
    match stored {
        Some(record) => (StatusCode::OK, axum::Json(record)).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn serve_shipping_profile(
    axum::extract::State(profiles): axum::extract::State<HomeserverProfileMap>,
    axum::Extension(delay_ms): axum::Extension<Arc<std::sync::atomic::AtomicU64>>,
    axum::Extension(failing): axum::Extension<HomeserverFailingRecords>,
    axum::extract::Path(profile_id): axum::extract::Path<String>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    homeserver_delay(&delay_ms).await;
    let seller = headers
        .get("pubky-host")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    if failing
        .lock()
        .expect("fake homeserver failing lock")
        .contains(&(seller.clone(), profile_id.clone()))
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let stored = profiles
        .lock()
        .expect("fake homeserver profiles lock")
        .get(&(seller, profile_id))
        .cloned();
    match stored {
        Some(bytes) => (StatusCode::OK, bytes).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn serve_shop_record(
    axum::extract::State(shops): axum::extract::State<Arc<Mutex<HashMap<String, Value>>>>,
    axum::Extension(delay_ms): axum::Extension<Arc<std::sync::atomic::AtomicU64>>,
    axum::Extension(failing): axum::Extension<HomeserverFailingRecords>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    homeserver_delay(&delay_ms).await;
    let seller = headers
        .get("pubky-host")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    if failing
        .lock()
        .expect("fake homeserver failing lock")
        .contains(&(seller.clone(), "shop.json".to_string()))
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let stored = shops
        .lock()
        .expect("fake homeserver shops lock")
        .get(&seller)
        .cloned();
    match stored {
        Some(record) => (StatusCode::OK, axum::Json(record)).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// Batch-mode `/events-stream`: `user` (optionally `user:cursor`, exclusive),
/// `path` prefix, `reverse`, `limit`. An unhosted user is 404 `Not Found`;
/// a missing user is 400, as on the real homeserver.
async fn serve_event_stream(
    axum::extract::State(log): axum::extract::State<HomeserverEventLog>,
    axum::Extension(delay_ms): axum::Extension<Arc<std::sync::atomic::AtomicU64>>,
    axum::Extension(throttled): axum::Extension<HomeserverThrottledStreams>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let (mut user, mut path, mut reverse, mut limit) = (None, None, false, None);
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "user" => user = Some(value.to_string()),
            "path" => path = Some(value.to_string()),
            "reverse" => reverse = value == "true",
            "limit" => limit = value.parse::<usize>().ok(),
            _ => {}
        }
    }
    let Some(user) = user else {
        return (StatusCode::BAD_REQUEST, "user parameter is required").into_response();
    };
    let (user, cursor) = match user.split_once(':') {
        Some((user, cursor)) => (
            user.to_string(),
            Some(cursor.parse::<u64>().expect("numeric cursor")),
        ),
        None => (user, None),
    };
    {
        let mut throttle = throttled.lock().expect("fake homeserver throttle lock");
        *throttle.requests.entry(user.clone()).or_default() += 1;
        if let Some(retry_after) = throttle.users.get(&user) {
            let mut response = (StatusCode::TOO_MANY_REQUESTS, "Too Many Requests").into_response();
            if let Some(retry_after) = retry_after {
                response.headers_mut().insert(
                    axum::http::header::RETRY_AFTER,
                    retry_after.parse().expect("retry-after header value"),
                );
            }
            return response;
        }
    }
    // The snapshot is taken on arrival and delivered after the delay, like
    // a response slowed on the way back.
    let snapshot = {
        let log = log.lock().expect("fake event log lock");
        log.hosted.contains(&user).then(|| {
            log.entries
                .iter()
                .filter(|event| event.user == user)
                .filter(|event| {
                    path.as_ref()
                        .is_none_or(|path| event.path.starts_with(path))
                })
                .filter(|event| match cursor {
                    Some(cursor) if reverse => event.cursor < cursor,
                    Some(cursor) => event.cursor > cursor,
                    None => true,
                })
                .cloned()
                .collect::<Vec<FakeEvent>>()
        })
    };
    homeserver_delay(&delay_ms).await;
    let Some(mut matching) = snapshot else {
        return (StatusCode::NOT_FOUND, "Not Found").into_response();
    };
    if reverse {
        matching.reverse();
    }
    matching.truncate(limit.unwrap_or(usize::MAX));
    let body: String = matching
        .iter()
        .map(|event| {
            let content_hash = if event.kind == "PUT" {
                "data: content_hash: w56e7VajQXh40ap5Rs7BmmsBYq4DLweSfTRZKOKfJjM=\n"
            } else {
                ""
            };
            format!(
                "event: {}\ndata: pubky://{}{}\ndata: cursor: {}\n{content_hash}\n",
                event.kind, event.user, event.path, event.cursor
            )
        })
        .collect();
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
        body,
    )
        .into_response()
}

pub async fn spawn_fake_homeserver() -> FakeHomeserver {
    let records: HomeserverRecordMap = Arc::default();
    let drop_records: HomeserverRecordMap = Arc::default();
    let events: HomeserverEventLog = Arc::default();
    let delay_ms: Arc<std::sync::atomic::AtomicU64> = Arc::default();
    let failing: HomeserverFailingRecords = Arc::default();
    let throttled: HomeserverThrottledStreams = Arc::default();
    let shops: Arc<Mutex<HashMap<String, Value>>> = Arc::default();
    let profiles: HomeserverProfileMap = Arc::default();
    let router = Router::new()
        .route(
            "/pub/pubky.app/marketplace/v1/shipping_profiles/{profile_id}",
            axum::routing::get(serve_shipping_profile).with_state(profiles.clone()),
        )
        .route(
            "/pub/pubky.app/marketplace/v1/shop.json",
            axum::routing::get(serve_shop_record).with_state(shops.clone()),
        )
        .route(
            "/pub/pubky.app/marketplace/v1/listings/{listing_id}",
            axum::routing::get(serve_homeserver_record),
        )
        .with_state(records.clone())
        .merge(
            Router::new()
                .route(
                    "/pub/pubky.app/marketplace/v1/drops/{drop_id}",
                    axum::routing::get(serve_homeserver_record),
                )
                .with_state(drop_records.clone()),
        )
        .merge(
            Router::new()
                .route("/events-stream", axum::routing::get(serve_event_stream))
                .with_state(events.clone()),
        )
        .layer(axum::Extension(delay_ms.clone()))
        .layer(axum::Extension(failing.clone()))
        .layer(axum::Extension(throttled.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("fake homeserver binds");
    let addr = listener.local_addr().expect("fake homeserver address");
    tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("fake homeserver serves");
    });
    FakeHomeserver {
        shops,
        profiles,
        records,
        drop_records,
        events,
        delay_ms,
        failing,
        throttled,
        base_url: format!("http://{addr}"),
    }
}

/// A test app whose `listing.sync` fetches from the given homeserver client.
pub async fn test_app_with_homeserver_client(
    pool: PgPool,
    homeserver: Arc<dyn HomeserverListingClient>,
) -> TestApp {
    let now: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let state = AppState::new(pool.clone(), clock.clone(), Config::for_tests())
        .with_homeserver(Some(homeserver));
    TestApp {
        router: build_router(state.clone()),
        pool,
        clock,
        state,
    }
}

/// A test app with the given config, wired to a fresh fake homeserver.
pub async fn test_app_with_homeserver_config(
    pool: PgPool,
    config: Config,
) -> (TestApp, FakeHomeserver) {
    let homeserver = spawn_fake_homeserver().await;
    let now: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let state = AppState::new(pool.clone(), clock.clone(), config)
        .with_homeserver(Some(homeserver.client()));
    (
        TestApp {
            router: build_router(state.clone()),
            pool,
            clock,
            state,
        },
        homeserver,
    )
}

/// Wraps an app's existing homeserver double and answers shop records from a
/// real [`FakeHomeserver`] through the production [`HttpHomeserverClient`],
/// so seller delivery terms are read over HTTP while everything else the
/// double served stays unchanged.
struct ShopOverlayHomeserver {
    listings: Arc<dyn HomeserverListingClient>,
    shop: Arc<dyn HomeserverListingClient>,
}

impl HomeserverListingClient for ShopOverlayHomeserver {
    fn fetch_listing<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        self.listings.fetch_listing(seller_pubky, listing_id)
    }

    fn fetch_listing_raw<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverRawFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        self.listings.fetch_listing_raw(seller_pubky, listing_id)
    }

    fn fetch_drop<'a>(
        &'a self,
        seller_pubky: &'a str,
        drop_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        self.listings.fetch_drop(seller_pubky, drop_id)
    }

    fn fetch_content_lock<'a>(
        &'a self,
        creator_pubky: &'a str,
        content_path: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        self.listings
            .fetch_content_lock(creator_pubky, content_path)
    }

    fn fetch_shop<'a>(
        &'a self,
        seller_pubky: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        self.shop.fetch_shop(seller_pubky)
    }
}

/// A test app whose seller shop records are served by the returned fake
/// homeserver (read over HTTP), with listings mirrored from commands as in
/// [`test_app`].
pub async fn test_app_with_shop_homeserver(pool: PgPool) -> (TestApp, FakeHomeserver) {
    let homeserver = spawn_fake_homeserver().await;
    let app = with_shop_homeserver(test_app(pool).await, &homeserver);
    (app, homeserver)
}

/// Rewires an existing test app (for example a payments- or Locks-enabled
/// one) so seller shop records are read from `homeserver`; the app's own
/// homeserver double keeps serving everything else.
pub fn with_shop_homeserver(app: TestApp, homeserver: &FakeHomeserver) -> TestApp {
    let listings = app
        .state
        .homeserver
        .clone()
        .expect("the app has a homeserver double to wrap");
    let state = app
        .state
        .clone()
        .with_homeserver(Some(Arc::new(ShopOverlayHomeserver {
            listings,
            shop: homeserver.client(),
        })));
    TestApp {
        router: build_router(state.clone()),
        pool: app.pool,
        clock: app.clock,
        state,
    }
}

/// A test app wired to a freshly spawned fake homeserver.
pub async fn test_app_with_homeserver(pool: PgPool) -> (TestApp, FakeHomeserver) {
    let homeserver = spawn_fake_homeserver().await;
    let app = test_app_with_homeserver_client(pool, homeserver.client()).await;
    (app, homeserver)
}

/// A test app wired to a fresh fake homeserver AND the deterministic test
/// attestor (drop fixtures that need edition attestations).
pub async fn test_app_with_homeserver_and_attestor(pool: PgPool) -> (TestApp, FakeHomeserver) {
    let homeserver = spawn_fake_homeserver().await;
    let now: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let state = AppState::new(pool.clone(), clock.clone(), Config::for_tests())
        .with_homeserver(Some(homeserver.client()))
        .with_attestor(Some(test_attestor()));
    (
        TestApp {
            router: build_router(state.clone()),
            pool,
            clock,
            state,
        },
        homeserver,
    )
}

/// The `listing.sync` envelope: any authenticated actor, `expected_revision`
/// always 0 (sync is convergent — the caller never knows the revision).
pub fn sync_command(seller_pubky: &str, listing_id: &str, command_number: u64) -> Value {
    json!({
        "version": 1,
        "command_id": indexed_command_id(0x8003, command_number),
        "aggregate_id": format!("listing:{seller_pubky}_{listing_id}"),
        "expected_revision": 0,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "listing.sync",
        "payload": {
            "seller_pubky": seller_pubky,
            "listing_id": listing_id,
        },
    })
}

/// A wire timestamp `seconds` after the fixed test instant [`NOW`].
pub fn ts_after(seconds: i64) -> String {
    let base: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    marketplace_service::clock::format_timestamp(base + chrono::Duration::seconds(seconds))
}

pub fn drop_aggregate(seller_pubky: &str, drop_id: &str) -> String {
    format!("drop:{seller_pubky}_{drop_id}")
}

/// A canonical camelCase homeserver drop record (ADR-0026 shape).
// Eight fixture knobs the drop tests all need to steer independently.
#[allow(clippy::too_many_arguments)]
pub fn drop_record_json(
    seller_pubky: &str,
    drop_id: &str,
    revision: i64,
    listing_ids: &[&str],
    starts_at: &str,
    ends_at: Option<&str>,
    total_quantity: i64,
    per_buyer_limit: i64,
) -> Value {
    json!({
        "schemaVersion": 1,
        "recordType": "drop",
        "ownerPubky": seller_pubky,
        "revision": revision,
        "createdAt": "2026-08-19T21:00:00.000Z",
        "updatedAt": "2026-08-19T21:00:00.000Z",
        "dropId": drop_id,
        "title": "Winter capsule drop",
        "description": "Limited winter release, first come first served.",
        "media": [{ "id": "m1", "contentHash": "f".repeat(64) }],
        "format": "fcfs",
        "startsAt": starts_at,
        "endsAt": ends_at,
        "listingIds": listing_ids,
        "totalQuantity": total_quantity,
        "perBuyerLimit": per_buyer_limit,
        "stockDisplay": "exact",
    })
}

/// The `drop.sync` envelope: any authenticated actor, `expected_revision`
/// always 0 (sync is convergent — the caller never knows the revision).
pub fn sync_drop_command(seller_pubky: &str, drop_id: &str, command_number: u64) -> Value {
    json!({
        "version": 1,
        "command_id": indexed_command_id(0x8005, command_number),
        "aggregate_id": drop_aggregate(seller_pubky, drop_id),
        "expected_revision": 0,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "drop.sync",
        "payload": {
            "seller_pubky": seller_pubky,
            "drop_id": drop_id,
        },
    })
}

/// The `drop.cancel` envelope (seller-authored, revision CAS).
pub fn cancel_drop_command(
    seller_pubky: &str,
    drop_id: &str,
    expected_revision: i64,
    command_number: u64,
) -> Value {
    json!({
        "version": 1,
        "command_id": indexed_command_id(0x8006, command_number),
        "aggregate_id": drop_aggregate(seller_pubky, drop_id),
        "expected_revision": expected_revision,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "drop.cancel",
        "payload": {},
    })
}

/// The `drop.release_listings` envelope (seller-authored, revision CAS).
pub fn release_drop_command(
    seller_pubky: &str,
    drop_id: &str,
    expected_revision: i64,
    command_number: u64,
) -> Value {
    json!({
        "version": 1,
        "command_id": indexed_command_id(0x8008, command_number),
        "aggregate_id": drop_aggregate(seller_pubky, drop_id),
        "expected_revision": expected_revision,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "drop.release_listings",
        "payload": {},
    })
}

/// A `listing.register` envelope for an arbitrary listing id (the shared
/// [`register_command`] fixture is pinned to `boots_01`).
pub fn register_listing_command(
    seller_pubky: &str,
    listing_id: &str,
    quantity: i64,
    command_number: u64,
) -> Value {
    let mut command = register_command(seller_pubky, quantity);
    command["command_id"] = json!(indexed_command_id(0x8007, command_number));
    command["aggregate_id"] = json!(format!("listing:{seller_pubky}_{listing_id}"));
    command["payload"]["listing_id"] = json!(listing_id);
    command
}

/// The `payment.register_locks` envelope (buyer-authored).
pub fn register_locks_command(
    payment_id: &str,
    expected_revision: i64,
    bundle_id: &str,
    _resource: &str,
    command_number: u64,
) -> Value {
    json!({
        "version": 1,
        "command_id": indexed_command_id(0x8002, command_number),
        "aggregate_id": format!("payment:{payment_id}"),
        "expected_revision": expected_revision,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "payment.register_locks",
        "payload": {
            "payment_id": payment_id,
            "bundle_id": bundle_id,
        },
    })
}

pub fn prepare_locks_command(payment_id: &str, command_number: u64) -> Value {
    json!({
        "version": 1,
        "command_id": indexed_command_id(0x8002, command_number),
        "aggregate_id": format!("payment:{payment_id}"),
        "expected_revision": 1,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "payment.prepare_locks",
        "payload": { "payment_id": payment_id },
    })
}

pub struct PendingOrder {
    pub order_id: String,
    pub payment_id: String,
}

/// Registers one unit of an ordinary shipped listing and checks out as the
/// buyer, leaving the order in `pending_payment` with its payment awaiting
/// entitlement at revision 1. Ordinary checkout does **not** hold stock; the
/// first acquire is bind, Locks registration, or sandbox first-advance.
pub async fn create_pending_order(
    app: &TestApp,
    seller: &TestActor,
    buyer: &TestActor,
) -> PendingOrder {
    let listing = register_command(&seller.pubky, 1);
    let (status, body) = execute(app, &seller.token, &listing).await;
    assert_eq!(status, StatusCode::OK, "register fixture failed: {body}");
    let (status, body) = execute(app, &buyer.token, &checkout_command(&seller.pubky)).await;
    assert_eq!(status, StatusCode::OK, "checkout fixture failed: {body}");
    PendingOrder {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id present")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id present")
            .to_string(),
    }
}

/// Registers one unit of a digital Locks listing and checks out as the buyer
/// (no delivery address), leaving the order in `pending_payment` with its
/// payment awaiting entitlement at revision 1.
pub async fn create_pending_locks_order(
    app: &TestApp,
    seller: &TestActor,
    buyer: &TestActor,
) -> PendingOrder {
    let mut listing = register_command(&seller.pubky, 1);
    listing["payload"]["digital_lock"] = json!({
        "policyUri": lock_resource_for(&seller.pubky),
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut listing);
    let (status, body) = execute(app, &seller.token, &listing).await;
    assert_eq!(status, StatusCode::OK, "register fixture failed: {body}");
    let (status, body) = execute(
        app,
        &buyer.token,
        &as_digital_checkout(checkout_command(&seller.pubky)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "checkout fixture failed: {body}");
    PendingOrder {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id present")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id present")
            .to_string(),
    }
}

/// Turns a `listing.register` command that already carries a `digital_lock`
/// into the only shape the service accepts for a Locks listing: digital-only.
/// A digital order carries no shipping, so the flat shipping charge folds into
/// the unit price and the buyer still pays the same total.
pub fn as_digital_locks_listing(listing: &mut Value) {
    let payload = listing["payload"]
        .as_object_mut()
        .expect("register payload object");
    let shipping = payload
        .get("shipping_minor")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    payload.insert("fulfillment_methods".into(), json!(["digital"]));
    payload.insert("shipping_minor".into(), json!(0));
    if let Some(price) = payload.get_mut("unit_price") {
        let amount = price["amount_minor"].as_i64().expect("unit price amount");
        price["amount_minor"] = json!(amount + shipping);
    }
}

/// The checkout a buyer sends for a digital listing: every line takes the
/// digital method and no delivery address is collected.
pub fn as_digital_checkout(mut checkout: Value) -> Value {
    let payload = checkout["payload"]
        .as_object_mut()
        .expect("checkout payload object");
    payload.remove("delivery_address");
    for line in payload["lines"].as_array_mut().expect("checkout lines") {
        line["fulfillment"] = json!("digital");
    }
    checkout
}

pub struct TestActor {
    pub keypair: Keypair,
    pub pubky: String,
    pub token: String,
}

pub fn random_keypair() -> (Keypair, String) {
    let keypair = Keypair::random();
    let pubky = keypair.public_key().z32();
    (keypair, pubky)
}

/// Signs a genuine AuthToken with the library the service verifies against
/// and returns its canonical postcard bytes.
pub fn auth_token_bytes(keypair: &Keypair) -> Vec<u8> {
    AuthToken::sign(keypair, vec![Capability::root()]).serialize()
}

pub async fn send(
    router: Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    body: &Value,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let request = request
        .body(Body::from(
            serde_json::to_vec(body).expect("body serializes"),
        ))
        .expect("request builds");
    let response = router.oneshot(request).await.expect("request executes");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("body is JSON")
    };
    (status, value)
}

pub async fn send_with_headers(
    router: Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    body: &Value,
) -> (StatusCode, HeaderMap, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let request = request
        .body(Body::from(
            serde_json::to_vec(body).expect("body serializes"),
        ))
        .expect("request builds");
    let response = router.oneshot(request).await.expect("request executes");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("body is JSON")
    };
    (status, headers, value)
}

/// Sends a request whose body is raw bytes (the AuthToken wire form).
pub async fn send_bytes(
    router: Router,
    method: &str,
    uri: &str,
    body: Vec<u8>,
) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::from(body))
        .expect("request builds");
    let response = router.oneshot(request).await.expect("request executes");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("body is JSON")
    };
    (status, value)
}

/// Establishes a session by signing a genuine AuthToken and posting its
/// bytes to `/v1/auth/sessions`.
///
/// `AuthToken::sign` stamps the token with real system time, so the
/// adjustable test clock is aligned with system time for the exchange (the
/// service's acceptance window is measured against its clock) and restored
/// to the fixture instant afterwards.
pub async fn authenticate(app: &TestApp, keypair: &Keypair) -> String {
    let fixture_now = app.clock.now();
    app.clock.set(Utc::now());
    let (status, session) = send_bytes(
        app.router.clone(),
        "POST",
        "/v1/auth/sessions",
        auth_token_bytes(keypair),
    )
    .await;
    app.clock.set(fixture_now);
    assert_eq!(
        status,
        StatusCode::CREATED,
        "session issue failed: {session}"
    );
    assert_eq!(session["pubky"], json!(keypair.public_key().z32()));
    session["token"]
        .as_str()
        .expect("token present")
        .to_string()
}

pub async fn new_actor(app: &TestApp) -> TestActor {
    let (keypair, pubky) = random_keypair();
    let token = authenticate(app, &keypair).await;
    TestActor {
        keypair,
        pubky,
        token,
    }
}

pub async fn execute(app: &TestApp, token: &str, body: &Value) -> (StatusCode, Value) {
    mirror_listing_registration(body);
    send(
        app.router.clone(),
        "POST",
        "/v1/commands",
        Some(token),
        body,
    )
    .await
}

/// [`send`] with the country the trusted edge puts on the request, under the
/// default header name; `None` sends no header.
pub async fn send_from(
    router: Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    body: &Value,
    ip_country: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    if let Some(country) = ip_country {
        request = request.header("x-client-region", country);
    }
    let response = router
        .oneshot(
            request
                .body(Body::from(
                    serde_json::to_vec(body).expect("body serializes"),
                ))
                .expect("request builds"),
        )
        .await
        .expect("request executes");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("body is JSON")
    };
    (status, value)
}

/// [`execute`] from a client whose IP is in `ip_country`.
pub async fn execute_from(
    app: &TestApp,
    token: &str,
    body: &Value,
    ip_country: Option<&str>,
) -> (StatusCode, Value) {
    mirror_listing_registration(body);
    send_from(
        app.router.clone(),
        "POST",
        "/v1/commands",
        Some(token),
        body,
        ip_country,
    )
    .await
}

/// The same app (database, clock, homeserver double) under another
/// configuration, for tests that set the world up with a policy off and then
/// switch it on.
pub fn reconfigured(app: &TestApp, edit: impl FnOnce(&mut Config)) -> TestApp {
    let mut config = (*app.state.config).clone();
    edit(&mut config);
    marketplace_service::fx::sync_config_fx_admission(&mut config)
        .expect("test FX feed URL must validate");
    let mut state = app.state.clone();
    // Guards read the runtime binding, not the config, so a changed store
    // mode needs a binding that matches it.
    if config.store_mode != app.state.config.store_mode {
        state.store = Arc::new(marketplace_service::store_seller::StoreBinding::from_mode(
            &config.store_mode,
            None,
        ));
    }
    state.config = Arc::new(config);
    TestApp {
        router: build_router(state.clone()),
        pool: app.pool.clone(),
        clock: app.clock.clone(),
        state,
    }
}

fn mirror_listing_registration(command: &Value) {
    if let Some((seller_pubky, listing_id, record)) = registration_record(command) {
        command_mirror_records()
            .lock()
            .expect("command mirror records lock")
            .insert((seller_pubky, listing_id), record);
    }
}

/// The record a seller publishes before issuing this `listing.register`, as
/// `(seller_pubky, listing_id, record)`; `None` for any other command.
fn registration_record(command: &Value) -> Option<(String, String, Value)> {
    if command["kind"] != json!("listing.register") {
        return None;
    }
    let payload = &command["payload"];
    let seller_pubky = payload["seller_pubky"].as_str()?;
    let listing_id = payload["listing_id"].as_str()?;
    let is_auction = payload["sale_format"] == json!("auction");
    let shipping_options = if is_auction {
        json!([{
            "pricing": "flat",
            "price": {
                "amountMinor": payload["shipping_minor"],
                "currency": payload["unit_price"]["currency"],
                "exponent": payload["unit_price"]["exponent"]
            }
        }])
    } else {
        // Fixed-price registration does not use the homeserver authority
        // added for secret-reserve tests. Keep its established offer fixture
        // behavior (free shipping) while auctions mirror the strict command.
        json!([{"pricing": "free"}])
    };
    let sale = if is_auction {
        let terms = &payload["auction_terms"];
        json!({
            "format": "auction",
            "startingPrice": {
                "amountMinor": payload["unit_price"]["amount_minor"],
                "currency": payload["unit_price"]["currency"],
                "exponent": payload["unit_price"]["exponent"]
            },
            "startsAt": terms["starts_at"],
            "endsAt": terms["ends_at"],
            "minimumIncrement": {
                "amountMinor": terms["minimum_increment"]["amount_minor"],
                "currency": terms["minimum_increment"]["currency"],
                "exponent": terms["minimum_increment"]["exponent"]
            },
            "antiSnipingWindowSeconds": terms["anti_sniping_window_seconds"],
            "antiSnipingExtensionSeconds": terms["anti_sniping_extension_seconds"]
        })
    } else {
        json!({
            "format": "fixed_price",
            "unitPrice": {
                "amountMinor": payload["unit_price"]["amount_minor"],
                "currency": payload["unit_price"]["currency"],
                "exponent": payload["unit_price"]["exponent"]
            }
        })
    };
    let mut record = json!({
        "recordType": "listing",
        "schemaVersion": 1,
        "ownerPubky": seller_pubky,
        "listingId": listing_id,
        "title": payload["title"].as_str().unwrap_or("Marketplace item"),
        "revision": payload["listing_revision"],
        "media": [{"contentHash": payload["content_hash"]}],
        "variants": [{
            "id": "variant_1",
            "enabled": true,
            "quantity": payload["quantity"],
            "sku": null,
            "options": []
        }],
        "shippingOptions": shipping_options,
        "fulfillmentMethods": payload["fulfillment_methods"]
            .as_array()
            .cloned()
            .unwrap_or_else(|| vec![json!("shipping")]),
        "sale": sale
    });
    if let Some(profile_id) = payload
        .get("shipping_profile_id")
        .filter(|id| !id.is_null())
    {
        record["shippingProfileId"] = profile_id.clone();
    }
    if let Some(zones) = payload
        .get("shipping_zones")
        .filter(|zones| !zones.is_null())
    {
        record["shippingZones"] = zones.clone();
    }
    Some((seller_pubky.to_string(), listing_id.to_string(), record))
}

/// Puts a seller-authored listing record on the mirror homeserver as-is, for
/// tests whose record differs from what a register command would mirror.
pub fn put_command_mirror_record(seller_pubky: &str, listing_id: &str, record: Value) {
    command_mirror_records()
        .lock()
        .expect("command mirror records lock")
        .insert((seller_pubky.to_string(), listing_id.to_string()), record);
}

/// Sets the seller lifecycle `state` on a record the mirror homeserver holds,
/// as the Shop does when the seller pauses or reactivates a listing.
pub fn set_command_mirror_record_state(seller_pubky: &str, listing_id: &str, state: &str) {
    let mut records = command_mirror_records()
        .lock()
        .expect("command mirror records lock");
    let record = records
        .get_mut(&(seller_pubky.to_string(), listing_id.to_string()))
        .expect("the listing record is mirrored");
    record["state"] = json!(state);
}

pub fn drop_command_mirror_record(seller_pubky: &str, listing_id: &str) {
    command_mirror_records()
        .lock()
        .expect("command mirror records lock")
        .remove(&(seller_pubky.to_string(), listing_id.to_string()));
}

pub fn listing_aggregate(seller_pubky: &str) -> String {
    format!("listing:{seller_pubky}_boots_01")
}

pub fn indexed_command_id(prefix: u16, index: u64) -> String {
    format!("00000000-0000-4000-{prefix:04x}-{index:012}")
}

pub fn register_command(seller_pubky: &str, quantity: i64) -> Value {
    json!({
        "version": 1,
        "command_id": REGISTER_COMMAND_ID,
        "aggregate_id": listing_aggregate(seller_pubky),
        "expected_revision": 0,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "listing.register",
        "payload": {
            "seller_pubky": seller_pubky,
            "listing_id": "boots_01",
            "listing_revision": 1,
            "content_hash": "a".repeat(64),
            "quantity": quantity,
            "unit_price": { "amount_minor": 12_500, "currency": "USD", "exponent": 2 },
            "shipping_minor": 1_200,
        },
    })
}

pub fn reserve_command(
    seller_pubky: &str,
    index: u64,
    quantity: i64,
    expected_revision: i64,
) -> Value {
    json!({
        "version": 1,
        "command_id": indexed_command_id(0x8000, index),
        "aggregate_id": listing_aggregate(seller_pubky),
        "expected_revision": expected_revision,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "inventory.reserve",
        "payload": {
            "quantity": quantity,
            "reservation_ttl_seconds": 600,
        },
    })
}

/// The prototype's auction fixture: one unit at 45.00 USD, ten-minute
/// runtime, 5.00 minimum increment, 60.00 reserve, 60 s anti-sniping window
/// with a 120 s extension.
pub fn register_auction_command(seller_pubky: &str) -> Value {
    let mut command = register_command(seller_pubky, 1);
    command["command_id"] = json!("00000000-0000-4000-8000-000000000600");
    command["payload"]["unit_price"] =
        json!({ "amount_minor": 4_500, "currency": "USD", "exponent": 2 });
    command["payload"]["sale_format"] = json!("auction");
    command["payload"]["auction_terms"] = json!({
        "starts_at": "2026-08-19T22:00:00.000Z",
        "ends_at": "2026-08-19T22:10:00.000Z",
        "minimum_increment": { "amount_minor": 500, "currency": "USD", "exponent": 2 },
        "anti_sniping_window_seconds": 60,
        "anti_sniping_extension_seconds": 120,
    });
    command["payload"]["auction_reserve"] = json!({
        "expected_record_revision": 0,
        "record_revision": 1,
        "reserve_price": { "amount_minor": 6_000, "currency": "USD", "exponent": 2 },
    });
    command
}

pub const OFFER_COMMAND_ID: &str = "00000000-0000-4000-8000-000000000500";

pub fn offer_aggregate() -> String {
    format!("offer:{OFFER_COMMAND_ID}")
}

pub fn create_offer_command(seller_pubky: &str, quantity: i64) -> Value {
    json!({
        "version": 1,
        "command_id": OFFER_COMMAND_ID,
        "aggregate_id": listing_aggregate(seller_pubky),
        "expected_revision": 1,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "offer.create",
        "payload": {
            "amount": { "amount_minor": 10_000, "currency": "USD", "exponent": 2 },
            "quantity": quantity,
            "expires_in_seconds": 3_600,
            "message": "Would you take this?",
        },
    })
}

pub fn counter_offer_command(expected_revision: i64) -> Value {
    json!({
        "version": 1,
        "command_id": "00000000-0000-4000-8000-000000000501",
        "aggregate_id": offer_aggregate(),
        "expected_revision": expected_revision,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "offer.counter",
        "payload": {
            "offer_id": OFFER_COMMAND_ID,
            "amount": { "amount_minor": 11_000, "currency": "USD", "exponent": 2 },
            "quantity": 1,
            "expires_in_seconds": 3_600,
            "message": "Meet me here.",
        },
    })
}

pub fn offer_action(kind: &str, expected_revision: i64, command_id: &str) -> Value {
    json!({
        "version": 1,
        "command_id": command_id,
        "aggregate_id": offer_aggregate(),
        "expected_revision": expected_revision,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": kind,
        "payload": { "offer_id": OFFER_COMMAND_ID },
    })
}

pub fn place_bid_command(
    seller_pubky: &str,
    index: u64,
    maximum_minor: i64,
    expected_revision: i64,
) -> Value {
    json!({
        "version": 1,
        "command_id": indexed_command_id(0x8001, index),
        "aggregate_id": listing_aggregate(seller_pubky),
        "expected_revision": expected_revision,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "auction.place_bid",
        "payload": {
            "maximum_amount": { "amount_minor": maximum_minor, "currency": "USD", "exponent": 2 },
        },
    })
}

pub fn close_auction_command(
    seller_pubky: &str,
    expected_revision: i64,
    command_number: u64,
) -> Value {
    json!({
        "version": 1,
        "command_id": indexed_command_id(0x8000, command_number),
        "aggregate_id": listing_aggregate(seller_pubky),
        "expected_revision": expected_revision,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "auction.close",
        "payload": {},
    })
}

pub fn checkout_command_with_id(seller_pubky: &str, command_id: &str) -> Value {
    json!({
        "version": 1,
        "command_id": command_id,
        "aggregate_id": format!("checkout:{command_id}"),
        "expected_revision": 0,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "checkout.create",
        "payload": {
            "lines": [{
                "listing_aggregate_id": listing_aggregate(seller_pubky),
                "expected_revision": 1,
                "quantity": 1,
            }],
            "delivery_address": {
                "name": "Alice Buyer",
                "line1": "1 Market Street",
                "line2": "",
                "city": "New York",
                "region": "NY",
                "postal_code": "10001",
                "country_code": "US",
            },
            "guarantee_policy_version": 1,
        },
    })
}

/// The delivery key id every sealed fixture names.
pub const TEST_DELIVERY_KEY_ID: &str = "0123456789abcdef0123456789abcdef";

/// 2,096 bytes the service stores without opening; `seed` tells envelopes
/// apart so a test can prove which one a projection returned.
pub fn test_envelope_bytes(seed: u8) -> Vec<u8> {
    (0..2096usize)
        .map(|index| (index % 251) as u8 ^ seed)
        .collect()
}

pub fn test_envelope(seed: u8) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(test_envelope_bytes(seed))
}

/// `checkout_command_with_id` with the address sealed to `seller_pubky`
/// instead of sent in plaintext.
pub fn sealed_checkout_command_with_id(
    seller_pubky: &str,
    command_id: &str,
    envelope_seed: u8,
) -> Value {
    let mut command = checkout_command_with_id(seller_pubky, command_id);
    let payload = command["payload"].as_object_mut().expect("payload object");
    payload.remove("delivery_address");
    payload.insert(
        "delivery_address_envelopes".to_string(),
        json!([{
            "seller_pubky": seller_pubky,
            "key_id": TEST_DELIVERY_KEY_ID,
            "envelope": test_envelope(envelope_seed),
        }]),
    );
    command
}

pub fn sealed_checkout_command(seller_pubky: &str) -> Value {
    sealed_checkout_command_with_id(seller_pubky, "00000000-0000-4000-8000-000000001000", 0)
}

pub fn checkout_command(seller_pubky: &str) -> Value {
    checkout_command_with_id(seller_pubky, "00000000-0000-4000-8000-000000001000")
}

/// The prototype's `paymentCommand` fixture.
pub fn payment_command(
    payment_id: &str,
    expected_revision: i64,
    target: &str,
    confirmations: i64,
    command_number: u64,
) -> Value {
    json!({
        "version": 1,
        "command_id": indexed_command_id(0x8000, command_number),
        "aggregate_id": format!("payment:{payment_id}"),
        "expected_revision": expected_revision,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "payment.sandbox_advance",
        "payload": {
            "payment_id": payment_id,
            "target": target,
            "confirmations": confirmations,
        },
    })
}

/// The prototype's `orderCommand` fixture: an order-aggregate command whose
/// payload carries the order id plus command-specific fields.
pub fn order_command(
    kind: &str,
    order_id: &str,
    expected_revision: i64,
    mut payload: Value,
    command_number: u64,
) -> Value {
    payload["order_id"] = json!(order_id);
    json!({
        "version": 1,
        "command_id": indexed_command_id(0x8000, command_number),
        "aggregate_id": format!("order:{order_id}"),
        "expected_revision": expected_revision,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": kind,
        "payload": payload,
    })
}

pub struct PaidOrder {
    pub order_id: String,
    pub payment_id: String,
    pub receipt_id: String,
    pub total_minor: i64,
}

/// The prototype's `createPaidOrder` fixture: register one unit, check out
/// as the buyer, and confirm the sandbox payment (which issues the receipt
/// and moves the order to `paid` at revision 2).
pub async fn create_paid_order(app: &TestApp, seller: &TestActor, buyer: &TestActor) -> PaidOrder {
    let (status, body) = execute(app, &seller.token, &register_command(&seller.pubky, 1)).await;
    assert_eq!(status, StatusCode::OK, "register fixture failed: {body}");
    let (status, body) = execute(app, &buyer.token, &checkout_command(&seller.pubky)).await;
    assert_eq!(status, StatusCode::OK, "checkout fixture failed: {body}");
    let order_id = body["result"]["orders"][0]["id"]
        .as_str()
        .expect("order id present")
        .to_string();
    let payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id present")
        .to_string();
    let total_minor = body["result"]["orders"][0]["total"]["amount_minor"]
        .as_i64()
        .expect("order total present");
    let (status, body) = execute(
        app,
        &buyer.token,
        &payment_command(&payment_id, 1, "confirmed", 1, 1_050),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "payment fixture failed: {body}");
    let receipt_id = body["result"]["receipt"]["id"]
        .as_str()
        .expect("receipt id present")
        .to_string();
    PaidOrder {
        order_id,
        payment_id,
        receipt_id,
        total_minor,
    }
}

/// `create_paid_order` with the address sealed instead of sent in plaintext.
pub async fn create_sealed_paid_order(
    app: &TestApp,
    seller: &TestActor,
    buyer: &TestActor,
) -> PaidOrder {
    let (status, body) = execute(app, &seller.token, &register_command(&seller.pubky, 1)).await;
    assert_eq!(status, StatusCode::OK, "register fixture failed: {body}");
    let (status, body) = execute(app, &buyer.token, &sealed_checkout_command(&seller.pubky)).await;
    assert_eq!(status, StatusCode::OK, "sealed checkout failed: {body}");
    let order_id = body["result"]["orders"][0]["id"]
        .as_str()
        .expect("order id present")
        .to_string();
    let payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id present")
        .to_string();
    let total_minor = body["result"]["orders"][0]["total"]["amount_minor"]
        .as_i64()
        .expect("order total present");
    let (status, body) = execute(
        app,
        &buyer.token,
        &payment_command(&payment_id, 1, "confirmed", 1, 1_050),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "payment fixture failed: {body}");
    let receipt_id = body["result"]["receipt"]["id"]
        .as_str()
        .expect("receipt id present")
        .to_string();
    PaidOrder {
        order_id,
        payment_id,
        receipt_id,
        total_minor,
    }
}

pub async fn count(pool: &PgPool, sql: &str) -> i64 {
    let (value,): (i64,) = sqlx::query_as(sql)
        .fetch_one(pool)
        .await
        .expect("count query succeeds");
    value
}

/// Every `table.column` of the public schema holding `needle` as text, JSON
/// or bytes: the scan behind "this value is stored nowhere".
pub async fn db_columns_containing(pool: &PgPool, needle: &str) -> Vec<String> {
    let columns: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT c.table_name, c.column_name, c.data_type FROM information_schema.columns c \
         JOIN information_schema.tables t \
           ON t.table_schema = c.table_schema AND t.table_name = c.table_name \
         WHERE c.table_schema = 'public' AND t.table_type = 'BASE TABLE' \
           AND c.data_type IN ('text', 'character varying', 'jsonb', 'json', 'bytea', 'ARRAY')",
    )
    .fetch_all(pool)
    .await
    .expect("column catalog");
    let mut hits = Vec::new();
    for (table, column, data_type) in columns {
        let predicate = if data_type == "bytea" {
            format!("position($1::bytea IN \"{column}\") > 0")
        } else {
            format!("strpos(\"{column}\"::text, $2) > 0")
        };
        let (found,): (bool,) = sqlx::query_as(&format!(
            "SELECT EXISTS (SELECT 1 FROM \"{table}\" WHERE {predicate})"
        ))
        .bind(needle.as_bytes())
        .bind(needle)
        .fetch_one(pool)
        .await
        .unwrap_or_else(|error| panic!("scan {table}.{column}: {error}"));
        if found {
            hits.push(format!("{table}.{column}"));
        }
    }
    hits
}

/// Deterministic key sealing seller secrets in tests (production:
/// `STRIPE_KEY_ENCRYPTION_KEY`, a legacy name).
pub const TEST_SELLER_SECRET_KEY: &str =
    "5555555555555555555555555555555555555555555555555555555555555555";
/// Deterministic ed25519 seed for the signed Paykit client (production:
/// `PAYKIT_REQUEST_SIGNING_KEY`).
pub const TEST_PAYKIT_SIGNING_SEED: &str =
    "6666666666666666666666666666666666666666666666666666666666666666";

/// One payment-request the fake paykit-server accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FakePaykitRequest {
    pub creator: String,
    pub reader: String,
    pub reference: String,
    pub amount_sats: u64,
    pub expires_at: String,
    pub idempotency_key: String,
}

/// The phase-1 response shape the double serves (§B.11.3 verbatim).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FakePaykitCreateShape {
    /// The contract 200 with every field.
    Full,
    /// The legacy pre-two-phase 204 (shape violation).
    LegacyNoContent,
    /// A 200 body missing `prepare_expires_at` (shape violation).
    MissingField,
    /// A 200 body whose `total_sats != amount_sats + nonce_sats`.
    TotalInconsistent,
    /// A 200 body whose `expires_at` is later than the request's.
    ExpiryLater,
    /// A 200 body whose `expires_at` is earlier than the request's.
    ExpiryEarlier,
}

/// A scripted reply for one `activate`/`void`/`resolve` call on an invoice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FakePaykitReply {
    /// Run the double's intrinsic contract semantics.
    Contract,
    /// A named error envelope at the given status.
    Error(u16, String),
    /// A named error envelope with a `Retry-After` header (429/503 rows).
    ErrorWithRetryAfter(u16, String, String),
    /// A 200 whose body violates the response shape (a failure the client
    /// must treat as retryable: nothing may change).
    MalformedOk,
    /// A well-formed 200 whose `state` is not `observing` (a §B.11.3
    /// violation the client must treat as a retryable malformed success).
    NonObservingOk(String),
    /// Hold the request open past the client's timeout, then 500.
    Hang,
}

/// A one-shot hold on the next `activate` for one invoice: the double
/// signals `entered` when the call arrives and answers only after
/// `release`. With `commit_first` the activation is applied before the
/// wait (the response is what is delayed); otherwise it is applied after,
/// against whatever state the invoice reached meanwhile.
#[derive(Clone, Debug)]
pub struct FakeActivateGate {
    pub commit_first: bool,
    pub entered: Arc<tokio::sync::Notify>,
    pub release: Arc<tokio::sync::Notify>,
}

/// One invoice the double prepared.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FakePaykitInvoice {
    pub invoice_id: uuid::Uuid,
    pub state: String,
    pub total_sats: u64,
    pub expires_at: String,
    pub prepare_expires_at: String,
    /// The terms of a multi-asset request; `None` for a legacy `amount_sats`
    /// invoice.
    pub multi: Option<FakeMultiInvoice>,
}

/// The multi-asset terms the double prepared: the denomination amount in
/// base units (as sent), the denomination, and what each offered asset costs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FakeMultiInvoice {
    pub amount: String,
    pub asset: String,
    pub accepted: Vec<String>,
    pub payment_amounts: Value,
}

struct FakePaykitPrepared {
    binding: Value,
    invoice_id: uuid::Uuid,
    body: Value,
}

/// One recorded call: method, path, the Host the client dialed, and the
/// canonical body as received.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FakePaykitCall {
    pub method: String,
    pub path: String,
    pub host: String,
    pub body: Value,
}

struct FakePaykitState {
    /// Sellers (bare z32) with claimed watch-only accounts.
    claimed: Vec<String>,
    /// Error code returned for payment-request creation, when forced.
    create_error: Option<String>,
    create_error_status: u16,
    /// Error (status, code) returned for EVERY activate/void call, when
    /// forced (the "paykit is down" knob, ahead of any script).
    command_failure: Option<(u16, String)>,
    create_shape: FakePaykitCreateShape,
    /// Upstream preparation lifetime returned by the fake producer.
    upstream_prepare_ttl_seconds: i64,
    nonce_sats: u64,
    stack_id: String,
    allocation_mode: String,
    fingerprint: String,
    requests: Vec<FakePaykitRequest>,
    invoices: HashMap<uuid::Uuid, FakePaykitInvoice>,
    /// One invoice per `(creator, reference)`, as paykit-server's
    /// `UNIQUE (creator_id, bundle_lookup_hash)`: the request binding the
    /// invoice was created under, its id, and the phase-1 body it answered.
    prepared: HashMap<(String, String), FakePaykitPrepared>,
    activate_scripts: HashMap<uuid::Uuid, std::collections::VecDeque<FakePaykitReply>>,
    void_scripts: HashMap<uuid::Uuid, std::collections::VecDeque<FakePaykitReply>>,
    resolve_scripts: HashMap<uuid::Uuid, std::collections::VecDeque<FakePaykitReply>>,
    activate_gates: HashMap<uuid::Uuid, FakeActivateGate>,
    /// Recorded resolutions: invoice -> (resolution, resolved_at), the
    /// idempotency anchor for `(invoice_id, resolution)` (§B.9).
    resolutions: HashMap<uuid::Uuid, (String, String)>,
    /// Scripted transaction-status bodies by bundle id (the strict
    /// `paykit.bitcoin_status/v2` shape the real client consumes).
    status_bodies: HashMap<String, Value>,
    /// Exact Marketplace status bodies by server-issued invoice id.
    marketplace_status_bodies: HashMap<uuid::Uuid, Value>,
    /// Seller Receipts by invoice for `/marketplace/payment-requests/receipt`;
    /// `None` is a paykit-server without the route (every call `404`).
    marketplace_receipts: Option<HashMap<uuid::Uuid, Value>>,
    marketplace_status_failure: Option<(u16, String)>,
    /// Holds the Marketplace status answers for one invoice at a barrier:
    /// the answers are released together once `parties` requests arrived.
    marketplace_status_rendezvous: Option<(uuid::Uuid, Arc<tokio::sync::Barrier>)>,
    /// Signalled whenever a Marketplace status request arrives.
    marketplace_status_arrived: Arc<tokio::sync::Notify>,
    /// Status every transaction-status call answers with, when forced.
    status_failure: Option<u16>,
    calls: Vec<FakePaykitCall>,
    rail_health: Value,
    rail_health_requests: usize,
    rail_health_status: u16,
    account_status: u16,
    /// Which signature preimage the double verifies (the API it plays).
    api: PaykitApi,
    /// Plays the multi-asset Marketplace contract: prepare and activate take
    /// `amount` + `asset` (+ optional `accepted_assets`) and the legacy
    /// `amount_sats` body is refused, as the closed body refuses it.
    multi_asset: bool,
    /// Seller (bare z32) -> the assets the seller can receive. A claimed
    /// seller without an entry receives Bitcoin only.
    receivable: HashMap<String, Vec<String>>,
    /// The Bitcoin rate the double fixes at prepare, US dollars per bitcoin.
    usd_per_btc: u64,
    /// Seller (bare z32) -> the `/setup/status` answer, when scripted. A
    /// claimed seller without an entry answers `ready`; anyone else
    /// `setup_required`.
    setup_statuses: HashMap<String, String>,
    /// Status every `/setup/status` call answers with, when forced.
    setup_status_failure: Option<u16>,
    /// Body served verbatim instead of the scripted status, when forced.
    setup_status_body: Option<Value>,
    /// (Seller (bare z32), the readiness question: `asset:BTC`,
    /// `accepted_asset:USDT`, or `None` for the authority-only body) -> an exchange captured
    /// from paykit-server, replayed verbatim (status and body) for that
    /// seller and asset. Consulted before the per-seller scripted status.
    setup_replays: HashMap<(String, Option<String>), (u16, String)>,
    /// How long every `/setup/status` answer is held back, when set.
    setup_status_delay: Option<std::time::Duration>,
}

/// A local paykit-server double serving the fork's marketplace surface
/// (`GET /v0/accounts/{creator}`, signed `POST /v0/payment-requests`,
/// `POST /v0/payment-requests/{id}/activate`, `…/void`) implementing the
/// §B.11.3 contract verbatim — every named error included — so a contract
/// drift on either side shows up as a test change. The signature of every
/// signed request is verified against the test signing key — exactly what
/// the deployed server does — so the client's canonical JSON and header
/// handling are covered end to end.
pub struct FakePaykit {
    state: Arc<Mutex<FakePaykitState>>,
    pub base_url: String,
}

impl FakePaykit {
    pub fn set_rail_health(&self, body: Value) {
        self.state.lock().expect("fake paykit lock").rail_health = body;
    }

    pub fn rail_health_requests(&self) -> usize {
        self.state
            .lock()
            .expect("fake paykit lock")
            .rail_health_requests
    }

    pub fn fail_rail_health(&self) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .rail_health_status = 503;
    }

    pub fn fail_account_exists(&self) {
        self.state.lock().expect("fake paykit lock").account_status = 503;
    }

    /// Plays upstream paykit-server: signatures must cover the request
    /// preimage (method, path, body); a body-only signature is a 401.
    pub fn use_upstream_api(&self) {
        self.state.lock().expect("fake paykit lock").api = PaykitApi::Upstream;
    }

    /// Plays paykit-server's multi-asset Marketplace contract.
    pub fn use_multi_asset_contract(&self) {
        self.state.lock().expect("fake paykit lock").multi_asset = true;
    }

    /// The assets (`BTC`, `USDT`) a seller (bare z32) can receive.
    pub fn set_receivable(&self, seller_pubky: &str, assets: &[&str]) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .receivable
            .insert(
                seller_pubky.to_string(),
                assets.iter().map(|asset| asset.to_string()).collect(),
            );
    }

    /// The Bitcoin rate the double fixes at prepare.
    pub fn set_usd_per_btc(&self, rate: u64) {
        self.state.lock().expect("fake paykit lock").usd_per_btc = rate;
    }

    pub fn set_upstream_prepare_ttl_seconds(&self, seconds: i64) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .upstream_prepare_ttl_seconds = seconds;
    }

    /// Scripts the `/setup/status` answer (`ready`, `setup_required`,
    /// `unavailable`, or any other string) for one seller (bare z32).
    pub fn set_setup_status(&self, seller_pubky: &str, status: &str) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .setup_statuses
            .insert(seller_pubky.to_string(), status.to_string());
    }

    /// Makes every `/setup/status` call answer with this HTTP status.
    pub fn fail_setup_status_with(&self, status: u16) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .setup_status_failure = Some(status);
    }

    pub fn clear_setup_status_failure(&self) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .setup_status_failure = None;
    }

    /// Holds every `/setup/status` answer back by `delay`, as a slow
    /// paykit-server does for a ready seller.
    pub fn delay_setup_status(&self, delay: std::time::Duration) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .setup_status_delay = Some(delay);
    }

    /// Makes every `/setup/status` call answer 200 with exactly this body.
    pub fn set_setup_status_body(&self, body: Value) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .setup_status_body = Some(body);
    }

    /// Answers `POST /setup/status` for `seller_pubky` (bare z32) and the
    /// request's readiness question (`asset:BTC`, `accepted_asset:USDT`, or
    /// `None` for the authority-only body) with the response of a captured
    /// paykit-server exchange, byte for byte.
    pub fn replay_setup_status(
        &self,
        seller_pubky: &str,
        question: Option<&str>,
        fixture: &paykit_server_u4::Fixture,
    ) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .setup_replays
            .insert(
                (seller_pubky.to_string(), question.map(str::to_string)),
                (fixture.status, fixture.response_body.clone()),
            );
    }

    pub fn set_claimed(&self, seller_pubky: &str) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .claimed
            .push(seller_pubky.to_string());
    }

    /// Force payment-request creation to fail with a paykit error code
    /// (e.g. `creator_session_invalid`).
    pub fn fail_creation_with(&self, code: &str) {
        self.state.lock().expect("fake paykit lock").create_error = Some(code.to_string());
    }

    pub fn clear_creation_failure(&self) {
        self.state.lock().expect("fake paykit lock").create_error = None;
    }

    /// Force payment-request creation to fail with an explicit status and
    /// code (e.g. the 503 `bitcoin_creation_disabled` kill switch).
    pub fn fail_creation_with_status(&self, status: u16, code: &str) {
        let mut guard = self.state.lock().expect("fake paykit lock");
        guard.create_error = Some(code.to_string());
        guard.create_error_status = status;
    }

    /// Force every activate/void call to fail with (status, code), ahead
    /// of any script, until cleared — the "paykit is unreachable" knob.
    pub fn fail_commands_with(&self, status: u16, code: &str) {
        self.state.lock().expect("fake paykit lock").command_failure =
            Some((status, code.to_string()));
    }

    pub fn clear_command_failure(&self) {
        self.state.lock().expect("fake paykit lock").command_failure = None;
    }

    pub fn set_create_shape(&self, shape: FakePaykitCreateShape) {
        self.state.lock().expect("fake paykit lock").create_shape = shape;
    }

    pub fn set_nonce_sats(&self, nonce_sats: u64) {
        self.state.lock().expect("fake paykit lock").nonce_sats = nonce_sats;
    }

    pub fn stack_id(&self) -> String {
        self.state
            .lock()
            .expect("fake paykit lock")
            .stack_id
            .clone()
    }

    pub fn requests(&self) -> Vec<FakePaykitRequest> {
        self.state
            .lock()
            .expect("fake paykit lock")
            .requests
            .clone()
    }

    /// The invoice the double prepared for a phase-1 call, as stored.
    pub fn invoice(&self, invoice_id: uuid::Uuid) -> Option<FakePaykitInvoice> {
        self.state
            .lock()
            .expect("fake paykit lock")
            .invoices
            .get(&invoice_id)
            .cloned()
    }

    /// Queue scripted replies for `activate` on one invoice, consumed in
    /// order; the intrinsic contract runs once the queue empties.
    pub fn script_activate(&self, invoice_id: uuid::Uuid, replies: Vec<FakePaykitReply>) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .activate_scripts
            .insert(invoice_id, replies.into());
    }

    /// Holds the next `activate` on one invoice until the returned gate's
    /// `release` is notified (see [`FakeActivateGate`]).
    pub fn gate_activate(&self, invoice_id: uuid::Uuid, commit_first: bool) -> FakeActivateGate {
        let gate = FakeActivateGate {
            commit_first,
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
        };
        self.state
            .lock()
            .expect("fake paykit lock")
            .activate_gates
            .insert(invoice_id, gate.clone());
        gate
    }

    /// Queue scripted replies for `void` on one invoice.
    pub fn script_void(&self, invoice_id: uuid::Uuid, replies: Vec<FakePaykitReply>) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .void_scripts
            .insert(invoice_id, replies.into());
    }

    /// Queue scripted replies for `resolve` on one invoice (the delivery
    /// arm's 408/425/429/5xx and refusal classes, served over real HTTP).
    pub fn script_resolve(&self, invoice_id: uuid::Uuid, replies: Vec<FakePaykitReply>) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .resolve_scripts
            .insert(invoice_id, replies.into());
    }

    /// The allocation mode phase 1 reports (`shared_manual` or
    /// `exclusive`; the double defaults to `exclusive` so pre-W1.15
    /// behaviour is unchanged unless a test opts in).
    pub fn set_allocation_mode(&self, mode: &str) {
        self.state.lock().expect("fake paykit lock").allocation_mode = mode.to_string();
    }

    /// Moves a prepared invoice to a named state (the resolve contract's
    /// `prepared` / `observing` / void-state rows).
    pub fn set_invoice_state(&self, invoice_id: uuid::Uuid, state: &str) {
        let mut guard = self.state.lock().expect("fake paykit lock");
        let invoice = guard
            .invoices
            .get_mut(&invoice_id)
            .expect("invoice prepared");
        invoice.state = state.to_string();
    }

    /// The resolution the double recorded for an invoice, if any.
    pub fn resolution(&self, invoice_id: uuid::Uuid) -> Option<(String, String)> {
        self.state
            .lock()
            .expect("fake paykit lock")
            .resolutions
            .get(&invoice_id)
            .cloned()
    }

    /// Pre-records a resolution on the double (the idempotent-replay and
    /// conflicting-resolution contract rows).
    pub fn record_resolution(&self, invoice_id: uuid::Uuid, resolution: &str, resolved_at: &str) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .resolutions
            .insert(
                invoice_id,
                (resolution.to_string(), resolved_at.to_string()),
            );
    }

    /// Serves a transaction-status body for one bundle id (the order
    /// reference), consumed by the REAL signed status client over HTTP.
    pub fn set_status(&self, bundle_id: &str, body: Value) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .status_bodies
            .insert(bundle_id.to_string(), body);
    }

    /// Serves the seller Receipt route; `receipt` is the Receipt object the
    /// route returns for `invoice_id`, or `Value::Null` for none yet.
    pub fn set_marketplace_receipt(&self, invoice_id: uuid::Uuid, receipt: Value) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .marketplace_receipts
            .get_or_insert_with(HashMap::new)
            .insert(invoice_id, receipt);
    }

    pub fn set_marketplace_status(&self, invoice_id: uuid::Uuid, body: Value) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .marketplace_status_bodies
            .insert(invoice_id, body);
    }

    /// Holds the status answers for `invoice_id` at a barrier of `parties`:
    /// each request reads its body when it arrives and waits until `parties`
    /// requests for the invoice have arrived, then the answers go out
    /// together. The barrier is reusable.
    pub fn rendezvous_marketplace_status(&self, invoice_id: uuid::Uuid, parties: usize) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .marketplace_status_rendezvous =
            Some((invoice_id, Arc::new(tokio::sync::Barrier::new(parties))));
    }

    /// Installs a 2-party rendezvous barrier for `invoice_id` and returns the
    /// barrier handle so a test can pause an in-flight status read, mutate DB
    /// state concurrently, and then release it deterministically.
    pub fn hold_marketplace_status(&self, invoice_id: uuid::Uuid) -> Arc<tokio::sync::Barrier> {
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        self.state
            .lock()
            .expect("fake paykit lock")
            .marketplace_status_rendezvous = Some((invoice_id, Arc::clone(&barrier)));
        barrier
    }

    pub fn clear_marketplace_status_rendezvous(&self) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .marketplace_status_rendezvous = None;
    }

    /// Returns once `count` status requests for `invoice_id` have arrived.
    pub async fn wait_for_marketplace_status_requests(&self, invoice_id: uuid::Uuid, count: usize) {
        let wanted = serde_json::json!(invoice_id);
        loop {
            let (arrived, notify) = {
                let guard = self.state.lock().expect("fake paykit lock");
                (
                    guard
                        .calls
                        .iter()
                        .filter(|call| {
                            call.path == "/marketplace/payment-requests/status"
                                && call.body["invoice_id"] == wanted
                        })
                        .count(),
                    guard.marketplace_status_arrived.clone(),
                )
            };
            if arrived >= count {
                return;
            }
            notify.notified().await;
        }
    }

    pub fn clear_marketplace_status_failure(&self) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .marketplace_status_failure = None;
    }

    pub fn fail_marketplace_status_with(&self, status: u16, code: &str) {
        self.state
            .lock()
            .expect("fake paykit lock")
            .marketplace_status_failure = Some((status, code.to_string()));
    }

    /// Force every transaction-status call to answer `status` (e.g. 503).
    pub fn fail_status_with(&self, status: u16) {
        self.state.lock().expect("fake paykit lock").status_failure = Some(status);
    }

    /// Every call the double received, with the body and the Host header
    /// the client dialed (the repoint assertion).
    pub fn calls(&self) -> Vec<FakePaykitCall> {
        self.state.lock().expect("fake paykit lock").calls.clone()
    }
}

fn paykit_test_verifying_key() -> ed25519_dalek::VerifyingKey {
    let seed: [u8; 32] = hex::decode(TEST_PAYKIT_SIGNING_SEED)
        .expect("test seed decodes")
        .try_into()
        .expect("test seed is 32 bytes");
    ed25519_dalek::SigningKey::from_bytes(&seed).verifying_key()
}

async fn serve_paykit_account(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    axum::extract::Path(creator): axum::extract::Path<String>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let account_status = state.lock().expect("fake paykit lock").account_status;
    if account_status != 200 {
        return StatusCode::from_u16(account_status)
            .expect("valid fake status")
            .into_response();
    }
    let claimed = state
        .lock()
        .expect("fake paykit lock")
        .claimed
        .iter()
        .any(|seller| format!("pubky{seller}") == creator);
    (StatusCode::OK, axum::Json(json!({ "claimed": claimed }))).into_response()
}

/// Upstream `POST /setup/status`: a signed, closed, canonical body
/// `{"creator", "asset"?}` answered with one coarse state.
async fn serve_paykit_setup_status(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let host = header_host(&headers);
    let Some(parsed) = paykit_verify_signed(&state, "POST", "/setup/status", &headers, &body)
    else {
        return paykit_unauthorized();
    };
    let canonical = serde_json_canonicalizer::to_vec(&parsed).expect("canonicalizes");
    let closed = parsed.as_object().is_some_and(|object| {
        object
            .keys()
            .all(|key| matches!(key.as_str(), "creator" | "asset" | "accepted_asset"))
            && object.get("creator").is_some_and(Value::is_string)
            && object
                .get("asset")
                .is_none_or(|asset| matches!(asset.as_str(), Some("BTC" | "USD" | "USDT")))
            && object
                .get("accepted_asset")
                .is_none_or(|asset| matches!(asset.as_str(), Some("BTC" | "USDT")))
    });
    if canonical != body.as_ref() || !closed {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    }
    paykit_record_call(&state, "POST", "/setup/status", &host, &parsed);
    let delay = state.lock().expect("fake paykit lock").setup_status_delay;
    if let Some(delay) = delay {
        tokio::time::sleep(delay).await;
    }
    let guard = state.lock().expect("fake paykit lock");
    if let Some(status) = guard.setup_status_failure {
        return paykit_error(
            StatusCode::from_u16(status).expect("valid fake status"),
            "unavailable",
        );
    }
    if let Some(body) = guard.setup_status_body.clone() {
        return (StatusCode::OK, axum::Json(body)).into_response();
    }
    let creator = parsed["creator"].as_str().unwrap_or_default();
    let seller = creator.strip_prefix("pubky").unwrap_or(creator);
    let question = ["asset", "accepted_asset"].into_iter().find_map(|field| {
        parsed
            .get(field)
            .and_then(Value::as_str)
            .map(|value| format!("{field}:{value}"))
    });
    if let Some((status, body)) = guard.setup_replays.get(&(seller.to_string(), question)) {
        return (
            StatusCode::from_u16(*status).expect("captured status"),
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            body.clone(),
        )
            .into_response();
    }
    let status = guard
        .setup_statuses
        .get(seller)
        .cloned()
        .unwrap_or_else(|| {
            if guard.claimed.iter().any(|claimed| claimed == seller) {
                "ready".to_string()
            } else {
                "setup_required".to_string()
            }
        });
    (StatusCode::OK, axum::Json(json!({ "status": status }))).into_response()
}

async fn serve_paykit_health(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let mut guard = state.lock().expect("fake paykit lock");
    guard.rail_health_requests += 1;
    (
        StatusCode::from_u16(guard.rail_health_status).expect("valid fake status"),
        axum::Json(guard.rail_health.clone()),
    )
        .into_response()
}

/// Verifies the `x-paykit-signature` header exactly as the API the double
/// plays does: over the raw canonical body for the fork, over the request
/// preimage (`paykit_signature_preimage`: method, path, raw body) for
/// upstream. Returns the parsed body on success.
fn paykit_verify_signed(
    state: &Arc<Mutex<FakePaykitState>>,
    method: &str,
    path: &str,
    headers: &axum::http::HeaderMap,
    body: &[u8],
) -> Option<Value> {
    use ed25519_dalek::Verifier;
    let api = state.lock().expect("fake paykit lock").api;
    let mut signatures = headers.get_all("x-paykit-signature").iter();
    let encoded = signatures.next()?.to_str().ok()?;
    if signatures.next().is_some() {
        return None;
    }
    let signature =
        base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, encoded)
            .ok()
            .and_then(|bytes| <[u8; 64]>::try_from(bytes).ok())?;
    let message = match api {
        PaykitApi::Fork => body.to_vec(),
        PaykitApi::Upstream => paykit_signature_preimage(method, path, body),
    };
    paykit_test_verifying_key()
        .verify(&message, &ed25519_dalek::Signature::from_bytes(&signature))
        .ok()?;
    serde_json::from_slice::<Value>(body).ok()
}

fn paykit_unauthorized() -> axum::response::Response {
    use axum::response::IntoResponse;
    (
        StatusCode::UNAUTHORIZED,
        axum::Json(json!({ "error": { "code": "invalid_signature" } })),
    )
        .into_response()
}

fn paykit_error(status: StatusCode, code: &str) -> axum::response::Response {
    use axum::response::IntoResponse;
    (status, axum::Json(json!({ "error": { "code": code } }))).into_response()
}

fn paykit_status_error(status: StatusCode, code: &str) -> axum::response::Response {
    use axum::response::IntoResponse;
    let message = match code {
        "recovery_required" => "payment request requires recovery",
        "invalid_conflict" => "payment request lifecycle is inconsistent",
        "conflict" => "request conflicts with persisted payment state",
        "unavailable" => "payment request state is unavailable",
        _ => "fake paykit status error",
    };
    (
        status,
        axum::Json(json!({ "error": { "code": code, "message": message } })),
    )
        .into_response()
}

fn paykit_record_call(
    state: &Arc<Mutex<FakePaykitState>>,
    method: &str,
    path: &str,
    host: &str,
    body: &Value,
) {
    state
        .lock()
        .expect("fake paykit lock")
        .calls
        .push(FakePaykitCall {
            method: method.to_string(),
            path: path.to_string(),
            host: host.to_string(),
            body: body.clone(),
        });
}

fn header_host(headers: &axum::http::HeaderMap) -> String {
    headers
        .get(axum::http::header::HOST)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string()
}

async fn serve_paykit_payment_request(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let host = header_host(&headers);
    let Some(parsed) =
        paykit_verify_signed(&state, "POST", "/v0/payment-requests", &headers, &body)
    else {
        return paykit_unauthorized();
    };
    paykit_record_call(&state, "POST", "/v0/payment-requests", &host, &parsed);
    let mut guard = state.lock().expect("fake paykit lock");
    if let Some(code) = guard.create_error.clone() {
        let status = StatusCode::from_u16(guard.create_error_status).expect("valid fake status");
        return paykit_error(status, &code);
    }
    guard.requests.push(FakePaykitRequest {
        creator: parsed["creator"].as_str().unwrap_or_default().to_string(),
        reader: parsed["reader"].as_str().unwrap_or_default().to_string(),
        reference: parsed["reference"].as_str().unwrap_or_default().to_string(),
        amount_sats: parsed["amount_sats"].as_u64().unwrap_or_default(),
        expires_at: parsed["expires_at"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
        idempotency_key: parsed["idempotency_key"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
    });
    // paykit-server's phase-1 preflight: the (creator, reference) pair
    // names at most one invoice. A changed binding against it is
    // `invoice_conflict`; an identical one replays by the invoice's state.
    let creator_reference = (
        parsed["creator"].as_str().unwrap_or_default().to_string(),
        parsed["reference"].as_str().unwrap_or_default().to_string(),
    );
    let binding = json!({
        "amount_sats": parsed["amount_sats"],
        "creator": parsed["creator"],
        "reader": parsed["reader"],
        "reference": parsed["reference"],
        "expires_at": parsed["expires_at"],
        "idempotency_key": parsed["idempotency_key"],
    });
    if let Some(prepared) = guard.prepared.get(&creator_reference) {
        if prepared.binding != binding {
            return paykit_error(StatusCode::CONFLICT, "invoice_conflict");
        }
        let state = guard
            .invoices
            .get(&prepared.invoice_id)
            .map(|invoice| invoice.state.clone())
            .unwrap_or_default();
        return match state.as_str() {
            "prepared" | "observing" | "expired_tail" => {
                (StatusCode::OK, axum::Json(prepared.body.clone())).into_response()
            }
            "void_prepare_expired" => paykit_error(StatusCode::CONFLICT, "prepare_expired"),
            _ => paykit_error(StatusCode::CONFLICT, "invoice_finalized"),
        };
    }
    match guard.create_shape {
        FakePaykitCreateShape::LegacyNoContent => StatusCode::NO_CONTENT.into_response(),
        _ => {
            let amount_sats = parsed["amount_sats"].as_u64().unwrap_or_default();
            let invoice_id = uuid::Uuid::new_v4();
            let nonce_sats = guard.nonce_sats;
            let total_sats = amount_sats.wrapping_add(nonce_sats);
            let expires_at = parsed["expires_at"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            let prepare_expires_at = {
                // Microsecond precision, matching timestamptz storage.
                let now =
                    chrono::DateTime::from_timestamp_micros(chrono::Utc::now().timestamp_micros())
                        .expect("microsecond timestamp");
                (now + chrono::Duration::minutes(15)).to_rfc3339()
            };
            guard.invoices.insert(
                invoice_id,
                FakePaykitInvoice {
                    invoice_id,
                    state: "prepared".to_string(),
                    total_sats,
                    expires_at: expires_at.clone(),
                    prepare_expires_at: prepare_expires_at.clone(),
                    multi: None,
                },
            );
            let mut body = json!({
                "invoice_id": invoice_id,
                "state": "prepared",
                "stack_id": guard.stack_id,
                "allocation_mode": guard.allocation_mode,
                "nonce_sats": nonce_sats,
                "total_sats": total_sats,
                "expires_at": expires_at,
                "prepare_expires_at": prepare_expires_at,
                "derived_address_fingerprint": guard.fingerprint,
            });
            match guard.create_shape {
                FakePaykitCreateShape::MissingField => {
                    body.as_object_mut()
                        .expect("body is an object")
                        .remove("prepare_expires_at");
                }
                FakePaykitCreateShape::TotalInconsistent => {
                    body["total_sats"] = json!(total_sats + 1);
                }
                FakePaykitCreateShape::ExpiryLater | FakePaykitCreateShape::ExpiryEarlier => {
                    let shift = if guard.create_shape == FakePaykitCreateShape::ExpiryLater {
                        600
                    } else {
                        -600
                    };
                    let echoed = body["expires_at"].as_str().expect("expires_at present");
                    let shifted = (chrono::DateTime::parse_from_rfc3339(echoed)
                        .expect("request expiry parses")
                        + chrono::Duration::seconds(shift))
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                    body["expires_at"] = json!(shifted);
                }
                _ => {}
            }
            guard.prepared.insert(
                creator_reference,
                FakePaykitPrepared {
                    binding,
                    invoice_id,
                    body: body.clone(),
                },
            );
            (StatusCode::OK, axum::Json(body)).into_response()
        }
    }
}

async fn serve_upstream_prepare(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    const PATH: &str = "/marketplace/payment-requests/prepare";
    let host = header_host(&headers);
    let Some(parsed) = paykit_verify_signed(&state, "POST", PATH, &headers, &body) else {
        return paykit_unauthorized();
    };
    paykit_record_call(&state, "POST", PATH, &host, &parsed);
    if state.lock().expect("fake paykit lock").multi_asset {
        return serve_multi_asset_prepare(&state, parsed);
    }
    let expected = [
        "amount_sats",
        "creator",
        "description",
        "operation_id",
        "payment_window_seconds",
        "reader",
        "reference",
    ];
    let Some(object) = parsed.as_object() else {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    };
    if object.len() != expected.len() || expected.iter().any(|key| !object.contains_key(*key)) {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    }
    let mut guard = state.lock().expect("fake paykit lock");
    if let Some(code) = guard.create_error.clone() {
        return paykit_error(
            StatusCode::from_u16(guard.create_error_status).expect("valid fake status"),
            &code,
        );
    }
    let key = (
        parsed["creator"].as_str().unwrap_or_default().to_string(),
        parsed["operation_id"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
    );
    if let Some(prepared) = guard.prepared.get(&key) {
        return if prepared.binding == parsed {
            (StatusCode::OK, axum::Json(prepared.body.clone())).into_response()
        } else {
            paykit_error(StatusCode::CONFLICT, "operation_conflict")
        };
    }
    let amount_sats = parsed["amount_sats"].as_u64().unwrap_or_default();
    let window = parsed["payment_window_seconds"]
        .as_i64()
        .unwrap_or_default();
    if amount_sats == 0
        || window <= 0
        || uuid::Uuid::parse_str(parsed["reference"].as_str().unwrap_or_default()).is_err()
    {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    }
    let invoice_id = uuid::Uuid::new_v4();
    let now = chrono::Utc::now();
    let prepare_expires_at =
        (now + chrono::Duration::seconds(guard.upstream_prepare_ttl_seconds)).to_rfc3339();
    guard.invoices.insert(
        invoice_id,
        FakePaykitInvoice {
            invoice_id,
            state: "prepared".into(),
            total_sats: amount_sats,
            expires_at: (now + chrono::Duration::seconds(window)).to_rfc3339(),
            prepare_expires_at: prepare_expires_at.clone(),
            multi: None,
        },
    );
    let response = json!({
        "invoice_id": invoice_id,
        "state": "prepared",
        "total_sats": amount_sats,
        "prepare_expires_at": prepare_expires_at,
    });
    guard.prepared.insert(
        key,
        FakePaykitPrepared {
            binding: parsed,
            invoice_id,
            body: response.clone(),
        },
    );
    (StatusCode::OK, axum::Json(response)).into_response()
}

/// The multi-asset prepare: `amount` (base units, as a digit string) and
/// `asset` (`BTC`, `USD` or `USDT`) with an optional `accepted_assets`
/// narrowing. The double derives the offer from what the seller can receive
/// (never adding an asset that was not asked for), fixes the Bitcoin rate
/// once, and answers the shape captured from paykit-server in
/// `tests/fixtures/paykit-server-pk1/` (amounts as digit strings).
fn serve_multi_asset_prepare(
    state: &Arc<Mutex<FakePaykitState>>,
    parsed: Value,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let required = [
        "amount",
        "asset",
        "creator",
        "description",
        "operation_id",
        "payment_window_seconds",
        "reader",
        "reference",
    ];
    let Some(object) = parsed.as_object() else {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    };
    let optional = ["accepted_assets"];
    if required.iter().any(|key| !object.contains_key(*key))
        || object
            .keys()
            .any(|key| !required.contains(&key.as_str()) && !optional.contains(&key.as_str()))
    {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    }
    let mut guard = state.lock().expect("fake paykit lock");
    if let Some(code) = guard.create_error.clone() {
        return paykit_error(
            StatusCode::from_u16(guard.create_error_status).expect("valid fake status"),
            &code,
        );
    }
    let key = (
        parsed["creator"].as_str().unwrap_or_default().to_string(),
        parsed["operation_id"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
    );
    if let Some(prepared) = guard.prepared.get(&key) {
        return if prepared.binding == parsed {
            (StatusCode::OK, axum::Json(prepared.body.clone())).into_response()
        } else {
            paykit_error(StatusCode::CONFLICT, "operation_conflict")
        };
    }
    let amount_text = parsed["amount"].as_str().unwrap_or_default().to_string();
    let amount: u64 = if !amount_text.is_empty() && amount_text.bytes().all(|b| b.is_ascii_digit())
    {
        amount_text.parse().unwrap_or_default()
    } else {
        0
    };
    let asset = parsed["asset"].as_str().unwrap_or_default().to_string();
    let window = parsed["payment_window_seconds"]
        .as_i64()
        .unwrap_or_default();
    if amount == 0
        || window <= 0
        || !matches!(asset.as_str(), "BTC" | "USD" | "USDT")
        || uuid::Uuid::parse_str(parsed["reference"].as_str().unwrap_or_default()).is_err()
    {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    }
    let narrowing: Option<Vec<String>> = match parsed.get("accepted_assets") {
        None => None,
        Some(list) => {
            let Some(list) = list.as_array() else {
                return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
            };
            let names: Vec<String> = list
                .iter()
                .filter_map(|value| value.as_str().map(str::to_string))
                .collect();
            let unique: std::collections::HashSet<&String> = names.iter().collect();
            if names.is_empty()
                || names.len() != list.len()
                || unique.len() != names.len()
                || names
                    .iter()
                    .any(|name| !matches!(name.as_str(), "BTC" | "USDT"))
            {
                return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
            }
            Some(names)
        }
    };
    let seller = key.0.strip_prefix("pubky").unwrap_or(&key.0).to_string();
    let receivable = guard.receivable.get(&seller).cloned().unwrap_or_else(|| {
        if guard.claimed.contains(&seller) {
            vec!["BTC".to_string()]
        } else {
            Vec::new()
        }
    });
    let offered: Vec<String> = ["BTC", "USDT"]
        .into_iter()
        .filter(|name| receivable.iter().any(|have| have == name))
        .filter(|name| {
            narrowing
                .as_ref()
                .is_none_or(|only| only.iter().any(|o| o == name))
        })
        .map(str::to_string)
        .collect();
    if offered.is_empty() {
        return paykit_error(StatusCode::SERVICE_UNAVAILABLE, "seller_setup_pending");
    }
    let rate = u128::from(guard.usd_per_btc);
    let units = u128::from(amount);
    let mut payment_amounts = serde_json::Map::new();
    for name in &offered {
        let payable: u128 = match (asset.as_str(), name.as_str()) {
            ("USD", "BTC") => (units * 100_000_000).div_ceil(rate * 100),
            ("USD", "USDT") => units * 10_000,
            ("BTC", "BTC") => units,
            ("BTC", "USDT") => (units * rate).div_ceil(100),
            _ => return paykit_error(StatusCode::BAD_REQUEST, "invalid_request"),
        };
        payment_amounts.insert(name.clone(), json!(payable.to_string()));
    }
    let invoice_id = uuid::Uuid::new_v4();
    let now = chrono::DateTime::from_timestamp_micros(chrono::Utc::now().timestamp_micros())
        .expect("microsecond timestamp");
    let prepare_expires_at =
        (now + chrono::Duration::seconds(guard.upstream_prepare_ttl_seconds)).to_rfc3339();
    let payment_amounts = Value::Object(payment_amounts);
    guard.invoices.insert(
        invoice_id,
        FakePaykitInvoice {
            invoice_id,
            state: "prepared".into(),
            total_sats: payment_amounts["BTC"]
                .as_str()
                .and_then(|sats| sats.parse().ok())
                .unwrap_or_default(),
            expires_at: (now + chrono::Duration::seconds(window)).to_rfc3339(),
            prepare_expires_at: prepare_expires_at.clone(),
            multi: Some(FakeMultiInvoice {
                amount: amount_text.clone(),
                asset: asset.clone(),
                accepted: offered.clone(),
                payment_amounts: payment_amounts.clone(),
            }),
        },
    );
    let response = json!({
        "invoice_id": invoice_id,
        "state": "prepared",
        "amount": amount_text,
        "asset": asset,
        "accepted_assets": offered,
        "payment_amounts": payment_amounts,
        "rates": {},
        "prepare_expires_at": prepare_expires_at,
    });
    guard.prepared.insert(
        key,
        FakePaykitPrepared {
            binding: parsed,
            invoice_id,
            body: response.clone(),
        },
    );
    (StatusCode::OK, axum::Json(response)).into_response()
}

async fn serve_upstream_command(
    state: Arc<Mutex<FakePaykitState>>,
    command: &'static str,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let path = format!("/marketplace/payment-requests/{command}");
    let host = header_host(&headers);
    let Some(parsed) = paykit_verify_signed(&state, "POST", &path, &headers, &body) else {
        return paykit_unauthorized();
    };
    paykit_record_call(&state, "POST", &path, &host, &parsed);
    let Some(invoice_id) = parsed["invoice_id"]
        .as_str()
        .and_then(|value| value.parse().ok())
    else {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    };
    let mut guard = state.lock().expect("fake paykit lock");
    if let Some((status, code)) = guard.command_failure.clone() {
        return paykit_error(
            StatusCode::from_u16(status).expect("valid fake status"),
            &code,
        );
    }
    if command == "resolve" {
        let outcome = parsed["outcome"].as_str().unwrap_or_default().to_string();
        let resolved_at = chrono::Utc::now().to_rfc3339();
        if let Some((existing, at)) = guard.resolutions.get(&invoice_id) {
            return if existing == &outcome {
                (
                    StatusCode::OK,
                    axum::Json(
                        json!({"invoice_id": invoice_id, "outcome": existing, "resolved_at": at}),
                    ),
                )
                    .into_response()
            } else {
                paykit_error(StatusCode::CONFLICT, "resolution_conflict")
            };
        }
        if !guard.invoices.contains_key(&invoice_id) {
            return paykit_error(StatusCode::NOT_FOUND, "not_found");
        }
        guard
            .resolutions
            .insert(invoice_id, (outcome.clone(), resolved_at.clone()));
        return (
            StatusCode::OK,
            axum::Json(
                json!({"invoice_id": invoice_id, "outcome": outcome, "resolved_at": resolved_at}),
            ),
        )
            .into_response();
    }
    let Some(invoice) = guard.invoices.get_mut(&invoice_id) else {
        return paykit_error(StatusCode::NOT_FOUND, "not_found");
    };
    match command {
        "activate" if invoice.multi.is_some() => {
            let multi = invoice.multi.clone().expect("checked");
            if parsed["amount"].as_str() != Some(multi.amount.as_str())
                || parsed["asset"].as_str() != Some(multi.asset.as_str())
                || parsed.get("total_sats").is_some()
            {
                return paykit_error(StatusCode::CONFLICT, "total_mismatch");
            }
            if invoice.state == "voided" {
                return paykit_error(StatusCode::CONFLICT, "lifecycle_terminal");
            }
            invoice.state = "active".into();
            (
                StatusCode::OK,
                axum::Json(json!({
                    "invoice_id": invoice_id, "state": "active",
                    "activated_at": chrono::Utc::now().to_rfc3339(),
                    "payment_deadline": invoice.expires_at,
                    "amount": multi.amount, "asset": multi.asset,
                    "accepted_assets": multi.accepted,
                    "payment_amounts": multi.payment_amounts,
                })),
            )
                .into_response()
        }
        "activate" => {
            if parsed["total_sats"].as_u64() != Some(invoice.total_sats) {
                return paykit_error(StatusCode::CONFLICT, "total_mismatch");
            }
            if invoice.state == "voided" {
                return paykit_error(StatusCode::CONFLICT, "lifecycle_terminal");
            }
            invoice.state = "active".into();
            (
                StatusCode::OK,
                axum::Json(json!({
                    "invoice_id": invoice_id, "state": "active",
                    "activated_at": chrono::Utc::now().to_rfc3339(),
                    "payment_deadline": invoice.expires_at, "total_sats": invoice.total_sats,
                })),
            )
                .into_response()
        }
        "void" => {
            if invoice.state == "active" {
                return paykit_error(StatusCode::CONFLICT, "invoice_active");
            }
            invoice.state = "voided".into();
            (
                StatusCode::OK,
                axum::Json(json!({
                    "invoice_id": invoice_id, "state": "voided",
                    "voided_at": chrono::Utc::now().to_rfc3339(),
                })),
            )
                .into_response()
        }
        _ => paykit_error(StatusCode::NOT_FOUND, "unknown_command"),
    }
}

async fn serve_upstream_activate(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    serve_upstream_command(state, "activate", headers, body).await
}

async fn serve_upstream_void(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    serve_upstream_command(state, "void", headers, body).await
}

async fn serve_upstream_resolve(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    serve_upstream_command(state, "resolve", headers, body).await
}

/// The intrinsic contract for `activate`/`void` (§B.11.3, §B.11.6): stack
/// identity, unknown invoices, state-machine edges. Scripted replies run
/// first; this runs when no script is queued.
fn paykit_command_contract(
    guard: &mut FakePaykitState,
    invoice_id: uuid::Uuid,
    parsed: &Value,
    command: &str,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    // The echoed stack_id is checked on every command (r7).
    if parsed["stack_id"].as_str().unwrap_or_default() != guard.stack_id {
        return paykit_error(StatusCode::CONFLICT, "stack_identity_mismatch");
    }
    let now = chrono::Utc::now().to_rfc3339();
    let Some(invoice) = guard.invoices.get_mut(&invoice_id) else {
        return paykit_error(StatusCode::NOT_FOUND, "unknown_invoice");
    };
    match command {
        "activate" => {
            // `total_sats` is a guard, not an instruction.
            if parsed["total_sats"].as_u64().unwrap_or_default() != invoice.total_sats {
                return paykit_error(StatusCode::CONFLICT, "activation_total_mismatch");
            }
            match invoice.state.as_str() {
                "prepared" | "observing" => {
                    invoice.state = "observing".to_string();
                    (
                        StatusCode::OK,
                        axum::Json(json!({
                            "invoice_id": invoice_id,
                            "state": "observing",
                            "activated_at": now,
                            "expires_at": invoice.expires_at,
                            "total_sats": invoice.total_sats,
                        })),
                    )
                        .into_response()
                }
                "void_prepare_expired" => paykit_error(StatusCode::CONFLICT, "prepare_expired"),
                _ => paykit_error(StatusCode::CONFLICT, "invoice_finalized"),
            }
        }
        "void" => match invoice.state.as_str() {
            "prepared" | "void_cancelled" => {
                invoice.state = "void_cancelled".to_string();
                (
                    StatusCode::OK,
                    axum::Json(json!({
                        "invoice_id": invoice_id,
                        "state": "void_cancelled",
                        "voided_at": now,
                    })),
                )
                    .into_response()
            }
            "void_prepare_expired" => (
                StatusCode::OK,
                axum::Json(json!({
                    "invoice_id": invoice_id,
                    "state": "void_prepare_expired",
                    "voided_at": now,
                })),
            )
                .into_response(),
            _ => paykit_error(StatusCode::CONFLICT, "invoice_finalized"),
        },
        _ => unreachable!("activate or void"),
    }
}

async fn serve_paykit_activate(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    axum::extract::Path(invoice_id): axum::extract::Path<uuid::Uuid>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    serve_paykit_command(state, invoice_id, "activate", headers, body).await
}

async fn serve_paykit_void(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    axum::extract::Path(invoice_id): axum::extract::Path<uuid::Uuid>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    serve_paykit_command(state, invoice_id, "void", headers, body).await
}

async fn serve_paykit_command(
    state: Arc<Mutex<FakePaykitState>>,
    invoice_id: uuid::Uuid,
    command: &str,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    let host = header_host(&headers);
    let path = format!("/v0/payment-requests/{invoice_id}/{command}");
    let Some(parsed) = paykit_verify_signed(&state, "POST", &path, &headers, &body) else {
        return paykit_unauthorized();
    };
    paykit_record_call(&state, "POST", &path, &host, &parsed);
    let gate = if command == "activate" {
        state
            .lock()
            .expect("fake paykit lock")
            .activate_gates
            .remove(&invoice_id)
    } else {
        None
    };
    if let Some(gate) = gate {
        let committed = gate.commit_first.then(|| {
            let mut guard = state.lock().expect("fake paykit lock");
            paykit_command_contract(&mut guard, invoice_id, &parsed, command)
        });
        gate.entered.notify_one();
        gate.release.notified().await;
        return match committed {
            Some(response) => response,
            None => {
                let mut guard = state.lock().expect("fake paykit lock");
                paykit_command_contract(&mut guard, invoice_id, &parsed, command)
            }
        };
    }
    let scripted = {
        let mut guard = state.lock().expect("fake paykit lock");
        if let Some((status, code)) = guard.command_failure.clone() {
            return paykit_error(
                StatusCode::from_u16(status).expect("valid fake status"),
                &code,
            );
        }
        let scripts = if command == "activate" {
            &mut guard.activate_scripts
        } else {
            &mut guard.void_scripts
        };
        scripts
            .get_mut(&invoice_id)
            .and_then(std::collections::VecDeque::pop_front)
    };
    match scripted {
        Some(FakePaykitReply::Error(status, code)) => paykit_error(
            StatusCode::from_u16(status).expect("valid fake status"),
            &code,
        ),
        Some(FakePaykitReply::ErrorWithRetryAfter(status, code, retry_after)) => {
            use axum::response::IntoResponse;
            (
                StatusCode::from_u16(status).expect("valid fake status"),
                [(axum::http::header::RETRY_AFTER, retry_after)],
                axum::Json(json!({ "error": { "code": code } })),
            )
                .into_response()
        }
        Some(FakePaykitReply::MalformedOk) => {
            use axum::response::IntoResponse;
            (StatusCode::OK, axum::Json(json!({ "unexpected": true }))).into_response()
        }
        Some(FakePaykitReply::NonObservingOk(wrong_state)) => {
            use axum::response::IntoResponse;
            let guard = state.lock().expect("fake paykit lock");
            let invoice = guard.invoices.get(&invoice_id).expect("invoice prepared");
            (
                StatusCode::OK,
                axum::Json(json!({
                    "invoice_id": invoice_id,
                    "state": wrong_state,
                    "activated_at": chrono::Utc::now().to_rfc3339(),
                    "expires_at": invoice.expires_at,
                    "total_sats": invoice.total_sats,
                })),
            )
                .into_response()
        }
        Some(FakePaykitReply::Hang) => {
            // Outlast the client's 10 s timeout, then fail.
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            paykit_error(StatusCode::INTERNAL_SERVER_ERROR, "hung")
        }
        Some(FakePaykitReply::Contract) | None => {
            let mut guard = state.lock().expect("fake paykit lock");
            paykit_command_contract(&mut guard, invoice_id, &parsed, command)
        }
    }
}

/// The intrinsic contract for `resolve` (§B.9 r13): stack identity, unknown
/// invoices, per-state accept/refuse, and idempotency on
/// `(invoice_id, resolution)` — a same-resolution redelivery replays the
/// recorded 200; a conflicting one is `invoice_already_resolved`.
fn paykit_resolve_contract(
    guard: &mut FakePaykitState,
    invoice_id: uuid::Uuid,
    parsed: &Value,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    if parsed["stack_id"].as_str().unwrap_or_default() != guard.stack_id {
        return paykit_error(StatusCode::CONFLICT, "stack_identity_mismatch");
    }
    let resolution = parsed["resolution"].as_str().unwrap_or_default();
    let resolved_at = parsed["resolved_at"].as_str().unwrap_or_default();
    if let Some((existing_resolution, existing_resolved_at)) = guard.resolutions.get(&invoice_id) {
        if existing_resolution == resolution {
            let state = if resolution == "paid_manually" {
                "resolved_paid_manually"
            } else {
                "resolved_closed"
            };
            return (
                StatusCode::OK,
                axum::Json(json!({
                    "invoice_id": invoice_id,
                    "resolution": existing_resolution,
                    "resolved_at": existing_resolved_at,
                    "state": state,
                })),
            )
                .into_response();
        }
        return paykit_error(StatusCode::CONFLICT, "invoice_already_resolved");
    }
    let Some(invoice) = guard.invoices.get(&invoice_id) else {
        return paykit_error(StatusCode::NOT_FOUND, "unknown_invoice");
    };
    match invoice.state.as_str() {
        "prepared" => paykit_error(StatusCode::CONFLICT, "invoice_not_activated"),
        "awaiting_baseline" => paykit_error(StatusCode::CONFLICT, "invoice_baseline_in_progress"),
        "void_baseline_failed" | "void_prepare_expired" | "void_cancelled" => {
            paykit_error(StatusCode::CONFLICT, "invoice_finalized")
        }
        "observing" | "expired_tail" | "expired_final" => {
            let state = if resolution == "paid_manually" {
                "resolved_paid_manually"
            } else {
                "resolved_closed"
            };
            guard.resolutions.insert(
                invoice_id,
                (resolution.to_string(), resolved_at.to_string()),
            );
            guard
                .invoices
                .get_mut(&invoice_id)
                .expect("invoice present")
                .state = state.to_string();
            (
                StatusCode::OK,
                axum::Json(json!({
                    "invoice_id": invoice_id,
                    "resolution": resolution,
                    "resolved_at": resolved_at,
                    "state": state,
                })),
            )
                .into_response()
        }
        _ => paykit_error(StatusCode::CONFLICT, "invoice_finalized"),
    }
}

async fn serve_paykit_resolve(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    axum::extract::Path(invoice_id): axum::extract::Path<uuid::Uuid>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    let host = header_host(&headers);
    let path = format!("/v0/payment-requests/{invoice_id}/resolve");
    let Some(parsed) = paykit_verify_signed(&state, "POST", &path, &headers, &body) else {
        return paykit_unauthorized();
    };
    paykit_record_call(&state, "POST", &path, &host, &parsed);
    let scripted = {
        let mut guard = state.lock().expect("fake paykit lock");
        guard
            .resolve_scripts
            .get_mut(&invoice_id)
            .and_then(std::collections::VecDeque::pop_front)
    };
    match scripted {
        Some(FakePaykitReply::Error(status, code)) => paykit_error(
            StatusCode::from_u16(status).expect("valid fake status"),
            &code,
        ),
        Some(FakePaykitReply::ErrorWithRetryAfter(status, code, retry_after)) => {
            use axum::response::IntoResponse;
            (
                StatusCode::from_u16(status).expect("valid fake status"),
                [(axum::http::header::RETRY_AFTER, retry_after)],
                axum::Json(json!({ "error": { "code": code } })),
            )
                .into_response()
        }
        Some(FakePaykitReply::MalformedOk) => {
            use axum::response::IntoResponse;
            (StatusCode::OK, axum::Json(json!({ "unexpected": true }))).into_response()
        }
        Some(FakePaykitReply::NonObservingOk(_)) | Some(FakePaykitReply::Hang) => {
            paykit_error(StatusCode::INTERNAL_SERVER_ERROR, "hung")
        }
        Some(FakePaykitReply::Contract) | None => {
            let mut guard = state.lock().expect("fake paykit lock");
            paykit_resolve_contract(&mut guard, invoice_id, &parsed)
        }
    }
}

/// The strict transaction-status body shape (`paykit.bitcoin_status/v2`,
/// W1.14): contract version, status, the creator's CURRENT allocation
/// mode, the mandatory `late_settlement` boolean (an on-time settlement
/// reports `false`), and the optional observation facts.
pub fn bitcoin_status_v2(
    status: &str,
    amount_matched: bool,
    allocation_mode: &str,
    txid: Option<&str>,
    observed_sats: Option<u64>,
    confirmations: Option<u32>,
) -> Value {
    let mut body = json!({
        "contract_version": "paykit.bitcoin_status/v2",
        "status": status,
        "amount_matched": amount_matched,
        "allocation_mode": allocation_mode,
        "late_settlement": false,
    });
    if let Some(txid) = txid {
        body["txid"] = json!(txid);
    }
    if let Some(sats) = observed_sats {
        body["observed_sats"] = json!(sats);
    }
    if let Some(confs) = confirmations {
        body["confirmations"] = json!(confs);
    }
    body
}

async fn serve_paykit_status(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let host = header_host(&headers);
    let Some(parsed) =
        paykit_verify_signed(&state, "POST", "/transactions/status", &headers, &body)
    else {
        return paykit_unauthorized();
    };
    paykit_record_call(&state, "POST", "/transactions/status", &host, &parsed);
    let bundle_id = parsed["bundle_id"].as_str().unwrap_or_default();
    let body = {
        let guard = state.lock().expect("fake paykit lock");
        if let Some(status) = guard.status_failure {
            return paykit_error(
                StatusCode::from_u16(status).expect("valid fake status"),
                "unavailable",
            );
        }
        guard.status_bodies.get(bundle_id).cloned()
    };
    match body {
        Some(body) => (StatusCode::OK, axum::Json(body)).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// paykit-server's seller Receipt route (pubky/paykit-server#139): signed
/// `{creator, invoice_id}` in, `{invoice_id, receipt}` out; a server without
/// the route, or an unknown invoice, answers `404`.
async fn serve_marketplace_receipt(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    const PATH: &str = "/marketplace/payment-requests/receipt";
    let host = header_host(&headers);
    if state
        .lock()
        .expect("fake paykit lock")
        .marketplace_receipts
        .is_none()
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(parsed) = paykit_verify_signed(&state, "POST", PATH, &headers, &body) else {
        return paykit_unauthorized();
    };
    let Some(invoice_id) = parsed["invoice_id"]
        .as_str()
        .and_then(|value| value.parse::<uuid::Uuid>().ok())
    else {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    };
    paykit_record_call(&state, "POST", PATH, &host, &parsed);
    let receipt = state
        .lock()
        .expect("fake paykit lock")
        .marketplace_receipts
        .as_ref()
        .and_then(|receipts| receipts.get(&invoice_id).cloned());
    match receipt {
        Some(receipt) => {
            axum::Json(json!({ "invoice_id": invoice_id, "receipt": receipt })).into_response()
        }
        None => paykit_error(StatusCode::NOT_FOUND, "invoice_not_found"),
    }
}

async fn serve_marketplace_status(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaykitState>>>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    const PATH: &str = "/marketplace/payment-requests/status";
    let host = header_host(&headers);
    let Some(parsed) = paykit_verify_signed(&state, "POST", PATH, &headers, &body) else {
        return paykit_unauthorized();
    };
    let Some(object) = parsed.as_object() else {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    };
    if object.len() != 2 || !object.contains_key("creator") || !object.contains_key("invoice_id") {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    }
    let Some(invoice_id) = parsed["invoice_id"]
        .as_str()
        .and_then(|value| value.parse().ok())
    else {
        return paykit_error(StatusCode::BAD_REQUEST, "invalid_request");
    };
    paykit_record_call(&state, "POST", PATH, &host, &parsed);
    let response = {
        let guard = state.lock().expect("fake paykit lock");
        if let Some((status, code)) = &guard.marketplace_status_failure {
            return paykit_status_error(StatusCode::from_u16(*status).unwrap(), code);
        }
        guard.marketplace_status_bodies.get(&invoice_id).cloned()
    };
    // The body is fixed when the request arrives; the rendezvous only holds
    // the answer, so two polls can read different bodies and still overlap.
    let (rendezvous, arrived) = {
        let guard = state.lock().expect("fake paykit lock");
        (
            guard
                .marketplace_status_rendezvous
                .clone()
                .filter(|(invoice, _)| *invoice == invoice_id),
            guard.marketplace_status_arrived.clone(),
        )
    };
    arrived.notify_one();
    if let Some((_, barrier)) = rendezvous {
        barrier.wait().await;
    }
    match response {
        Some(response) => (StatusCode::OK, axum::Json(response)).into_response(),
        None => paykit_error(StatusCode::NOT_FOUND, "not_found"),
    }
}

pub async fn spawn_fake_paykit() -> FakePaykit {
    let stack_id = format!("test-stack:{}", uuid::Uuid::new_v4());
    let state = Arc::new(Mutex::new(FakePaykitState {
        claimed: Vec::new(),
        create_error: None,
        create_error_status: 409,
        command_failure: None,
        create_shape: FakePaykitCreateShape::Full,
        upstream_prepare_ttl_seconds: 15 * 60,
        nonce_sats: 437,
        stack_id: stack_id.clone(),
        allocation_mode: "exclusive".to_string(),
        fingerprint: "3f7a1c9e5b204d86".to_string(),
        requests: Vec::new(),
        invoices: HashMap::new(),
        prepared: HashMap::new(),
        activate_scripts: HashMap::new(),
        void_scripts: HashMap::new(),
        resolve_scripts: HashMap::new(),
        activate_gates: HashMap::new(),
        resolutions: HashMap::new(),
        status_bodies: HashMap::new(),
        marketplace_status_bodies: HashMap::new(),
        marketplace_receipts: None,
        marketplace_status_failure: None,
        marketplace_status_rendezvous: None,
        marketplace_status_arrived: Arc::new(tokio::sync::Notify::new()),
        status_failure: None,
        calls: Vec::new(),
        rail_health: json!({
            "status": "ready",
            "bitcoin_offer_available": true,
            "stack_id": stack_id,
        }),
        rail_health_requests: 0,
        rail_health_status: 200,
        account_status: 200,
        api: PaykitApi::Fork,
        multi_asset: false,
        receivable: HashMap::new(),
        usd_per_btc: 100_000,
        setup_statuses: HashMap::new(),
        setup_status_failure: None,
        setup_status_body: None,
        setup_replays: HashMap::new(),
        setup_status_delay: None,
    }));
    let router = Router::new()
        .route("/health/ready", axum::routing::get(serve_paykit_health))
        .route(
            "/v0/accounts/{creator}",
            axum::routing::get(serve_paykit_account),
        )
        .route(
            "/setup/status",
            axum::routing::post(serve_paykit_setup_status),
        )
        .route(
            "/v0/payment-requests",
            axum::routing::post(serve_paykit_payment_request),
        )
        .route(
            "/v0/payment-requests/{invoice_id}/activate",
            axum::routing::post(serve_paykit_activate),
        )
        .route(
            "/v0/payment-requests/{invoice_id}/void",
            axum::routing::post(serve_paykit_void),
        )
        .route(
            "/v0/payment-requests/{invoice_id}/resolve",
            axum::routing::post(serve_paykit_resolve),
        )
        .route(
            "/marketplace/payment-requests/prepare",
            axum::routing::post(serve_upstream_prepare),
        )
        .route(
            "/marketplace/payment-requests/activate",
            axum::routing::post(serve_upstream_activate),
        )
        .route(
            "/marketplace/payment-requests/void",
            axum::routing::post(serve_upstream_void),
        )
        .route(
            "/marketplace/payment-requests/resolve",
            axum::routing::post(serve_upstream_resolve),
        )
        .route(
            "/marketplace/payment-requests/status",
            axum::routing::post(serve_marketplace_status),
        )
        .route(
            "/marketplace/payment-requests/receipt",
            axum::routing::post(serve_marketplace_receipt),
        )
        .route(
            "/transactions/status",
            axum::routing::post(serve_paykit_status),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("fake paykit binds");
    let addr = listener.local_addr().expect("fake paykit address");
    tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("fake paykit serves");
    });
    FakePaykit {
        state,
        base_url: format!("http://{addr}"),
    }
}

/// Programmable paykit status source for worker tests, keyed by reference.
#[derive(Default)]
pub struct FakePaykitStatus {
    outcomes: Mutex<HashMap<String, PaykitStatusOutcome>>,
    receipts: Mutex<HashMap<uuid::Uuid, marketplace_service::payments::SellerReceiptOutcome>>,
}

/// The validated-facts bundle for a worker-test outcome on an
/// `exclusive` creator (the pre-W1.15 automatic path).
pub fn exclusive_facts() -> marketplace_service::payments::PaykitStatusFacts {
    marketplace_service::payments::PaykitStatusFacts {
        allocation_mode: "exclusive".to_string(),
        late_settlement: false,
        payment_deadline: None,
        observation: Default::default(),
        amount_matched: None,
    }
}

impl FakePaykitStatus {
    pub fn set_outcome(&self, reference: &str, outcome: PaykitStatusOutcome) {
        self.outcomes
            .lock()
            .expect("fake paykit status lock")
            .insert(reference.to_string(), outcome);
    }

    /// What the seller Receipt route answers for `invoice_id`; unset reads as
    /// a server without the route.
    pub fn set_receipt(
        &self,
        invoice_id: uuid::Uuid,
        outcome: marketplace_service::payments::SellerReceiptOutcome,
    ) {
        self.receipts
            .lock()
            .expect("fake paykit receipt lock")
            .insert(invoice_id, outcome);
    }
}

impl PaykitStatusSource for FakePaykitStatus {
    fn seller_receipt<'a>(
        &'a self,
        _seller_pubky: &'a str,
        invoice_id: uuid::Uuid,
    ) -> Pin<
        Box<dyn Future<Output = marketplace_service::payments::SellerReceiptOutcome> + Send + 'a>,
    > {
        Box::pin(async move {
            self.receipts
                .lock()
                .expect("fake paykit receipt lock")
                .get(&invoice_id)
                .cloned()
                .unwrap_or(marketplace_service::payments::SellerReceiptOutcome::Unsupported)
        })
    }

    fn status<'a>(
        &'a self,
        _seller_pubky: &'a str,
        reference: &'a str,
    ) -> Pin<Box<dyn Future<Output = PaykitStatusOutcome> + Send + 'a>> {
        Box::pin(async move {
            self.outcomes
                .lock()
                .expect("fake paykit status lock")
                .get(reference)
                .cloned()
                .unwrap_or(PaykitStatusOutcome::NotFound)
        })
    }
}

/// A test app with the payment-methods runtime enabled, wired to fresh
/// paykit-server and PayPal IPN doubles through the real HTTP clients.
pub async fn test_app_with_payments(pool: PgPool) -> (TestApp, FakePaykit) {
    let (app, paykit, _ipn) = test_app_with_payments_and_ipn(pool).await;
    (app, paykit)
}

/// [`test_app_with_payments`] plus the handle to the PayPal IPN validation
/// double, for tests posting IPN messages.
pub async fn test_app_with_payments_and_ipn(pool: PgPool) -> (TestApp, FakePaykit, FakePaypalIpn) {
    let (app, paykit, ipn) = test_app_with_payments_full(pool).await;
    (app, paykit, ipn)
}

pub async fn test_app_with_payments_full(pool: PgPool) -> (TestApp, FakePaykit, FakePaypalIpn) {
    test_app_with_payments_config(pool, Config::for_tests()).await
}

/// A payments-enabled app whose Paykit client dials a live paykit-server at
/// `paykit_base_url`. The clock starts at the current second: paykit-server
/// refuses a payment request whose `expires_at` is in its past.
pub async fn test_app_with_live_paykit(pool: PgPool, paykit_base_url: &str) -> TestApp {
    let ipn = spawn_fake_paypal_ipn().await;
    let runtime = Arc::new(PaymentsRuntime {
        secret_cipher: SellerSecretCipher::from_hex(TEST_SELLER_SECRET_KEY)
            .expect("test seller secret key parses"),
        paykit: Some(
            PaykitClient::new(paykit_base_url, TEST_PAYKIT_SIGNING_SEED)
                .expect("live paykit client builds")
                .with_api(PaykitApi::Upstream),
        ),
        paypal_ipn: PaypalIpnVerifier::new(&ipn.base_url).expect("fake ipn verifier builds"),
    });
    let now = DateTime::from_timestamp(Utc::now().timestamp(), 0).expect("current second");
    let clock = Arc::new(AdjustableClock::new(now));
    let state = AppState::new(pool.clone(), clock.clone(), Config::for_tests())
        .with_payments(Some(runtime))
        .with_homeserver(Some(Arc::new(CommandMirrorHomeserver)));
    TestApp {
        router: build_router(state.clone()),
        pool,
        clock,
        state,
    }
}

/// Makes every `paykit.activate` outbox insert fail, so a bitcoin bind
/// whose phase 1 succeeded rolls back (and fires its courtesy void).
pub async fn fail_activation_intent_inserts(pool: &PgPool) {
    sqlx::query(
        "CREATE FUNCTION fail_paykit_activate() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN IF NEW.kind = 'paykit.activate' THEN \
         RAISE EXCEPTION 'injected bind persistence failure'; END IF; RETURN NEW; END $$",
    )
    .execute(pool)
    .await
    .expect("fault function");
    sqlx::query(
        "CREATE TRIGGER fail_paykit_activate BEFORE INSERT ON outbox \
         FOR EACH ROW EXECUTE FUNCTION fail_paykit_activate()",
    )
    .execute(pool)
    .await
    .expect("fault trigger");
}

pub async fn restore_activation_intent_inserts(pool: &PgPool) {
    sqlx::query("DROP TRIGGER fail_paykit_activate ON outbox")
        .execute(pool)
        .await
        .expect("fault trigger dropped");
}

/// An authenticated actor for a known ed25519 secret (hex).
pub async fn actor_from_secret(app: &TestApp, secret_hex: &str) -> TestActor {
    let secret: [u8; 32] = hex::decode(secret_hex)
        .expect("secret is hex")
        .try_into()
        .expect("secret is 32 bytes");
    let keypair = Keypair::from_secret(&secret);
    let pubky = keypair.public_key().z32();
    let token = authenticate(app, &keypair).await;
    TestActor {
        keypair,
        pubky,
        token,
    }
}

/// [`test_app_with_payments_full`] with a caller-supplied `Config` so bind
/// gates (allow-list, amount caps, disabled rails, PayPal checkout host)
/// can be set in-process.
pub async fn test_app_with_payments_config(
    pool: PgPool,
    config: Config,
) -> (TestApp, FakePaykit, FakePaypalIpn) {
    test_app_with_payments_api(pool, config, PaykitApi::Fork).await
}

/// A payments-enabled app whose Paykit client and Paykit double both play
/// the upstream API (request-preimage signatures, signed `/setup/status`).
pub async fn test_app_with_upstream_paykit(pool: PgPool) -> (TestApp, FakePaykit) {
    let (app, paykit, _ipn) =
        test_app_with_payments_api(pool, Config::for_tests(), PaykitApi::Upstream).await;
    (app, paykit)
}

/// A payments-enabled app on the given Paykit API with a caller-supplied
/// config, for tests that turn a flag or a Paykit asset list on.
pub async fn test_app_with_paykit_api_config(
    pool: PgPool,
    config: Config,
    api: PaykitApi,
) -> (TestApp, FakePaykit) {
    let (app, paykit, _ipn) = test_app_with_payments_api(pool, config, api).await;
    (app, paykit)
}

async fn test_app_with_payments_api(
    pool: PgPool,
    config: Config,
    api: PaykitApi,
) -> (TestApp, FakePaykit, FakePaypalIpn) {
    let paykit = spawn_fake_paykit().await;
    if api == PaykitApi::Upstream {
        paykit.use_upstream_api();
    }
    let ipn = spawn_fake_paypal_ipn().await;
    let runtime = Arc::new(PaymentsRuntime {
        secret_cipher: SellerSecretCipher::from_hex(TEST_SELLER_SECRET_KEY)
            .expect("test seller secret key parses"),
        paykit: Some(
            PaykitClient::new(&paykit.base_url, TEST_PAYKIT_SIGNING_SEED)
                .expect("fake paykit client builds")
                .with_api(api),
        ),
        paypal_ipn: PaypalIpnVerifier::new(&ipn.base_url).expect("fake ipn verifier builds"),
    });
    let now = if api == PaykitApi::Upstream {
        Utc::now()
    } else {
        NOW.parse().expect("valid test timestamp")
    };
    let clock = Arc::new(AdjustableClock::new(now));
    let state = AppState::new(pool.clone(), clock.clone(), config)
        .with_payments(Some(runtime))
        .with_homeserver(Some(Arc::new(CommandMirrorHomeserver)));
    (
        TestApp {
            router: build_router(state.clone()),
            pool,
            clock,
            state,
        },
        paykit,
        ipn,
    )
}

/// [`test_app_with_payments`] plus the FX feed double: the app's configured
/// `fx_feed_url` is overridden IN-PROCESS (a release binary cannot be
/// repointed by environment) to point at a local scripted Blocktank double
/// whose fetch counter the idempotency tests assert against.
pub async fn test_app_with_payments_and_fx(
    pool: PgPool,
) -> (TestApp, FakePaykit, fx_feed::FakeFxFeed) {
    test_app_with_payments_and_fx_api(pool, PaykitApi::Fork).await
}

/// [`test_app_with_payments_and_fx`] with both the Paykit client and double
/// using the upstream lifecycle API.
pub async fn test_app_with_upstream_paykit_and_fx(
    pool: PgPool,
) -> (TestApp, FakePaykit, fx_feed::FakeFxFeed) {
    test_app_with_payments_and_fx_api(pool, PaykitApi::Upstream).await
}

async fn test_app_with_payments_and_fx_api(
    pool: PgPool,
    api: PaykitApi,
) -> (TestApp, FakePaykit, fx_feed::FakeFxFeed) {
    test_app_with_paykit_fx_config(pool, Config::for_tests(), api).await
}

/// A payments-enabled app on the given Paykit API with a caller-supplied
/// config and the FX feed double (the config's `fx_feed_url` is overridden
/// in-process). On the upstream API the app clock is the real instant, since
/// the Paykit double stamps real deadlines.
pub async fn test_app_with_paykit_fx_config(
    pool: PgPool,
    mut config: Config,
    api: PaykitApi,
) -> (TestApp, FakePaykit, fx_feed::FakeFxFeed) {
    let paykit = spawn_fake_paykit().await;
    if api == PaykitApi::Upstream {
        paykit.use_upstream_api();
    }
    let ipn = spawn_fake_paypal_ipn().await;
    let fx = fx_feed::spawn_fake_fx().await;
    let runtime = Arc::new(PaymentsRuntime {
        secret_cipher: SellerSecretCipher::from_hex(TEST_SELLER_SECRET_KEY)
            .expect("test seller secret key parses"),
        paykit: Some(
            PaykitClient::new(&paykit.base_url, TEST_PAYKIT_SIGNING_SEED)
                .expect("fake paykit client builds")
                .with_api(api),
        ),
        paypal_ipn: PaypalIpnVerifier::new(&ipn.base_url).expect("fake ipn verifier builds"),
    });
    let now: DateTime<Utc> = if api == PaykitApi::Upstream {
        Utc::now()
    } else {
        NOW.parse().expect("valid test timestamp")
    };
    let clock = Arc::new(AdjustableClock::new(now));
    config.fx_feed_url = fx.base_url.clone();
    let state = AppState::new(pool.clone(), clock.clone(), config)
        .with_payments(Some(runtime))
        .with_homeserver(Some(Arc::new(CommandMirrorHomeserver)));
    (
        TestApp {
            router: build_router(state.clone()),
            pool,
            clock,
            state,
        },
        paykit,
        fx,
    )
}

/// A test app on the given pool whose payments runtime points its paykit
/// leg at an arbitrary base URL (the repoint test's "second deployment"),
/// with a fresh IPN double.
pub async fn test_app_with_paykit_base(pool: PgPool, paykit_base_url: &str) -> TestApp {
    let ipn = spawn_fake_paypal_ipn().await;
    let runtime = Arc::new(PaymentsRuntime {
        secret_cipher: SellerSecretCipher::from_hex(TEST_SELLER_SECRET_KEY)
            .expect("test seller secret key parses"),
        paykit: Some(
            PaykitClient::new(paykit_base_url, TEST_PAYKIT_SIGNING_SEED)
                .expect("fake paykit client builds"),
        ),
        paypal_ipn: PaypalIpnVerifier::new(&ipn.base_url).expect("fake ipn verifier builds"),
    });
    let now: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let state = AppState::new(pool.clone(), clock.clone(), Config::for_tests())
        .with_payments(Some(runtime))
        .with_homeserver(Some(Arc::new(CommandMirrorHomeserver)));
    TestApp {
        router: build_router(state.clone()),
        pool,
        clock,
        state,
    }
}

#[derive(Default)]
struct FakePaypalIpnState {
    /// Answer `INVALID` instead of `VERIFIED`.
    reject: bool,
    /// Answer HTTP 503, as an unreachable PayPal validation endpoint does.
    unavailable: bool,
    /// Raw postback bodies received (each must carry `cmd=_notify-validate`).
    postbacks: Vec<String>,
}

/// A local double of PayPal's IPN validation endpoint, reached through the
/// REAL [`PaypalIpnVerifier`], so the postback body shape and verdict
/// mapping are exercised end to end.
pub struct FakePaypalIpn {
    state: Arc<Mutex<FakePaypalIpnState>>,
    pub base_url: String,
}

impl FakePaypalIpn {
    pub fn reject(&self) {
        self.state.lock().expect("fake ipn lock").reject = true;
    }

    pub fn set_unavailable(&self, unavailable: bool) {
        self.state.lock().expect("fake ipn lock").unavailable = unavailable;
    }

    pub fn postbacks(&self) -> Vec<String> {
        self.state.lock().expect("fake ipn lock").postbacks.clone()
    }
}

async fn serve_paypal_ipn_validation(
    axum::extract::State(state): axum::extract::State<Arc<Mutex<FakePaypalIpnState>>>,
    body: String,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let mut guard = state.lock().expect("fake ipn lock");
    guard.postbacks.push(body);
    if guard.unavailable {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let answer = if guard.reject { "INVALID" } else { "VERIFIED" };
    (StatusCode::OK, answer.to_string()).into_response()
}

pub async fn spawn_fake_paypal_ipn() -> FakePaypalIpn {
    let state: Arc<Mutex<FakePaypalIpnState>> = Arc::default();
    let router = Router::new()
        .route("/", axum::routing::post(serve_paypal_ipn_validation))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("fake paypal ipn binds");
    let addr = listener.local_addr().expect("fake paypal ipn address");
    tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("fake paypal ipn serves");
    });
    FakePaypalIpn {
        state,
        base_url: format!("http://{addr}"),
    }
}

/// A SAT-denominated register command so bitcoin binding has a
/// satoshi-priced order to work with.
pub fn register_sat_command(seller_pubky: &str, quantity: i64) -> Value {
    let mut command = register_command(seller_pubky, quantity);
    command["payload"]["unit_price"] =
        json!({ "amount_minor": 50_000, "currency": "SAT", "exponent": 0 });
    command
}

/// Deterministic digital delivery sealing key, distinct from every other
/// test key.
pub const TEST_DIGITAL_ENCRYPTION_KEY: &str =
    "8888888888888888888888888888888888888888888888888888888888888888";
pub const TEST_DIGITAL_PREVIOUS_ENCRYPTION_KEY: &str =
    "9999999999999999999999999999999999999999999999999999999999999999";

pub fn test_digital_keys() -> Arc<marketplace_service::digital::DigitalKeys> {
    Arc::new(
        marketplace_service::digital::DigitalKeys::from_hex(TEST_DIGITAL_ENCRYPTION_KEY, None)
            .expect("test digital keys"),
    )
}

type DeliverableMap = Arc<Mutex<HashMap<(String, String, String), Vec<u8>>>>;

/// Serves seller deliverables at the production path over real HTTP, keyed
/// by `pubky-host`, and counts every request it answers.
pub struct DeliverableServer {
    blobs: DeliverableMap,
    requests: Arc<std::sync::atomic::AtomicUsize>,
    pub base_url: String,
}

impl DeliverableServer {
    pub fn put(&self, seller_pubky: &str, deliverable_id: &str, version: i64, bytes: Vec<u8>) {
        self.blobs.lock().expect("deliverables lock").insert(
            (
                seller_pubky.to_string(),
                deliverable_id.to_string(),
                version.to_string(),
            ),
            bytes,
        );
    }

    pub fn requests(&self) -> usize {
        self.requests.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[derive(Clone)]
struct DeliverableServerState {
    blobs: DeliverableMap,
    requests: Arc<std::sync::atomic::AtomicUsize>,
}

async fn serve_deliverable(
    axum::extract::State(state): axum::extract::State<DeliverableServerState>,
    axum::extract::Path((deliverable_id, version)): axum::extract::Path<(String, String)>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    state
        .requests
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let seller = headers
        .get("pubky-host")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let stored = state
        .blobs
        .lock()
        .expect("deliverables lock")
        .get(&(seller, deliverable_id, version))
        .cloned();
    match stored {
        Some(bytes) => (StatusCode::OK, bytes).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

pub async fn spawn_deliverable_server() -> DeliverableServer {
    let state = DeliverableServerState {
        blobs: Arc::default(),
        requests: Arc::default(),
    };
    let router = Router::new()
        .route(
            "/pub/pubky.app/marketplace/v1/deliverables/{deliverable_id}/{version}",
            axum::routing::get(serve_deliverable),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("deliverable server binds");
    let addr = listener.local_addr().expect("deliverable server address");
    tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("deliverable server serves");
    });
    DeliverableServer {
        blobs: state.blobs,
        requests: state.requests,
        base_url: format!("http://{addr}"),
    }
}

/// Listing records from the command mirror; deliverables through the real
/// [`HttpHomeserverClient`] against a [`DeliverableServer`].
struct DigitalTestHomeserver {
    http: HttpHomeserverClient,
}

impl HomeserverListingClient for DigitalTestHomeserver {
    fn fetch_listing<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        CommandMirrorHomeserver.fetch_listing(seller_pubky, listing_id)
    }

    fn fetch_listing_raw<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverRawFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        CommandMirrorHomeserver.fetch_listing_raw(seller_pubky, listing_id)
    }

    fn fetch_drop<'a>(
        &'a self,
        seller_pubky: &'a str,
        drop_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::HomeserverFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        CommandMirrorHomeserver.fetch_drop(seller_pubky, drop_id)
    }

    fn fetch_deliverable_digest<'a>(
        &'a self,
        seller_pubky: &'a str,
        deliverable_id: &'a str,
        version: i64,
        max_len: u64,
    ) -> Pin<
        Box<
            dyn Future<Output = marketplace_service::homeserver::DeliverableFetchOutcome>
                + Send
                + 'a,
        >,
    > {
        self.http
            .fetch_deliverable_digest(seller_pubky, deliverable_id, version, max_len)
    }
}

/// A test app with digital delivery keyed (or not) and a deliverable
/// server behind the real homeserver client.
pub async fn test_app_with_digital(
    pool: PgPool,
    keys: Option<Arc<marketplace_service::digital::DigitalKeys>>,
    config: Config,
) -> (TestApp, DeliverableServer) {
    let server = spawn_deliverable_server().await;
    let now: DateTime<Utc> = NOW.parse().expect("valid test timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let homeserver = DigitalTestHomeserver {
        http: HttpHomeserverClient::new(&server.base_url).expect("deliverable client builds"),
    };
    let state = AppState::new(pool.clone(), clock.clone(), config)
        .with_homeserver(Some(Arc::new(homeserver)))
        .with_digital(keys);
    (
        TestApp {
            router: build_router(state.clone()),
            pool,
            clock,
            state,
        },
        server,
    )
}

/// [`test_app_with_payments_and_ipn`] with digital delivery keyed and a
/// deliverable server behind the real homeserver client, so digital orders
/// can be confirmed through the real Paykit and PayPal rails.
pub async fn test_app_with_payments_and_digital(
    pool: PgPool,
) -> (TestApp, FakePaykit, FakePaypalIpn, DeliverableServer) {
    let (app, paykit, ipn) = test_app_with_payments_and_ipn(pool).await;
    let server = spawn_deliverable_server().await;
    let homeserver = DigitalTestHomeserver {
        http: HttpHomeserverClient::new(&server.base_url).expect("deliverable client builds"),
    };
    let state = app
        .state
        .clone()
        .with_homeserver(Some(Arc::new(homeserver)))
        .with_digital(Some(test_digital_keys()));
    (
        TestApp {
            router: build_router(state.clone()),
            pool: app.pool,
            clock: app.clock,
            state,
        },
        paykit,
        ipn,
        server,
    )
}
