//! One Paykit bind (`paykit`) for every asset a seller accepts: the request
//! the service sends, the offer it records, settlement on the rail the buyer
//! actually paid, USDT finality gating physical fulfilment, both rails paid,
//! and the compatibility rules (rc16 upstream, fork, legacy `bitcoin` bind).
//!
//! The Marketplace status bodies built here have the shape of the bodies
//! captured from paykit-server (`usdt_arbitrum` with `observed_amount`,
//! `accepted_assets`, `payment_amounts` as digit strings, `paid_asset`), with
//! this order's amounts; `single_paykit_captured_test.rs` replays the
//! captured bodies themselves, byte for byte.

mod common;

use axum::http::StatusCode;
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use common::fx_feed::{fx_body, FakeFxFeed};
use common::lock_order::{hold_order_row, wait_until_blocked_by};
use common::paykit_review::{
    create_sat_order, delivered_notifications, enable_bitcoin, poll_now, resolve_call,
};
use common::*;
use marketplace_service::bitcoin_review::{watch_manual_reviews, MANUAL_REVIEW_INACTIVITY_DAYS};
use marketplace_service::clock::Clock;
use marketplace_service::config::{Config, PaymentConfirmation};
use marketplace_service::payment_attempt::{MarketplaceAssets, MarketplaceContract};
use marketplace_service::payments::{attempt_reference, PaykitApi};
use marketplace_service::workers::drain_outbox;
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::sync::Notify;
use uuid::Uuid;

const RATE: &str = "77197";
const TOTAL_CENTS: u64 = 13_700;
/// What an underpaid USDT leg (`usdt_leg` unmatched) actually sent: one USDT short.
const UNDERPAID_CENTS: u64 = TOTAL_CENTS - 100;
const TOTAL_USDT_UNITS: u64 = 137_000_000;
const TX_HASH: &str = "0x9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c";
const BTC_TXID: &str = "00000000000000000000000000000000000000000000000000000000000000a1";

fn quoted_sats() -> u64 {
    (u128::from(TOTAL_CENTS) * 100_000_000).div_ceil(100 * 77_197) as u64
}

fn config(usdt_flag: bool, multi_asset: bool, usdt_listed: bool) -> Config {
    let mut config = Config::for_tests();
    config.usdt_payments_enabled = usdt_flag;
    if multi_asset {
        config.paykit_marketplace_contract = MarketplaceContract::MultiAsset;
    }
    if usdt_listed {
        config.paykit_marketplace_assets =
            MarketplaceAssets::parse(Some("BTC,USDT"), PaykitApi::Upstream).expect("assets parse");
    }
    config
}

struct Fixture {
    app: TestApp,
    paykit: FakePaykit,
    fx: FakeFxFeed,
    seller: TestActor,
    buyer: TestActor,
}

struct Setup {
    api: PaykitApi,
    usdt_flag: bool,
    /// The deployed paykit-server speaks the multi-asset contract.
    multi_asset: bool,
    /// The deployment lists USDT in `PAYKIT_MARKETPLACE_ASSETS`.
    usdt_listed: bool,
    consent: bool,
    receivable: &'static [&'static str],
    usd_listing: bool,
}

impl Setup {
    /// The deployment this change targets: upstream rc17, USDT on, a seller
    /// who accepts both assets.
    fn both() -> Self {
        Self {
            api: PaykitApi::Upstream,
            usdt_flag: true,
            multi_asset: true,
            usdt_listed: true,
            consent: true,
            receivable: &["BTC", "USDT"],
            usd_listing: true,
        }
    }
}

async fn seed_fx_samples(pool: &PgPool, now: DateTime<Utc>) {
    for back in 0..3_i64 {
        let accepted = now - Duration::seconds(60 * back);
        let bucket_ts = accepted.timestamp() - accepted.timestamp().rem_euclid(60);
        let bucket = DateTime::from_timestamp(bucket_ts, 0).expect("valid bucket");
        sqlx::query(
            "INSERT INTO fx_rate_samples \
             (currency, rate, fetched_at, accepted_at, sample_bucket, source) \
             VALUES ('USD', $1::numeric, $2, $2, $3, 'blocktank') \
             ON CONFLICT DO NOTHING",
        )
        .bind(RATE)
        .bind(accepted)
        .bind(bucket)
        .execute(pool)
        .await
        .expect("seed fx sample");
    }
}

async fn put_config(app: &TestApp, token: &str, body: Value) {
    let (status, response) = send(
        app.router.clone(),
        "PUT",
        "/v0/sellers/me/payment-config",
        Some(token),
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "config put failed: {response}");
}

async fn fixture(pool: PgPool, setup: Setup) -> Fixture {
    fixture_confirmed_by(pool, setup, PaymentConfirmation::Automatic).await
}

async fn fixture_confirmed_by(
    pool: PgPool,
    setup: Setup,
    payment_confirmation: PaymentConfirmation,
) -> Fixture {
    let mut config = config(setup.usdt_flag, setup.multi_asset, setup.usdt_listed);
    config.payment_confirmation = payment_confirmation;
    let (app, paykit, fx) = test_app_with_paykit_fx_config(pool.clone(), config, setup.api).await;
    if setup.multi_asset {
        paykit.use_multi_asset_contract();
    }
    paykit.set_usd_per_btc(77_197);
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let mut rails = json!({ "bitcoin_enabled": true });
    if setup.usdt_flag {
        rails["usdt_enabled"] = json!(setup.consent);
    }
    put_config(&app, &seller.token, rails).await;
    paykit.set_claimed(&seller.pubky);
    paykit.set_receivable(&seller.pubky, setup.receivable);
    if setup.usd_listing {
        let (status, body) =
            execute(&app, &seller.token, &register_command(&seller.pubky, 40)).await;
        assert_eq!(status, StatusCode::OK, "register failed: {body}");
    }
    if setup.api == PaykitApi::Upstream {
        let now = app.clock.now();
        fx.set_body(fx_body(RATE, now.timestamp_millis()));
        seed_fx_samples(&pool, now).await;
    }
    Fixture {
        app,
        paykit,
        fx,
        seller,
        buyer,
    }
}

async fn checkout_usd(f: &Fixture) -> PendingOrder {
    let revision: i64 =
        sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
            .bind(format!("listing:{}_boots_01", f.seller.pubky))
            .fetch_one(&f.app.pool)
            .await
            .expect("listing row");
    let mut checkout = checkout_command_with_id(&f.seller.pubky, &Uuid::new_v4().to_string());
    checkout["payload"]["lines"][0]["expected_revision"] = json!(revision);
    let (status, body) = execute(&f.app, &f.buyer.token, &checkout).await;
    assert_eq!(status, StatusCode::OK, "checkout failed: {body}");
    PendingOrder {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string(),
    }
}

async fn bind(f: &Fixture, order_id: &str, method: &str) -> (StatusCode, Value) {
    send(
        f.app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&f.buyer.token),
        &json!({ "method": method }),
    )
    .await
}

async fn drain(f: &Fixture) {
    let client = f
        .app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&f.app.pool, client, f.app.clock.now(), 30)
        .await
        .expect("outbox drains");
}

async fn read_order(f: &Fixture, token: &str, order_id: &str) -> Value {
    let (status, body) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v1/orders/{order_id}"),
        Some(token),
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "order read failed: {body}");
    body
}

fn uuid(id: &str) -> Uuid {
    Uuid::parse_str(id).expect("uuid")
}

fn prepare_body(paykit: &FakePaykit) -> Value {
    paykit
        .calls()
        .into_iter()
        .rev()
        .find(|call| call.path == "/marketplace/payment-requests/prepare")
        .expect("a prepare call")
        .body
}

#[derive(Debug, sqlx::FromRow)]
struct OrderFacts {
    state: String,
    payment_method: Option<String>,
    paykit_invoice_id: Option<Uuid>,
    paykit_asset: Option<String>,
    paykit_amount_minor: Option<i64>,
    paykit_total_sats: Option<i64>,
    paykit_request_state: Option<String>,
    paykit_expires_at: Option<DateTime<Utc>>,
    bitcoin_quoted_sats: Option<i64>,
    payment_asset: Option<String>,
    payment_finality: Option<String>,
    paykit_second_rail_at: Option<DateTime<Utc>>,
    revision: i64,
}

async fn facts(pool: &PgPool, order_id: &str) -> OrderFacts {
    sqlx::query_as(
        "SELECT state, payment_method, paykit_invoice_id, paykit_asset, paykit_amount_minor, \
         paykit_total_sats, paykit_request_state, paykit_expires_at, bitcoin_quoted_sats, \
         payment_asset, payment_finality, paykit_second_rail_at, revision \
         FROM orders WHERE id = $1",
    )
    .bind(uuid(order_id))
    .fetch_one(pool)
    .await
    .expect("order row")
}

async fn payment_row(pool: &PgPool, order_id: &str) -> (String, i64, String, i32, Option<String>) {
    sqlx::query_as(
        "SELECT state, amount_minor, currency, exponent, review_reason FROM payments \
         WHERE order_id = $1",
    )
    .bind(uuid(order_id))
    .fetch_one(pool)
    .await
    .expect("payment row")
}

async fn count(pool: &PgPool, sql: &str, order_id: &str) -> i64 {
    sqlx::query_scalar(sql)
        .bind(uuid(order_id))
        .fetch_one(pool)
        .await
        .expect("count")
}

/// A USDT leg; an unmatched one is really short, by one USDT.
fn usdt_leg(confirmations: u32, matched: bool, on_time: bool, finalized: bool) -> Value {
    let observed = if matched {
        TOTAL_USDT_UNITS
    } else {
        TOTAL_USDT_UNITS - 1_000_000
    };
    json!({
        "tx_hash": TX_HASH,
        "observed_amount": observed.to_string(),
        "confirmations": confirmations,
        "amount_matched": matched,
        "paid_on_time": on_time,
        "finalized": finalized,
    })
}

fn bitcoin_leg(confirmations: u32, matched: bool) -> Value {
    json!({
        "txid": BTC_TXID,
        "observed_sats": quoted_sats(),
        "confirmations": confirmations,
        "amount_matched": matched,
        "paid_on_time": true,
    })
}

struct StatusSpec {
    payment_state: &'static str,
    bitcoin: Option<Value>,
    usdt: Option<Value>,
    paid_asset: Option<&'static str>,
}

/// A Marketplace status body in the multi-asset contract's shape, for an
/// active invoice offering both assets.
fn status_body(invoice: Uuid, deadline: DateTime<Utc>, spec: StatusSpec) -> Value {
    json!({
        "invoice_id": invoice,
        "state": "active",
        "proposal_delivery_state": "delivered",
        "request_state": "accepted",
        "payment_state": spec.payment_state,
        "activated_at": (deadline - Duration::minutes(30)).to_rfc3339_opts(SecondsFormat::Micros, true),
        "payment_deadline": deadline.to_rfc3339_opts(SecondsFormat::Micros, true),
        "bitcoin": spec.bitcoin,
        "usdt_arbitrum": spec.usdt,
        "accepted_assets": ["BTC", "USDT"],
        "payment_amounts": {
            "BTC": quoted_sats().to_string(),
            "USDT": TOTAL_USDT_UNITS.to_string(),
        },
        "paid_asset": spec.paid_asset,
        "outcome": null,
        "resolved_at": null,
    })
}

fn usdt_status(invoice: Uuid, deadline: DateTime<Utc>, usdt: Value) -> Value {
    status_body(
        invoice,
        deadline,
        StatusSpec {
            payment_state: "confirmed",
            bitcoin: None,
            usdt: Some(usdt),
            paid_asset: Some("USDT"),
        },
    )
}

fn nothing_observed(invoice: Uuid, deadline: DateTime<Utc>) -> Value {
    status_body(
        invoice,
        deadline,
        StatusSpec {
            payment_state: "undetected",
            bitcoin: None,
            usdt: None,
            paid_asset: None,
        },
    )
}

struct Active {
    order: PendingOrder,
    invoice: Uuid,
    deadline: DateTime<Utc>,
}

/// A `paykit` order bound and activated at paykit-server, ready to poll.
async fn active_order(f: &Fixture) -> Active {
    let order = checkout_usd(f).await;
    let (status, body) = bind(f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "paykit bind failed: {body}");
    drain(f).await;
    let facts = facts(&f.app.pool, &order.order_id).await;
    assert_eq!(facts.paykit_request_state.as_deref(), Some("pending"));
    Active {
        invoice: facts.paykit_invoice_id.expect("invoice pinned"),
        deadline: facts.paykit_expires_at.expect("deadline pinned"),
        order,
    }
}

/// The poll instant for the n-th poll of a test: every call is past the
/// previous call's poll interval.
fn at(n: i64) -> DateTime<Utc> {
    Utc::now() + Duration::seconds(300 * n)
}

fn ship(order_id: &str, revision: i64, number: u64) -> Value {
    order_command(
        "fulfillment.ship",
        order_id,
        revision,
        json!({ "carrier": "Sandbox Post", "tracking_number": "TRACK-1" }),
        number,
    )
}

// ---------------------------------------------------------------------------
// The request the service sends and the offer it records
// ---------------------------------------------------------------------------

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_paykit_bind_sends_the_denomination_and_records_every_offered_asset(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");

    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["amount"], json!(TOTAL_CENTS.to_string()));
    assert_eq!(prepare["asset"], json!("USD"));
    assert_eq!(
        prepare["description"],
        json!(format!("Pubky Shop order {}", &order.order_id[..8])),
        "the multi-asset request is labelled like the legacy one"
    );
    assert!(
        prepare.get("accepted_assets").is_none(),
        "a seller that takes both assets is never narrowed: {prepare}"
    );
    assert!(prepare.get("amount_sats").is_none(), "{prepare}");

    let view = &body["order"];
    assert_eq!(view["payment_method"], json!("paykit"));
    assert_eq!(view["accepted_assets"], json!(["BTC", "USDT"]));
    assert_eq!(
        view["payment_amounts"],
        json!({ "BTC": quoted_sats(), "USDT": TOTAL_USDT_UNITS })
    );
    assert!(
        view.get("payment_asset").is_none() && view.get("payment_finality").is_none(),
        "nothing is paid yet: {view}"
    );
    assert_eq!(view["paykit_total_sats"], json!(quoted_sats()));

    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.paykit_asset.as_deref(), Some("USD"));
    assert_eq!(stored.paykit_amount_minor, Some(TOTAL_CENTS as i64));
    assert_eq!(stored.bitcoin_quoted_sats, Some(quoted_sats() as i64));
    let payment = payment_row(&pool, &order.order_id).await;
    assert_eq!(
        (payment.1, payment.2.as_str(), payment.3),
        (quoted_sats() as i64, "SAT", 0)
    );

    drain(&f).await;
    let activate = f
        .paykit
        .calls()
        .into_iter()
        .find(|call| call.path == "/marketplace/payment-requests/activate")
        .expect("activation sent");
    assert_eq!(activate.body["amount"], json!(TOTAL_CENTS.to_string()));
    assert_eq!(activate.body["asset"], json!("USD"));
    assert!(
        activate.body.get("total_sats").is_none(),
        "{}",
        activate.body
    );
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.paykit_request_state.as_deref(), Some("pending"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_seller_consent_and_the_flag_narrow_the_request_to_bitcoin(pool: PgPool) {
    for (usdt_flag, consent) in [(true, false), (false, false)] {
        let f = fixture(
            pool.clone(),
            Setup {
                usdt_flag,
                consent,
                ..Setup::both()
            },
        )
        .await;
        let order = checkout_usd(&f).await;
        let (status, body) = bind(&f, &order.order_id, "paykit").await;
        assert_eq!(status, StatusCode::OK, "bind failed: {body}");
        assert_eq!(
            prepare_body(&f.paykit)["accepted_assets"],
            json!(["BTC"]),
            "flag {usdt_flag}, consent {consent}"
        );
        assert_eq!(body["order"]["accepted_assets"], json!(["BTC"]));
        assert_eq!(
            body["order"]["payment_amounts"],
            json!({ "BTC": quoted_sats() })
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seller_without_a_usdt_address_offers_bitcoin_only(pool: PgPool) {
    let f = fixture(
        pool.clone(),
        Setup {
            receivable: &["BTC"],
            ..Setup::both()
        },
    )
    .await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    assert!(prepare_body(&f.paykit).get("accepted_assets").is_none());
    assert_eq!(body["order"]["accepted_assets"], json!(["BTC"]));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unreadable_fx_feed_refuses_dual_rail_and_bitcoin_only_binds_without_demoting_to_usdt(
    pool: PgPool,
) {
    // Dual-rail seller (BTC + USDT): FX unavailability refuses cleanly instead
    // of silently stripping Bitcoin to push buyers onto USDT.
    let f = fixture(pool.clone(), Setup::both()).await;
    f.fx.set_status(500);
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_reference_unavailable"));
    assert!(
        f.paykit
            .calls()
            .iter()
            .all(|call| !call.path.starts_with("/marketplace/payment-requests")),
        "no USDT-only Paykit request left the process"
    );
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);

    // Bitcoin-only seller: same refusal.
    let g = fixture(
        pool.clone(),
        Setup {
            consent: false,
            ..Setup::both()
        },
    )
    .await;
    g.fx.set_status(500);
    let order = checkout_usd(&g).await;
    let (status, body) = bind(&g, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_reference_unavailable"));
    assert!(
        g.paykit
            .calls()
            .iter()
            .all(|call| !call.path.starts_with("/marketplace/payment-requests")),
        "no request left the process"
    );
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);

    // USDT-only seller on a USD order: needs no FX rate at parity, still binds.
    let h = fixture(pool.clone(), Setup::both()).await;
    put_config(
        &h.app,
        &h.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    h.fx.set_status(500);
    let order = checkout_usd(&h).await;
    let (status, body) = bind(&h, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    assert_eq!(prepare_body(&h.paykit)["accepted_assets"], json!(["USDT"]));
    let view = &body["order"];
    assert_eq!(view["accepted_assets"], json!(["USDT"]));
    assert_eq!(view["payment_amounts"], json!({ "USDT": TOTAL_USDT_UNITS }));
    assert!(view["paykit_total_sats"].is_null(), "{view}");
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(
        stored.bitcoin_quoted_sats, None,
        "no Bitcoin quote is pinned"
    );
    let payment = payment_row(&pool, &order.order_id).await;
    assert_eq!(
        (payment.1, payment.2.as_str(), payment.3),
        (TOTAL_USDT_UNITS as i64, "USDT", 6),
        "a USDT-only request types its payment in USDT0"
    );
    drain(&h).await;
    assert_eq!(
        facts(&pool, &order.order_id)
            .await
            .paykit_request_state
            .as_deref(),
        Some("pending"),
        "a USDT-only request activates by its denomination"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn dual_rail_fiat_orders_below_1000_sats_and_above_one_btc_keep_bitcoin_and_usdt(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for (unit_cents, expected_sats) in [
        // $0.10 at $77,197/BTC = 130 sats (below the removed 1,000-sat floor).
        (
            10_i64,
            (10_u128 * 100_000_000).div_ceil(100 * 77_197) as u64,
        ),
        // $200,000.00 at $77,197/BTC = 259,077,426 sats (> 2.59 BTC, above the removed 1.0 BTC cap).
        (
            20_000_000_i64,
            (20_000_000_u128 * 100_000_000).div_ceil(100 * 77_197) as u64,
        ),
    ] {
        let seller = new_actor(&f.app).await;
        put_config(
            &f.app,
            &seller.token,
            json!({ "bitcoin_enabled": true, "usdt_enabled": true }),
        )
        .await;
        f.paykit.set_claimed(&seller.pubky);
        f.paykit.set_receivable(&seller.pubky, &["BTC", "USDT"]);
        let mut register = register_command(&seller.pubky, 5);
        register["command_id"] = json!(Uuid::new_v4().to_string());
        register["payload"]["unit_price"] =
            json!({ "amount_minor": unit_cents, "currency": "USD", "exponent": 2 });
        register["payload"]["shipping_minor"] = json!(0);
        let (status, body) = execute(&f.app, &seller.token, &register).await;
        assert_eq!(status, StatusCode::OK, "register: {body}");

        let mut checkout = checkout_command_with_id(&seller.pubky, &Uuid::new_v4().to_string());
        checkout["payload"]["lines"][0]["expected_revision"] = json!(1);
        let (status, body) = execute(&f.app, &f.buyer.token, &checkout).await;
        assert_eq!(status, StatusCode::OK, "checkout: {body}");
        let order_id = body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string();

        let (status, body) = bind(&f, &order_id, "paykit").await;
        assert_eq!(status, StatusCode::OK, "unit_cents={unit_cents}: {body}");
        assert_eq!(
            body["order"]["accepted_assets"],
            json!(["BTC", "USDT"]),
            "Bitcoin must stay offered alongside USDT"
        );
        assert_eq!(
            body["order"]["payment_amounts"]["BTC"],
            json!(expected_sats)
        );
        assert_eq!(
            body["order"]["payment_amounts"]["USDT"],
            json!(unit_cents as u64 * 10_000)
        );
        assert_eq!(
            facts(&pool, &order_id).await.bitcoin_quoted_sats,
            Some(expected_sats as i64)
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_only_sat_order_overflowing_i64_usdt_units_rolls_back_and_voids(pool: PgPool) {
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    let now = f.app.clock.now();
    // Rate 200 USD/BTC: 4,611,686,018,427,387,904 sats * 200 / 100 = i64::MAX + 1 USDT0 units.
    sqlx::query("DELETE FROM fx_rate_samples")
        .execute(&pool)
        .await
        .expect("clear samples");
    for back in 0..3_i64 {
        let accepted = now - Duration::seconds(60 * back);
        let bucket_ts = accepted.timestamp() - accepted.timestamp().rem_euclid(60);
        let bucket = DateTime::from_timestamp(bucket_ts, 0).expect("bucket");
        sqlx::query(
            "INSERT INTO fx_rate_samples \
             (currency, rate, fetched_at, accepted_at, sample_bucket, source) \
             VALUES ('USD', 200, $1, $1, $2, 'blocktank')",
        )
        .bind(accepted)
        .bind(bucket)
        .execute(&pool)
        .await
        .expect("seed 200 USD/BTC");
    }
    f.fx.set_body(fx_body("200", now.timestamp_millis()));
    f.paykit.set_usd_per_btc(200);

    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let overflowing_sats: i64 = (i64::MAX / 2) + 1;
    sqlx::query(
        "UPDATE orders SET subtotal_minor = $2, shipping_minor = 0, total_minor = $2 WHERE id = $1",
    )
    .bind(uuid(&order.order_id))
    .bind(overflowing_sats)
    .execute(&pool)
    .await
    .expect("set large sat total");

    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_reference_unavailable"));
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        f.paykit
            .calls()
            .iter()
            .any(|call| call.path == "/marketplace/payment-requests/void"),
        "prepared upstream invoice exceeding i64 USDT0 units must be courtesy-voided"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seller_who_takes_only_usdt_is_offered_a_usdt_only_request(pool: PgPool) {
    let f = fixture(
        pool.clone(),
        Setup {
            receivable: &["BTC", "USDT"],
            ..Setup::both()
        },
    )
    .await;
    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    let order = checkout_usd(&f).await;
    let unbound = read_order(&f, &f.buyer.token, &order.order_id).await;
    assert_eq!(
        unbound["next_actor"],
        json!("buyer"),
        "the seller has a rail"
    );
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    assert_eq!(
        prepare_body(&f.paykit)["accepted_assets"],
        json!(["USDT"]),
        "the Bitcoin switch is off, so Bitcoin is never requested"
    );
    assert_eq!(f.fx.fetch_count(), 0, "no Bitcoin leg, no FX quote");
    let view = &body["order"];
    assert_eq!(view["accepted_assets"], json!(["USDT"]));
    assert_eq!(view["payment_amounts"], json!({ "USDT": TOTAL_USDT_UNITS }));

    // A legacy Bitcoin bind of the same seller is refused: the switch is off.
    let other = checkout_usd(&f).await;
    let (status, body) = bind(&f, &other.order_id, "bitcoin").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("method_unavailable"));

    // With the consent off as well, Paykit is not available at all.
    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": false }),
    )
    .await;
    let third = checkout_usd(&f).await;
    let (status, body) = bind(&f, &third.order_id, "paykit").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("method_unavailable"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_amount_far_from_the_service_quote_is_refused_and_voided(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    f.paykit.set_usd_per_btc(40_000);
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_deviation_exceeded"));
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.payment_method, None);
    assert_eq!(stored.paykit_invoice_id, None);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        f.paykit
            .calls()
            .iter()
            .any(|call| call.path == "/marketplace/payment-requests/void"),
        "the prepared invoice is voided"
    );
}

fn usdt_units_for(sats: u64) -> u64 {
    (u128::from(sats) * 77_197).div_ceil(100) as u64
}

async fn sat_fixture(pool: PgPool, setup: Setup) -> Fixture {
    fixture(
        pool,
        Setup {
            usd_listing: false,
            ..setup
        },
    )
    .await
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_priced_order_offers_every_rail_the_seller_enabled(pool: PgPool) {
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["asset"], json!("BTC"));
    assert!(prepare.get("accepted_assets").is_none(), "{prepare}");
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.paykit_asset.as_deref(), Some("BTC"));
    assert_eq!(
        stored.paykit_amount_minor, stored.paykit_total_sats,
        "no conversion: the request amount is the Bitcoin amount"
    );
    let sats = stored.paykit_total_sats.expect("sats") as u64;
    assert_eq!(prepare["amount"], json!(sats.to_string()));
    assert_eq!(body["order"]["accepted_assets"], json!(["BTC", "USDT"]));
    assert_eq!(
        body["order"]["payment_amounts"],
        json!({ "BTC": sats, "USDT": usdt_units_for(sats) }),
        "the USDT amount is paykit-server's fixed rate, checked against the service's"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_priced_order_narrows_when_usdt_cannot_be_checked(pool: PgPool) {
    // No readable rate: USDT cannot be checked, so Bitcoin alone is offered.
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    f.fx.set_status(500);
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    assert_eq!(prepare_body(&f.paykit)["accepted_assets"], json!(["BTC"]));
    assert_eq!(body["order"]["accepted_assets"], json!(["BTC"]));

    // A seller who takes only USDT has nothing left without a rate.
    let g = sat_fixture(pool.clone(), Setup::both()).await;
    put_config(
        &g.app,
        &g.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    g.fx.set_status(500);
    let order = create_sat_order(&g.app, &g.seller, &g.buyer).await;
    let (status, body) = bind(&g, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_reference_unavailable"));
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_priced_usdt_only_seller_is_offered_usdt_at_the_checked_rate(pool: PgPool) {
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    assert_eq!(prepare_body(&f.paykit)["accepted_assets"], json!(["USDT"]));
    let view = &body["order"];
    assert_eq!(view["accepted_assets"], json!(["USDT"]));
    assert!(view["paykit_total_sats"].is_null(), "{view}");
    let units = view["payment_amounts"]["USDT"]
        .as_u64()
        .expect("USDT amount");
    let payment = payment_row(&pool, &order.order_id).await;
    assert_eq!(
        (payment.1, payment.2.as_str(), payment.3),
        (units as i64, "USDT", 6)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_amount_far_from_the_service_rate_is_refused_on_a_bitcoin_priced_order(
    pool: PgPool,
) {
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    f.paykit.set_usd_per_btc(40_000);
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_deviation_exceeded"));
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        f.paykit
            .calls()
            .iter()
            .any(|call| call.path == "/marketplace/payment-requests/void"),
        "the prepared invoice is voided"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_refund_of_a_bitcoin_priced_order_is_recorded_in_usdt_units(pool: PgPool) {
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let order_id = order.order_id.clone();
    let (status, body) = bind(&f, &order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    drain(&f).await;
    let stored = facts(&pool, &order_id).await;
    let invoice = stored.paykit_invoice_id.expect("invoice");
    let deadline = stored.paykit_expires_at.expect("deadline");
    let sats = stored.paykit_total_sats.expect("sats") as u64;
    let paid_units = usdt_units_for(sats);
    // The transfer is included but one unit short: review, never paid.
    let mut status_body = json!({
        "invoice_id": invoice,
        "state": "active",
        "proposal_delivery_state": "delivered",
        "request_state": "accepted",
        "payment_state": "confirmed",
        "activated_at": (deadline - Duration::minutes(30)).to_rfc3339_opts(SecondsFormat::Micros, true),
        "payment_deadline": deadline.to_rfc3339_opts(SecondsFormat::Micros, true),
        "accepted_assets": ["BTC", "USDT"],
        "payment_amounts": { "BTC": sats.to_string(), "USDT": paid_units.to_string() },
        "bitcoin": null,
        "paid_asset": null,
        "outcome": null,
        "resolved_at": null,
    });
    status_body["usdt_arbitrum"] = json!({
        "tx_hash": TX_HASH,
        "observed_amount": (paid_units - 1).to_string(),
        "confirmations": 2,
        "amount_matched": false,
        "paid_on_time": false,
        "finalized": false,
    });
    f.paykit.set_marketplace_status(invoice, status_body);
    poll_now(&f.app, at(1)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert_ne!(stored.state, "paid");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["payment_amount_minor"], json!(paid_units - 1));
    assert_eq!(view["payment_quote_basis"], json!("fixed_rate"));

    let address = "0xd8da6bf26964af9d7eed9e03e53415d37aa96045";
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            stored.revision,
            json!({ "address": address }),
            31,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "address confirmed: {body}");
    let reference = format!("0x{}", "cd34".repeat(16));
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": reference }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "refund recorded: {body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["amount_minor"],
        json!(paid_units - 1),
        "a satoshi-priced order refunds in the paid asset's units"
    );
    assert_eq!(
        view["external_refund"]["destination_address"],
        json!(address)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_multi_asset_request_is_chosen_by_its_own_setting_not_by_usdt(pool: PgPool) {
    // The contract is deployed, USDT is not listed and the flag is off: the
    // request is the new body and asks for Bitcoin only.
    let f = fixture(
        pool.clone(),
        Setup {
            usdt_flag: false,
            usdt_listed: false,
            consent: false,
            ..Setup::both()
        },
    )
    .await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["amount"], json!(TOTAL_CENTS.to_string()));
    assert_eq!(prepare["asset"], json!("USD"));
    assert_eq!(prepare["accepted_assets"], json!(["BTC"]));
    assert!(prepare.get("amount_sats").is_none(), "{prepare}");
    assert_eq!(body["order"]["accepted_assets"], json!(["BTC"]));
    let (_, public) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v0/sellers/{}/payment-config", f.seller.pubky),
        None,
        &Value::Null,
    )
    .await;
    assert!(
        public.get("usdt_available").is_none() && public.get("paykit_available").is_none(),
        "the flag is off, so the USDT keys are absent: {public}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_is_never_offered_on_the_legacy_contract_even_when_listed(pool: PgPool) {
    // A deployment that lists USDT but whose paykit-server still speaks the
    // legacy contract: the request is the legacy one and USDT is not offered.
    let f = fixture(
        pool.clone(),
        Setup {
            multi_asset: false,
            ..Setup::both()
        },
    )
    .await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["amount_sats"], json!(quoted_sats()));
    assert!(prepare.get("accepted_assets").is_none(), "{prepare}");
    assert_eq!(body["order"]["accepted_assets"], json!(["BTC"]));
    let (_, public) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v0/sellers/{}/payment-config", f.seller.pubky),
        None,
        &Value::Null,
    )
    .await;
    assert_eq!(public["usdt_available"], json!(false), "{public}");
    assert_eq!(public["accepted_assets"], json!(["BTC"]), "{public}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_legacy_bitcoin_bind_keeps_its_service_quote_on_the_new_contract(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "bitcoin").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["asset"], json!("BTC"));
    assert_eq!(prepare["amount"], json!(quoted_sats().to_string()));
    assert_eq!(prepare["accepted_assets"], json!(["BTC"]));
    let view = &body["order"];
    assert_eq!(view["payment_method"], json!("bitcoin"));
    assert!(
        view.get("accepted_assets").is_none() && view.get("payment_amounts").is_none(),
        "a legacy order keeps its projection: {view}"
    );
    assert_eq!(view["paykit_total_sats"], json!(quoted_sats()));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn on_an_rc16_upstream_the_paykit_bind_is_the_legacy_sats_request(pool: PgPool) {
    let f = fixture(
        pool.clone(),
        Setup {
            multi_asset: false,
            usdt_listed: false,
            usdt_flag: false,
            consent: false,
            ..Setup::both()
        },
    )
    .await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["amount_sats"], json!(quoted_sats()));
    for key in ["amount", "asset", "accepted_assets"] {
        assert!(prepare.get(key).is_none(), "{key} in {prepare}");
    }
    let view = &body["order"];
    assert_eq!(view["payment_method"], json!("paykit"));
    assert_eq!(view["accepted_assets"], json!(["BTC"]));
    assert_eq!(view["payment_amounts"], json!({ "BTC": quoted_sats() }));
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.paykit_amount_minor, None, "legacy activation");
    drain(&f).await;
    let activate = f
        .paykit
        .calls()
        .into_iter()
        .find(|call| call.path == "/marketplace/payment-requests/activate")
        .expect("activation sent");
    assert_eq!(activate.body["total_sats"], json!(quoted_sats()));
    assert!(activate.body.get("amount").is_none(), "{}", activate.body);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn on_the_fork_the_paykit_bind_is_bitcoin_through_the_fork(pool: PgPool) {
    let f = fixture(
        pool.clone(),
        Setup {
            api: PaykitApi::Fork,
            multi_asset: false,
            usdt_listed: false,
            usdt_flag: false,
            consent: false,
            usd_listing: false,
            ..Setup::both()
        },
    )
    .await;
    enable_bitcoin(&f.app, &f.paykit, &f.seller).await;
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let requests = f.paykit.requests();
    assert_eq!(requests.len(), 1, "one fork prepare");
    let view = &body["order"];
    assert_eq!(view["payment_method"], json!("paykit"));
    assert_eq!(view["accepted_assets"], json!(["BTC"]));
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.paykit_amount_minor, None);
    assert!(
        f.paykit
            .calls()
            .iter()
            .all(|call| !call.path.starts_with("/marketplace/")),
        "the fork has no Marketplace routes"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_legacy_usdt_bind_stays_refused_and_rebinding_another_method_is_refused(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "usdt").await;
    assert_ne!(status, StatusCode::OK, "{body}");
    assert_eq!(body["error"]["reason"], json!("usdt_unavailable"), "{body}");
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);

    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "same method is idempotent: {body}");
    let (status, body) = bind(&f, &order.order_id, "bitcoin").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["reason"],
        json!("payment_method_already_bound")
    );
    assert_eq!(
        f.paykit
            .calls()
            .iter()
            .filter(|call| call.path == "/marketplace/payment-requests/prepare")
            .count(),
        1,
        "the idempotent rebind prepared nothing"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_public_config_names_the_one_paykit_method_and_its_assets(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let (status, body) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v0/sellers/{}/payment-config", f.seller.pubky),
        None,
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["paykit_available"], json!(true), "{body}");
    assert_eq!(body["accepted_assets"], json!(["BTC", "USDT"]), "{body}");
    assert_eq!(body["bitcoin_available"], json!(true));
    assert_eq!(body["usdt_available"], json!(true));

    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": true, "usdt_enabled": false }),
    )
    .await;
    let (_, body) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v0/sellers/{}/payment-config", f.seller.pubky),
        None,
        &Value::Null,
    )
    .await;
    assert_eq!(body["paykit_available"], json!(true), "{body}");
    assert_eq!(body["accepted_assets"], json!(["BTC"]), "{body}");
    assert_eq!(body["usdt_available"], json!(false));

    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    let (_, body) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v0/sellers/{}/payment-config", f.seller.pubky),
        None,
        &Value::Null,
    )
    .await;
    assert_eq!(
        body["paykit_available"],
        json!(true),
        "a seller who takes only USDT is offered Paykit: {body}"
    );
    assert_eq!(body["accepted_assets"], json!(["USDT"]), "{body}");
    assert_eq!(body["bitcoin_available"], json!(false));
}

// ---------------------------------------------------------------------------
// Settlement by the rail that paid
// ---------------------------------------------------------------------------

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_pays_at_inclusion_and_fulfilment_waits_for_finality(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();

    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);

    let (payment_state, amount, currency, exponent, _) = payment_row(&pool, &order_id).await;
    assert_eq!(payment_state, "confirmed");
    assert_eq!(
        (amount, currency.as_str(), exponent),
        (TOTAL_USDT_UNITS as i64, "USDT", 6),
        "the payment is retyped to the rail that paid"
    );
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("paid"));
    assert_eq!(view["payment_method"], json!("paykit"));
    assert_eq!(view["payment_asset"], json!("USDT"));
    assert_eq!(view["payment_network"], json!("arbitrum-one"));
    assert_eq!(view["payment_amount_minor"], json!(TOTAL_USDT_UNITS));
    assert_eq!(view["payment_exponent"], json!(6));
    assert_eq!(view["payment_quote_basis"], json!("parity"));
    assert_eq!(view["payment_finality"], json!("pending"));
    assert_eq!(view["accepted_assets"], json!(["BTC", "USDT"]));
    let receipt: (String, i64, i32) =
        sqlx::query_as("SELECT currency, total_minor, exponent FROM receipts WHERE order_id = $1")
            .bind(uuid(&order_id))
            .fetch_one(&pool)
            .await
            .expect("receipt");
    assert_eq!(
        (receipt.0.as_str(), receipt.1, receipt.2),
        ("USDT", TOTAL_USDT_UNITS as i64, 6)
    );

    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(&f.app, &f.seller.token, &ship(&order_id, revision, 1)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["reason"],
        json!("payment_not_final"),
        "{body}"
    );
    assert_eq!(facts(&pool, &order_id).await.state, "paid");

    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    assert_eq!(poll_now(&f.app, at(2)).await, 1, "finality moves the order");
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("final"));
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 2),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ship after finality: {body}");
    assert_eq!(body["result"]["order"]["payment_finality"], json!("final"));
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE aggregate_id = 'order:' || $1::text \
             AND kind = 'payment.finality_changed'",
            &order_id
        )
        .await,
        2,
        "pending, then final"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_reorged_usdt_transfer_reverts_until_it_returns_and_final_is_terminal(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );

    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, at(2)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("reverted"));
    assert_eq!(stored.state, "paid", "finality never un-pays the order");
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 3),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("payment_not_final"));

    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending"),
        "a transfer that reappears is pending again"
    );

    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(300, true, true, true),
        ),
    );
    poll_now(&f.app, at(4)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final")
    );
    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, at(5)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final"),
        "a finalized transfer is never reverted by a later poll"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unavailable_status_never_reverts_a_usdt_payment(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    f.paykit.fail_marketplace_status_with(503, "unavailable");
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );
    f.paykit.clear_marketplace_status_failure();
    // `paid_asset` names Bitcoin, which has no observation: the echo
    // disagrees with itself and the whole status fails closed.
    let mut malformed = usdt_status(
        active.invoice,
        active.deadline,
        usdt_leg(1, true, true, false),
    );
    malformed["paid_asset"] = json!("BTC");
    f.paykit.set_marketplace_status(active.invoice, malformed);
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending"),
        "a status that fails closed is never read as a reorg"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_through_the_paykit_method_settles_as_before_and_records_its_rail(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("paid"));
    assert_eq!(view["payment_asset"], json!("BTC"));
    assert_eq!(view["payment_network"], json!("bitcoin"));
    assert_eq!(view["payment_amount_minor"], json!(quoted_sats()));
    assert_eq!(view["payment_exponent"], json!(8));
    assert_eq!(view["payment_quote_basis"], json!("fixed_rate"));
    assert!(view.get("payment_finality").is_none(), "{view}");
    let payment = payment_row(&pool, &order_id).await;
    assert_eq!(
        (payment.1, payment.2.as_str(), payment.3),
        (quoted_sats() as i64, "SAT", 0)
    );
    let stored = facts(&pool, &order_id).await;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 4),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "Bitcoin ships at once: {body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_transfer_for_the_wrong_amount_or_too_late_goes_to_review_never_paid(pool: PgPool) {
    for (matched, on_time) in [(false, true), (true, false)] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(usdt_leg(1, matched, on_time, false)),
                    paid_asset: None,
                },
            ),
        );
        poll_now(&f.app, at(1)).await;
        let stored = facts(&pool, &order_id).await;
        assert_ne!(stored.state, "paid", "matched {matched}, on time {on_time}");
        assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
        let payment = payment_row(&pool, &order_id).await;
        assert_ne!(
            payment.0, "confirmed",
            "matched {matched}, on time {on_time}"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_matched_usdt_transfer_for_another_amount_than_offered_goes_to_review(pool: PgPool) {
    // paykit-server says matched, but the amount it reports is not the one
    // it offered for this request: the service never settles on that.
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut leg = usdt_leg(1, true, true, false);
    leg["observed_amount"] = json!((TOTAL_USDT_UNITS + 10_000).to_string());
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, leg),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_ne!(stored.state, "paid");
    let (state, _, _, _, reason) = payment_row(&pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("amount_mismatch"))
    );
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_on_both_rails_goes_to_manual_review_and_is_never_refunded(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(1, true, true, false)),
                paid_asset: Some("BTC"),
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let payment = payment_row(&pool, &order_id).await;
    assert_eq!(payment.0, "manual_review");
    assert_eq!(payment.4.as_deref(), Some("amount_mismatch"));
    let stored = facts(&pool, &order_id).await;
    assert_eq!(
        stored.state, "pending_payment",
        "nothing settles on its own"
    );
    assert_eq!(
        stored.payment_asset.as_deref(),
        Some("BTC"),
        "the rail Paykit names as paid first is the order's paid rail"
    );
    assert!(stored.paykit_second_rail_at.is_some());
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM receipts WHERE order_id = $1",
            &order_id
        )
        .await,
        0
    );
    let (external, observation): (Option<Value>, Option<Value>) =
        sqlx::query_as("SELECT external_refund, paykit_observation FROM orders WHERE id = $1")
            .bind(uuid(&order_id))
            .fetch_one(&pool)
            .await
            .expect("order row");
    assert!(external.is_none(), "never an automatic refund");
    let observation = observation.expect("both rails frozen");
    assert_eq!(observation["other_rail_asset"], json!("USDT"));
    assert_eq!(observation["other_rail_reference"], json!(TX_HASH));
    let seller_view = {
        let (status, body) = send(
            f.app.router.clone(),
            "GET",
            &format!("/v1/orders/{order_id}"),
            Some(&f.seller.token),
            &Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    };
    assert_eq!(
        seller_view["paykit_observation"]["other_rail_asset"],
        json!("USDT"),
        "the seller sees both rails"
    );
    let notices = delivered_notifications(&f.app, &f.seller.token, "bitcoin_manual_review").await;
    assert_eq!(notices.len(), 1, "the seller is told once: {notices:?}");
    assert_eq!(notices[0]["review_reason"], json!("amount_mismatch"));

    // A later poll leaves the review alone.
    assert_eq!(poll_now(&f.app, at(2)).await, 0);
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");

    // The seller resolves it through the existing path.
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid", "reason": "returned the extra payment from my wallet" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resolve failed: {body}");
    assert_eq!(facts(&pool, &order_id).await.state, "paid");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_both_rails_order_resolved_paid_on_usdt_still_waits_for_finality(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let both = |finalized: bool, confirmations: u32| {
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(confirmations, true, true, finalized)),
                paid_asset: Some("USDT"),
            },
        )
    };
    f.paykit
        .set_marketplace_status(active.invoice, both(false, 1));
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");

    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid", "reason": "returned the Bitcoin payment" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resolve failed: {body}");
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "paid");
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 21),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("payment_not_final"));

    // The paid order keeps polling for finality although a second rail was
    // already recorded.
    f.paykit
        .set_marketplace_status(active.invoice, both(true, 400));
    assert_eq!(poll_now(&f.app, at(2)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("final"));
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 22),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ship once final: {body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_on_the_other_rail_after_settlement_is_held_for_an_operator_once(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(facts(&pool, &order_id).await.state, "paid");

    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: Some(usdt_leg(5, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(2)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "paid", "the order is never un-paid");
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert!(stored.paykit_second_rail_at.is_some());
    assert_eq!(payment_row(&pool, &order_id).await.0, "confirmed");
    let held: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT state, review_reason FROM paykit_superseded_attempts WHERE order_id = $1",
    )
    .bind(uuid(&order_id))
    .fetch_all(&pool)
    .await
    .expect("held attempts");
    assert_eq!(
        held,
        vec![(
            "needs_review".to_string(),
            Some("payment_settled".to_string())
        )]
    );
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM paykit_superseded_attempts WHERE order_id = $1",
            &order_id
        )
        .await,
        1,
        "flagged once"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_after_a_bitcoin_settlement_is_held_for_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_asset.as_deref(),
        Some("BTC")
    );
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(4, true)),
                usdt: Some(usdt_leg(1, true, true, false)),
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_now(&f.app, at(2)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "paid");
    assert_eq!(stored.payment_asset.as_deref(), Some("BTC"));
    assert!(stored.paykit_second_rail_at.is_some());
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM paykit_superseded_attempts \
             WHERE order_id = $1 AND state = 'needs_review'",
            &order_id
        )
        .await,
        1
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_refund_follows_the_paid_rail_and_a_bitcoin_refund_does_not(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    let revision = facts(&pool, &order_id).await.revision;
    let address = "0xd8da6bf26964af9d7eed9e03e53415d37aa96045";
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            revision,
            json!({ "address": address }),
            5,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "USDT order takes an address: {body}"
    );
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["refund_destination"]["address"], json!(address));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_order_has_no_refund_address_to_confirm(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_now(&f.app, at(1)).await;
    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            6,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_on_a_released_attempt_is_held_for_review_not_routed(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let order_id = order.order_id.clone();
    let (status, body) = bind(&f, &order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let first = facts(&pool, &order_id).await;
    let invoice = first.paykit_invoice_id.expect("invoice");
    // Paykit finalized the invoice before the activation arrived: the
    // marketplace releases the attempt.
    f.paykit.fail_commands_with(409, "invoice_finalized");
    drain(&f).await;
    f.paykit.clear_command_failure();
    assert_eq!(facts(&pool, &order_id).await.payment_method, None);
    let deadline = Utc::now() + Duration::minutes(30);
    f.paykit.set_marketplace_status(
        invoice,
        usdt_status(invoice, deadline, usdt_leg(1, true, true, false)),
    );
    let client = f
        .app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
        .expect("client");
    marketplace_service::paykit_attempts::verify_due_released_attempts(&f.app.state, client, at(1))
        .await
        .expect("released attempts poll");
    let held: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT state, review_reason FROM paykit_superseded_attempts WHERE order_id = $1",
    )
    .bind(uuid(&order_id))
    .fetch_all(&pool)
    .await
    .expect("held attempts");
    assert_eq!(
        held,
        vec![("needs_review".to_string(), Some("other_rail".to_string()))]
    );
    assert_eq!(
        payment_row(&pool, &order_id).await.0,
        "awaiting_entitlement"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_pickup_order_paid_in_usdt_waits_for_finality_before_handover(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    // The same guard covers the pickup commands; the order is flipped to a
    // pickup order directly so the fixture needs no pickup listing.
    sqlx::query("UPDATE orders SET fulfillment = 'pickup' WHERE id = $1")
        .bind(uuid(&order_id))
        .execute(&pool)
        .await
        .expect("pickup order");
    for (kind, actor, number) in [
        ("fulfillment.mark_ready", &f.seller, 11_u64),
        ("fulfillment.confirm_pickup", &f.seller, 12),
        ("fulfillment.confirm_pickup", &f.buyer, 13),
    ] {
        let revision = facts(&pool, &order_id).await.revision;
        let (status, body) = execute(
            &f.app,
            &actor.token,
            &order_command(kind, &order_id, revision, json!({}), number),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{kind}: {body}");
        assert_eq!(
            body["error"]["reason"],
            json!("payment_not_final"),
            "{kind}"
        );
    }
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(90, true, true, true),
        ),
    );
    poll_now(&f.app, at(2)).await;
    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &order_command("fulfillment.mark_ready", &order_id, revision, json!({}), 14),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ready once final: {body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_payment_in_review_is_refunded_to_the_buyers_arbitrum_address(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg(1, false, true, false)),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(1)).await;
    let (state, _, _, _, reason) = payment_row(&pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("amount_mismatch"))
    );

    let reference = format!("0x{}", "ab12".repeat(16));
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": reference }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "no address confirmed yet: {body}"
    );
    assert_eq!(
        body["error"]["reason"],
        json!("refund_destination_required")
    );

    let address = "0xd8da6bf26964af9d7eed9e03e53415d37aa96045";
    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            revision,
            json!({ "address": address }),
            15,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "address confirmed: {body}");
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": reference }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "refund recorded: {body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["destination_address"],
        json!(address)
    );
    assert_eq!(view["external_refund"]["transaction_id"], json!(reference));
    assert_eq!(
        view["external_refund"]["amount_minor"],
        json!(UNDERPAID_CENTS),
        "the refund is what the buyer sent"
    );
}

/// An upstream `paykit` order whose USDT transfer did not match the amount:
/// the payment waits in review on the USDT rail (`payment_asset = 'USDT'`).
async fn upstream_usdt_review(f: &Fixture) -> (String, DateTime<Utc>) {
    let active = active_order(f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg(1, false, true, false)),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(1)).await;
    let (method, asset, entered_at): (Option<String>, Option<String>, Option<DateTime<Utc>>) =
        sqlx::query_as(
            "SELECT o.payment_method, o.payment_asset, p.manual_review_entered_at \
             FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
        )
        .bind(uuid(&order_id))
        .fetch_one(&f.app.pool)
        .await
        .expect("review facts");
    assert_eq!(
        (method.as_deref(), asset.as_deref()),
        (Some("paykit"), Some("USDT"))
    );
    (order_id, entered_at.expect("in review"))
}

async fn confirm_refund_address(f: &Fixture, order_id: &str, number: u64) -> (StatusCode, Value) {
    let revision = facts(&f.app.pool, order_id).await.revision;
    execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            order_id,
            revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            number,
        ),
    )
    .await
}

async fn record_usdt_refund(
    f: &Fixture,
    order_id: &str,
    transaction_id: &str,
    number: u64,
) -> (StatusCode, Value) {
    let revision = facts(&f.app.pool, order_id).await.revision;
    execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            order_id,
            revision,
            json!({ "amount_minor": UNDERPAID_CENTS, "transaction_id": transaction_id }),
            number,
        ),
    )
    .await
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_review_the_seller_ignores_is_reaped_and_its_refund_stays_open(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let (order_id, entered_at) = upstream_usdt_review(&f).await;

    let (alerts, abandoned) = watch_manual_reviews(
        &f.app.state,
        entered_at + Duration::days(MANUAL_REVIEW_INACTIVITY_DAYS),
    )
    .await
    .expect("watch runs");
    assert_eq!((alerts, abandoned), (1, 1));
    let (state, _, _, _, _) = payment_row(&pool, &order_id).await;
    assert_eq!(state, "expired");
    assert_eq!(facts(&pool, &order_id).await.state, "cancelled");

    // The money was received: the buyer can still give a refund address and
    // the seller can still record the refund to it.
    let (status, body) = confirm_refund_address(&f, &order_id, 31).await;
    assert_eq!(status, StatusCode::OK, "address after abandonment: {body}");
    let (status, body) = record_usdt_refund(&f, &order_id, TX_HASH, 32).await;
    assert_eq!(status, StatusCode::OK, "refund after abandonment: {body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["destination_address"],
        json!("0xd8da6bf26964af9d7eed9e03e53415d37aa96045")
    );
}

/// The seven-day reaper and the buyer's refund address, in both orders,
/// forced: a test transaction holds the order row, the first contender is
/// seen blocked on it, then the second, and only then is the row released,
/// so the first one queued goes first.
///
/// Reaper first: the buyer's command carries the revision it read before the
/// abandonment, so it is refused as stale, and the retry a client makes then
/// meets an abandoned payment and must still be accepted. Buyer first: the
/// address lands while the review is open and the reaper abandons after it.
/// Either way the seller can then record the refund.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_reaper_and_the_buyers_refund_address_race_and_the_refund_stays_open(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for (round, reaper_first) in [(0u64, true), (1, false)] {
        let (order_id, entered_at) = upstream_usdt_review(&f).await;
        let at = entered_at + Duration::days(MANUAL_REVIEW_INACTIVITY_DAYS);
        let stale = order_command(
            "refund.confirm_destination",
            &order_id,
            facts(&pool, &order_id).await.revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            40 + round * 4,
        );
        let (holder, holder_pid) = hold_order_row(&pool, uuid(&order_id)).await;
        let second_go = Notify::new();
        let reaper = async {
            if !reaper_first {
                second_go.notified().await;
            }
            watch_manual_reviews(&f.app.state, at)
                .await
                .expect("watch runs")
        };
        let buyer = async {
            if reaper_first {
                second_go.notified().await;
            }
            execute(&f.app, &f.buyer.token, &stale).await
        };
        let release = async {
            let first = wait_until_blocked_by(&pool, &[holder_pid], &[]).await;
            second_go.notify_one();
            wait_until_blocked_by(&pool, &[holder_pid, first], &[first]).await;
            holder.commit().await.expect("release the order row");
        };
        let ((alerts, abandoned), (status, body), ()) = tokio::join!(reaper, buyer, release);
        assert_eq!((alerts, abandoned), (1, 1), "round {round}");
        assert_eq!(
            payment_row(&pool, &order_id).await.0,
            "expired",
            "round {round}"
        );
        if reaper_first {
            assert_eq!(
                status,
                StatusCode::CONFLICT,
                "the stale address command: {body}"
            );
            assert_eq!(body["error"]["code"], json!("REVISION_CONFLICT"), "{body}");
            let (status, body) = confirm_refund_address(&f, &order_id, 41 + round * 4).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "the retry after abandonment: {body}"
            );
        } else {
            assert_eq!(
                status,
                StatusCode::OK,
                "the address before abandonment: {body}"
            );
        }
        let hash = format!("0x{:064x}", round + 1);
        let (status, body) = record_usdt_refund(&f, &order_id, &hash, 42 + round * 4).await;
        assert_eq!(status, StatusCode::OK, "round {round}: {body}");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_on_a_released_paykit_attempt_takes_the_late_money_path(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let order_id = order.order_id.clone();
    let (status, body) = bind(&f, &order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let first = facts(&pool, &order_id)
        .await
        .paykit_invoice_id
        .expect("invoice");
    f.paykit.fail_commands_with(409, "invoice_finalized");
    drain(&f).await;
    f.paykit.clear_command_failure();
    assert_eq!(facts(&pool, &order_id).await.payment_method, None);
    let (status, body) = bind(&f, &order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "the buyer pays again: {body}");
    drain(&f).await;
    let second = facts(&pool, &order_id)
        .await
        .paykit_invoice_id
        .expect("invoice");
    assert_ne!(first, second);

    // The first attempt's request was in fact live: Bitcoin lands on it.
    let deadline = Utc::now() + Duration::minutes(30);
    f.paykit.set_marketplace_status(
        first,
        status_body(
            first,
            deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    let client = f
        .app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
        .expect("client");
    let routed = marketplace_service::paykit_attempts::verify_due_released_attempts(
        &f.app.state,
        client,
        at(1),
    )
    .await
    .expect("released attempts poll");
    assert_eq!(routed, 1, "the paid released attempt is routed");
    // Attempt 2 still holds the stock, so the late money takes the existing
    // late-money path: the paid attempt becomes the attempt of record and a
    // human decides.
    let (state, _, _, _, reason) = payment_row(&pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("late_settlement"))
    );
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.paykit_invoice_id, Some(first));
    assert_eq!(stored.payment_method.as_deref(), Some("paykit"));
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["accepted_assets"], json!(["BTC"]));
    assert_eq!(view["payment_amounts"], json!({ "BTC": quoted_sats() }));
}

/// A status body captured from paykit-server. Only what the capture itself
/// replaces is changed (the invoice and its two instants), plus the amounts,
/// which the capture made for a 5-cent request: they are set to this order's
/// own offer so the observed amounts equal what was offered.
fn captured_status(name: &str, invoice: Uuid, deadline: DateTime<Utc>, offer: (u64, u64)) -> Value {
    let (sats, usdt_units) = offer;
    let path = format!(
        "{}/tests/fixtures/paykit-server-pk1/status/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut body: Value = serde_json::from_str(
        &std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}")),
    )
    .expect("captured JSON");
    body["invoice_id"] = json!(invoice);
    body["activated_at"] =
        json!((deadline - Duration::minutes(30)).to_rfc3339_opts(SecondsFormat::Micros, true));
    body["payment_deadline"] = json!(deadline.to_rfc3339_opts(SecondsFormat::Micros, true));
    if body["payment_amounts"].get("BTC").is_some() {
        body["payment_amounts"]["BTC"] = json!(sats.to_string());
    }
    if body["payment_amounts"].get("USDT").is_some() {
        body["payment_amounts"]["USDT"] = json!(usdt_units.to_string());
    }
    if body["bitcoin"].is_object() {
        body["bitcoin"]["observed_sats"] = json!(sats);
    }
    if let Some(observed) = body["usdt_arbitrum"].get("observed_amount").cloned() {
        body["usdt_arbitrum"]["observed_amount"] = match observed.as_str() {
            Some("49999") => json!((usdt_units - 1).to_string()),
            _ => json!(usdt_units.to_string()),
        };
    }
    body
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn captured_status_bodies_drive_usdt_settlement_and_finality_end_to_end(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let offer = (quoted_sats(), TOTAL_USDT_UNITS);
    let serve = |name: &str| {
        f.paykit.set_marketplace_status(
            active.invoice,
            captured_status(name, active.invoice, active.deadline, offer),
        )
    };

    serve("usdt-included");
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("paid"));
    assert_eq!(view["payment_asset"], json!("USDT"));
    assert_eq!(view["payment_amount_minor"], json!(TOTAL_USDT_UNITS));
    assert_eq!(view["payment_finality"], json!("pending"));

    serve("usdt-reorged");
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("reverted")
    );
    serve("usdt-included");
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );
    serve("usdt-finalized");
    poll_now(&f.app, at(4)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn captured_bitcoin_and_cross_rail_bodies_settle_and_review_end_to_end(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;

    let bitcoin = active_order(&f).await;
    f.paykit.set_marketplace_status(
        bitcoin.invoice,
        captured_status(
            "btc-on-dual-request",
            bitcoin.invoice,
            bitcoin.deadline,
            (quoted_sats(), TOTAL_USDT_UNITS),
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let stored = facts(&pool, &bitcoin.order.order_id).await;
    assert_eq!(stored.state, "paid");
    assert_eq!(stored.payment_asset.as_deref(), Some("BTC"));
    assert_eq!(stored.payment_finality, None);

    for (round, name, first) in [
        (2, "cross-rail-usdt-first", "USDT"),
        (3, "cross-rail-bitcoin-first", "BTC"),
    ] {
        let dual = active_order(&f).await;
        f.paykit.set_marketplace_status(
            dual.invoice,
            captured_status(
                name,
                dual.invoice,
                dual.deadline,
                (quoted_sats(), TOTAL_USDT_UNITS),
            ),
        );
        assert_eq!(poll_now(&f.app, at(round)).await, 1, "{name}");
        let stored = facts(&pool, &dual.order.order_id).await;
        assert_eq!(stored.state, "pending_payment", "{name}");
        assert_eq!(stored.payment_asset.as_deref(), Some(first), "{name}");
        let (state, _, _, _, reason) = payment_row(&pool, &dual.order.order_id).await;
        assert_eq!(
            (state.as_str(), reason.as_deref()),
            ("manual_review", Some("amount_mismatch")),
            "{name}"
        );
    }

    for (round, name) in [(4, "usdt-underpaid"), (5, "usdt-late")] {
        let short = active_order(&f).await;
        f.paykit.set_marketplace_status(
            short.invoice,
            captured_status(
                name,
                short.invoice,
                short.deadline,
                (quoted_sats(), TOTAL_USDT_UNITS),
            ),
        );
        poll_now(&f.app, at(round)).await;
        let stored = facts(&pool, &short.order.order_id).await;
        assert_ne!(stored.state, "paid", "{name}");
        assert_ne!(
            payment_row(&pool, &short.order.order_id).await.0,
            "confirmed"
        );
    }
}

// ---------------------------------------------------------------------------
// Review findings (Kimi, PR #129 at 7f067ac)
// ---------------------------------------------------------------------------

/// The database URL of the test's own database, for the admin binary.
fn test_database_url(pool: &PgPool) -> String {
    let mut url = url::Url::parse(&std::env::var("DATABASE_URL").expect("DATABASE_URL"))
        .expect("database url");
    let database = pool
        .connect_options()
        .get_database()
        .expect("test database name")
        .to_string();
    url.set_path(&format!("/{database}"));
    url.to_string()
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_review_row_without_a_satoshi_total_lists_through_the_query_and_the_admin_binary(
    pool: PgPool,
) {
    // A USDT-only seller creates a request with no satoshi total, so its
    // released attempt has total_sats = NULL.
    let f = fixture(pool.clone(), Setup::both()).await;
    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    let order = checkout_usd(&f).await;
    let order_id = order.order_id.clone();
    let (status, body) = bind(&f, &order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["order"]["paykit_total_sats"].is_null());
    let invoice = facts(&pool, &order_id)
        .await
        .paykit_invoice_id
        .expect("invoice");
    f.paykit.fail_commands_with(409, "invoice_finalized");
    drain(&f).await;
    f.paykit.clear_command_failure();
    let deadline = Utc::now() + Duration::minutes(30);
    f.paykit.set_marketplace_status(
        invoice,
        usdt_status(invoice, deadline, usdt_leg(1, true, true, false)),
    );
    let client = f
        .app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
        .expect("client");
    marketplace_service::paykit_attempts::verify_due_released_attempts(&f.app.state, client, at(1))
        .await
        .expect("released attempts poll");
    let total: Option<i64> =
        sqlx::query_scalar("SELECT total_sats FROM paykit_superseded_attempts WHERE order_id = $1")
            .bind(uuid(&order_id))
            .fetch_one(&pool)
            .await
            .expect("held row");
    assert_eq!(total, None, "a USDT-only attempt has no satoshi total");

    let listed = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("the operator queue lists a row without a total");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].total_sats, None);
    assert_eq!(listed[0].review_reason, "other_rail");

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_paykit-attempts-admin"))
        .arg("list")
        .env("DATABASE_URL", test_database_url(&pool))
        .output()
        .expect("admin binary runs");
    assert!(
        output.status.success(),
        "admin list failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let line = String::from_utf8(output.stdout).expect("utf-8");
    let row: Value = serde_json::from_str(line.trim()).expect("one JSON row");
    assert_eq!(row["order_id"], json!(order_id));
    assert!(row["total_sats"].is_null(), "{row}");
    assert_eq!(row["review_reason"], json!("other_rail"));
}

/// A writer that keeps every log line for the test to read.
#[derive(Clone, Default)]
struct LogBuffer(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log lock").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
    type Writer = LogBuffer;
    fn make_writer(&self) -> LogBuffer {
        self.clone()
    }
}

impl LogBuffer {
    fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let buffer = Self::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buffer.clone())
            .with_ansi(false)
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        (buffer, guard)
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().expect("log lock").clone()).expect("utf-8 log")
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_fork_paykit_settlement_logs_no_alert_but_an_unknown_denomination_does(pool: PgPool) {
    let (logs, _guard) = LogBuffer::capture();
    let f = fixture(
        pool.clone(),
        Setup {
            api: PaykitApi::Fork,
            multi_asset: false,
            usdt_listed: false,
            usdt_flag: false,
            consent: false,
            usd_listing: false,
            ..Setup::both()
        },
    )
    .await;
    enable_bitcoin(&f.app, &f.paykit, &f.seller).await;
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let order_id = uuid(&order.order_id);
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    drain(&f).await;
    f.paykit.set_status(
        &attempt_reference(order_id, 1),
        common::paykit_review::status_confirmed("exclusive", true, 2),
    );
    assert_eq!(poll_now(&f.app, f.app.clock.now()).await, 1);
    assert_eq!(facts(&pool, &order.order_id).await.state, "paid");
    assert!(
        !logs.text().contains("ALERT"),
        "a routine fork settlement is quiet:\n{}",
        logs.text()
    );

    // An upstream order whose denomination is unknown and not NULL is a
    // real fault and is alerted.
    let g = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&g).await;
    sqlx::query("UPDATE orders SET paykit_asset = 'EUR' WHERE id = $1")
        .bind(uuid(&active.order.order_id))
        .execute(&pool)
        .await
        .expect("denomination");
    g.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&g.app, at(1)).await;
    assert!(
        logs.text()
            .contains("ALERT paykit order carries a denomination this build does not know"),
        "{}",
        logs.text()
    );
    assert_eq!(
        facts(&pool, &active.order.order_id).await.payment_asset,
        None
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn both_rails_without_a_named_first_rail_leaves_the_paid_rail_to_the_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    // Both rails hold money, neither qualifies as paid on time: Paykit names
    // no first rail.
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, false)),
                usdt: Some(usdt_leg(1, false, false, false)),
                paid_asset: None,
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let (state, _, _, _, reason) = payment_row(&pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("amount_mismatch"))
    );
    let stored = facts(&pool, &order_id).await;
    assert_eq!(
        stored.payment_asset, None,
        "the service does not guess which rail was paid first"
    );
    assert_eq!(stored.payment_finality, None);
    assert!(stored.paykit_second_rail_at.is_some());
    let seller_view = {
        let (_, body) = send(
            f.app.router.clone(),
            "GET",
            &format!("/v1/orders/{order_id}"),
            Some(&f.seller.token),
            &Value::Null,
        )
        .await;
        body
    };
    assert_eq!(
        seller_view["paykit_observation"]["paid_rail_unknown"],
        json!(true)
    );
    assert!(seller_view.get("payment_asset").is_none());

    // A refund needs a rail to follow: it is refused with a named reason, the
    // seller resolves as paid or abandoned and returns each payment.
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": "tx-1" }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["reason"],
        json!("refund_rail_unknown"),
        "{body}"
    );
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "abandoned", "reason": "returned both payments" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_review_refund_between_two_cents_records_the_lower_cent(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    // A matched transfer for a different amount than offered goes to review
    // with a USDT amount that is not a whole number of cents: the refunded
    // resolution records it in cents rounded down, like `refund.record_external`.
    let mut leg = usdt_leg(1, true, true, false);
    leg["observed_amount"] = json!((TOTAL_USDT_UNITS + 1).to_string());
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, leg),
    );
    poll_now(&f.app, at(1)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");
    let address = "0xd8da6bf26964af9d7eed9e03e53415d37aa96045";
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            stored.revision,
            json!({ "address": address }),
            41,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let reference = format!("0x{}", "ef56".repeat(16));
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": reference }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(view["external_refund"]["amount_minor"], json!(TOTAL_CENTS));
}

/// paykit-server's body for a confirmed USDT transfer of another amount than
/// it offered (`usdt-underpaid.json`): not matched, and no rail paid.
fn mismatched_usdt_status(active: &Active, leg: Value) -> Value {
    status_body(
        active.invoice,
        active.deadline,
        StatusSpec {
            payment_state: "confirmed",
            bitcoin: None,
            usdt: Some(leg),
            paid_asset: None,
        },
    )
}

/// A USD order whose USDT transfer carried `received` units instead of the
/// quote: manual review, the buyer's refund address, then the seller closes
/// the review as abandoned, which cancels the order with the money still to
/// return.
async fn abandoned_mismatched_usdt_order(
    f: &Fixture,
    received: u64,
    command_number: u64,
) -> String {
    let active = active_order(f).await;
    let order_id = active.order.order_id.clone();
    let mut leg = usdt_leg(1, false, true, false);
    leg["observed_amount"] = json!(received.to_string());
    f.paykit
        .set_marketplace_status(active.invoice, mismatched_usdt_status(&active, leg));
    poll_now(&f.app, at(1)).await;
    let (state, _, _, _, reason) = payment_row(&f.app.pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("amount_mismatch"))
    );
    let revision = facts(&f.app.pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            command_number,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "address confirmed: {body}");
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "abandoned", "reason": "returning it from my wallet" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "abandoned: {body}");
    assert_eq!(facts(&f.app.pool, &order_id).await.state, "cancelled");
    order_id
}

async fn record_refund(
    f: &Fixture,
    order_id: &str,
    amount_minor: u64,
    transaction_id: &str,
    command_number: u64,
) -> (StatusCode, Value) {
    let revision = facts(&f.app.pool, order_id).await.revision;
    execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            order_id,
            revision,
            json!({ "amount_minor": amount_minor, "transaction_id": transaction_id }),
            command_number,
        ),
    )
    .await
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_underpaid_usdt_refund_is_capped_at_what_arrived_not_the_total(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    // One USDT short of the 137.00 quote.
    let order_id = abandoned_mismatched_usdt_order(&f, TOTAL_USDT_UNITS - 1_000_000, 51).await;
    let received_cents = TOTAL_CENTS - 100;
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(
        view["payment_amount_minor"],
        json!(TOTAL_USDT_UNITS - 1_000_000)
    );

    let hash = format!("0x{}", "a1b2".repeat(16));
    let (status, body) = record_refund(&f, &order_id, TOTAL_CENTS, &hash, 52).await;
    assert_eq!(status, StatusCode::CONFLICT, "more than arrived: {body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{body}");
    assert_eq!(facts(&pool, &order_id).await.state, "cancelled");

    let (status, body) = record_refund(&f, &order_id, received_cents, &hash, 53).await;
    assert_eq!(status, StatusCode::OK, "what arrived: {body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["amount_minor"],
        json!(received_cents)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_overpaid_usdt_refund_may_return_the_excess(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    // One USDT over the 137.00 quote.
    let order_id = abandoned_mismatched_usdt_order(&f, TOTAL_USDT_UNITS + 1_000_000, 61).await;
    let received_cents = TOTAL_CENTS + 100;

    let hash = format!("0x{}", "c3d4".repeat(16));
    let (status, body) = record_refund(&f, &order_id, received_cents + 1, &hash, 62).await;
    assert_eq!(status, StatusCode::CONFLICT, "more than arrived: {body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{body}");

    let (status, body) = record_refund(&f, &order_id, received_cents, &hash, 63).await;
    assert_eq!(status, StatusCode::OK, "the whole amount received: {body}");
    let view = read_order(&f, &f.seller.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["amount_minor"],
        json!(received_cents)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_overpaid_usdt_review_resolved_as_refunded_records_what_arrived(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut leg = usdt_leg(1, false, true, false);
    leg["observed_amount"] = json!((TOTAL_USDT_UNITS + 1_000_000).to_string());
    f.paykit
        .set_marketplace_status(active.invoice, mismatched_usdt_status(&active, leg));
    poll_now(&f.app, at(1)).await;
    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            81,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({
            "outcome": "refunded",
            "external_refund_reference": format!("0x{}", "0a1b".repeat(16)),
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["amount_minor"],
        json!(TOTAL_CENTS + 100)
    );
}

/// A USD order whose USDT transfer carried `dust` millionths, less than one
/// cent: the refunded resolution has no cent to record and refuses with
/// `refund_amount_unrecordable`, leaving the review open.
async fn a_usdt_review_refund_of_dust_is_unrecordable(pool: PgPool, dust: u64) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut leg = usdt_leg(1, false, true, false);
    leg["observed_amount"] = json!(dust.to_string());
    f.paykit
        .set_marketplace_status(active.invoice, mismatched_usdt_status(&active, leg));
    poll_now(&f.app, at(1)).await;
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");
    let before = facts(&pool, &order_id).await;
    assert_eq!(before.payment_asset.as_deref(), Some("USDT"));
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            before.revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            91,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({
            "outcome": "refunded",
            "external_refund_reference": format!("0x{}", "d0d0".repeat(16)),
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["reason"],
        json!("refund_amount_unrecordable"),
        "{body}"
    );
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");
    let after = facts(&pool, &order_id).await;
    assert_eq!(after.revision, revision, "the order is untouched");
    let view = read_order(&f, &f.seller.token, &order_id).await;
    assert_eq!(view["external_refund"], Value::Null);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_review_refund_of_one_millionth_is_unrecordable(pool: PgPool) {
    a_usdt_review_refund_of_dust_is_unrecordable(pool, 1).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_review_refund_just_short_of_a_cent_is_unrecordable(pool: PgPool) {
    a_usdt_review_refund_of_dust_is_unrecordable(pool, 9_999).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_recorded_refund_of_usdt_dust_is_refused_with_a_typed_error(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    // 0.009999 USDT arrived: the cap is 0 cents, so no record fits.
    let order_id = abandoned_mismatched_usdt_order(&f, 9_999, 95).await;
    let hash = format!("0x{}", "d1d1".repeat(16));
    let (status, body) = record_refund(&f, &order_id, 1, &hash, 96).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{body}");
    assert_eq!(facts(&pool, &order_id).await.state, "cancelled");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_amount_between_two_cents_caps_the_refund_at_the_lower_cent(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    // 138.009999 USDT: 138.00 is what can be recorded in cents.
    let order_id = abandoned_mismatched_usdt_order(&f, TOTAL_USDT_UNITS + 1_009_999, 71).await;
    let hash = format!("0x{}", "e5f6".repeat(16));
    let (status, body) = record_refund(&f, &order_id, TOTAL_CENTS + 101, &hash, 72).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (status, body) = record_refund(&f, &order_id, TOTAL_CENTS + 100, &hash, 73).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_finality_that_stays_pending_for_seven_days_goes_to_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );
    let status_reads = || {
        f.paykit
            .calls()
            .iter()
            .filter(|call| call.path == "/marketplace/payment-requests/status")
            .count()
    };
    let day = |days: i64| Utc::now() + Duration::days(days);

    // Inside the bound it keeps polling and nothing is escalated.
    let before = status_reads();
    poll_now(&f.app, day(6)).await;
    assert!(status_reads() > before, "still polled on day 6");
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty()
    );

    // Past it, one durable operator row is written and polling stops.
    poll_now(&f.app, day(8)).await;
    let queue = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue");
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].order_id, uuid(&order_id));
    assert_eq!(queue[0].review_reason, "detected_unconfirmed");
    let after = status_reads();
    poll_now(&f.app, day(9)).await;
    poll_now(&f.app, day(10)).await;
    assert_eq!(status_reads(), after, "no longer polled after the bound");
    assert_eq!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .len(),
        1,
        "escalated once"
    );
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "paid", "the order stays paid");
    assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_finality_that_stays_reverted_for_seven_days_goes_to_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    // The transfer is reorganised away on day 1 and never returns.
    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("reverted")
    );
    let status_reads = || {
        f.paykit
            .calls()
            .iter()
            .filter(|call| call.path == "/marketplace/payment-requests/status")
            .count()
    };
    let day = |days: i64| Utc::now() + Duration::days(days);

    let before = status_reads();
    poll_now(&f.app, day(6)).await;
    assert!(status_reads() > before, "still polled on day 6");
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty()
    );

    poll_now(&f.app, day(8)).await;
    let queue = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue");
    assert_eq!(queue.len(), 1, "a reverted payment is not left silent");
    assert_eq!(queue[0].order_id, uuid(&order_id));
    assert_eq!(queue[0].review_reason, "detected_unconfirmed");
    assert_eq!(
        queue[0].observation.as_ref().expect("observation")["status"],
        json!("usdt_finality_reverted")
    );
    let after = status_reads();
    poll_now(&f.app, day(9)).await;
    poll_now(&f.app, day(10)).await;
    assert_eq!(status_reads(), after, "no longer polled after the bound");
    assert_eq!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .len(),
        1,
        "escalated once"
    );
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "paid", "the order stays paid");
    assert_eq!(stored.payment_finality.as_deref(), Some("reverted"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_reappearing_usdt_transfer_restarts_the_finality_clock(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let included = usdt_status(
        active.invoice,
        active.deadline,
        usdt_leg(1, true, true, false),
    );
    let gone = nothing_observed(active.invoice, active.deadline);
    let day = |days: i64| Utc::now() + Duration::days(days);
    f.paykit
        .set_marketplace_status(active.invoice, included.clone());
    poll_now(&f.app, day(0)).await;
    f.paykit.set_marketplace_status(active.invoice, gone);
    poll_now(&f.app, day(1)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("reverted")
    );
    // It comes back on day 5: pending again, with a new clock.
    f.paykit.set_marketplace_status(active.invoice, included);
    poll_now(&f.app, day(5)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );
    poll_now(&f.app, day(9)).await;
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty(),
        "eight days after the first inclusion but four after the return"
    );
    poll_now(&f.app, day(13)).await;
    let queue = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue");
    assert_eq!(queue.len(), 1);
    assert_eq!(
        queue[0].observation.as_ref().expect("observation")["status"],
        json!("usdt_finality_pending")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_escalation_that_cannot_be_recorded_is_alerted_every_pass(pool: PgPool) {
    let (logs, _guard) = LogBuffer::capture();
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    // An order without complete request terms: the review row cannot be
    // written (`record_released_attempt` needs a satoshi total or an amount).
    sqlx::query(
        "UPDATE orders SET paykit_total_sats = NULL, paykit_amount_minor = NULL, \
         paykit_accepted_assets = NULL, paykit_payment_amounts = NULL WHERE id = $1",
    )
    .bind(uuid(&order_id))
    .execute(&pool)
    .await
    .expect("strip the terms");
    let day = |days: i64| Utc::now() + Duration::days(days);
    poll_now(&f.app, day(8)).await;
    poll_now(&f.app, day(9)).await;
    let text = logs.text();
    assert_eq!(
        text.matches("usdt_finality_escalation_not_recorded")
            .count(),
        2,
        "one ALERT per pass, never a silent no-op:\n{text}"
    );
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty()
    );
    assert_eq!(facts(&pool, &order_id).await.state, "paid");
}

// ---------------------------------------------------------------------------
// Money path: concurrent polls of one order
// ---------------------------------------------------------------------------

/// Two polls of one order overlap (the first is held at the status call
/// until the second one's request arrives, with no timing involved) and
/// apply different observations. Whatever the interleaving, the order settles
/// exactly once or goes to review exactly once, never both, never twice.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_polls_settle_or_review_an_order_exactly_once(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for round in 0..4_i64 {
        let active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        let usdt_only = usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        );
        let both = status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(1, true, true, false)),
                paid_asset: Some("USDT"),
            },
        );
        let (first, second) = if round % 2 == 0 {
            (usdt_only.clone(), both.clone())
        } else {
            (both.clone(), usdt_only.clone())
        };
        f.paykit.set_marketplace_status(active.invoice, first);
        f.paykit.rendezvous_marketplace_status(active.invoice, 2);
        let state = f.app.state.clone();
        let started = tokio::spawn(async move {
            let client = state
                .payments
                .as_ref()
                .and_then(|payments| payments.paykit.as_ref())
                .expect("client");
            marketplace_service::workers::verify_due_paykit_payments(
                &state,
                client,
                at(10 * (round + 1)),
            )
            .await
            .expect("first poll")
        });
        // The first poll has claimed the order and its request waits at the
        // barrier holding the first body; only now does the second body go
        // up, and the second poll's request releases both answers together.
        f.paykit
            .wait_for_marketplace_status_requests(active.invoice, 1)
            .await;
        f.paykit.set_marketplace_status(active.invoice, second);
        let second_poll = poll_now(&f.app, at(10 * (round + 1) + 5)).await;
        let first_poll = started.await.expect("first poll joins");
        // Orders settled in earlier rounds are polled too (finality and
        // second-rail watch), so the count only proves something moved.
        assert!(
            first_poll + second_poll >= 1,
            "round {round}: the order moved ({first_poll}, {second_poll})"
        );
        let status_reads = f
            .paykit
            .calls()
            .iter()
            .filter(|call| {
                call.path == "/marketplace/payment-requests/status"
                    && call.body["invoice_id"] == json!(active.invoice)
            })
            .count();
        assert_eq!(status_reads, 2, "round {round}: both polls read the status");

        let stored = facts(&pool, &order_id).await;
        let payment = payment_row(&pool, &order_id).await;
        let receipts = count(
            &pool,
            "SELECT COUNT(*) FROM receipts WHERE order_id = $1",
            &order_id,
        )
        .await;
        let reviews = count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE aggregate_id LIKE 'payment:%' \
             AND command_id = $1 AND kind = 'payment.manual_review'",
            &order_id,
        )
        .await;
        let confirmed = count(
            &pool,
            "SELECT COUNT(*) FROM events e JOIN payments p \
             ON e.aggregate_id = 'payment:' || p.id::text \
             WHERE p.order_id = $1 AND e.kind = 'payment.confirmed'",
            &order_id,
        )
        .await;
        match payment.0.as_str() {
            "confirmed" => {
                assert_eq!(stored.state, "paid", "round {round}");
                assert_eq!(receipts, 1, "round {round}: one receipt");
                assert_eq!((confirmed, reviews), (1, 0), "round {round}");
                assert_eq!(
                    stored.payment_asset.as_deref(),
                    Some("USDT"),
                    "round {round}"
                );
                assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
            }
            "manual_review" => {
                assert_eq!(stored.state, "pending_payment", "round {round}");
                assert_eq!(receipts, 0, "round {round}: nothing settled");
                assert_eq!((confirmed, reviews), (0, 1), "round {round}: one review");
            }
            other => panic!("round {round}: payment ended {other}"),
        }
        assert_eq!(
            count(
                &pool,
                "SELECT COUNT(*) FROM events WHERE aggregate_id = 'order:' || $1::text \
                 AND kind = 'payment.finality_changed'",
                &order_id
            )
            .await,
            i64::from(stored.payment_asset.as_deref() == Some("USDT")),
            "round {round}: finality recorded once, only for a USDT rail"
        );
    }
}

// ---------------------------------------------------------------------------
// PayPal is untouched
// ---------------------------------------------------------------------------

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn paypal_checkout_and_ipn_settlement_are_untouched_on_the_multi_asset_deployment(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let total = bind_paypal_method(&f.app, &f.seller, &f.buyer, &order.order_id).await;
    let view = read_order(&f, &f.buyer.token, &order.order_id).await;
    assert_eq!(view["payment_method"], json!("paypal"));
    assert!(view["fiat_checkout_url"].as_str().is_some(), "{view}");
    for key in [
        "accepted_assets",
        "payment_amounts",
        "payment_asset",
        "payment_finality",
    ] {
        assert!(view.get(key).is_none(), "{key} on a PayPal order: {view}");
    }
    assert_eq!(
        f.paykit
            .calls()
            .iter()
            .filter(|call| call.path.starts_with("/marketplace/payment-requests"))
            .count(),
        0,
        "PayPal never reaches Paykit"
    );

    assert_eq!(
        post_completed_ipn(&f.app, &order.order_id, "TXN-PK1-1", total).await,
        StatusCode::OK
    );
    let view = read_order(&f, &f.buyer.token, &order.order_id).await;
    assert_eq!(view["state"], json!("paid"));
    assert_eq!(view["fiat_verification"], json!("gateway-notified"));
    for key in ["accepted_assets", "payment_asset", "payment_finality"] {
        assert!(
            view.get(key).is_none(),
            "{key} on a paid PayPal order: {view}"
        );
    }
    // The worker never polls a PayPal order, and a PayPal order ships at once.
    assert_eq!(poll_now(&f.app, at(1)).await, 0);
    let stored = facts(&pool, &order.order_id).await;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order.order_id, stored.revision, 7),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "PayPal ships without finality: {body}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_voided_paykit_bind_leaves_nothing_on_a_later_paypal_bind(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    f.paykit.fail_commands_with(409, "invoice_finalized");
    drain(&f).await;
    f.paykit.clear_command_failure();
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);

    bind_paypal_method(&f.app, &f.seller, &f.buyer, &order.order_id).await;
    let view = read_order(&f, &f.buyer.token, &order.order_id).await;
    assert_eq!(view["payment_method"], json!("paypal"));
    for key in ["accepted_assets", "payment_amounts", "payment_finality"] {
        assert!(view.get(key).is_none(), "{key} survived the rebind: {view}");
    }
    let leftovers: (
        Option<i64>,
        Option<Vec<String>>,
        Option<Value>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT paykit_amount_minor, paykit_accepted_assets, paykit_payment_amounts, \
             paykit_asset FROM orders WHERE id = $1",
    )
    .bind(uuid(&order.order_id))
    .fetch_one(&pool)
    .await
    .expect("order row");
    assert_eq!(leftovers, (None, None, None, None));
}

// ---------------------------------------------------------------------------
// Seller-confirmed payment (PAYMENT_CONFIRMATION=seller)
// ---------------------------------------------------------------------------

async fn seller_fixture(pool: PgPool) -> Fixture {
    fixture_confirmed_by(pool, Setup::both(), PaymentConfirmation::Seller).await
}

async fn stored_confirmation(pool: &PgPool, order_id: &str) -> Option<String> {
    sqlx::query_scalar("SELECT payment_confirmation FROM orders WHERE id = $1")
        .bind(uuid(order_id))
        .fetch_one(pool)
        .await
        .expect("order row")
}

async fn confirm(f: &Fixture, token: &str, order_id: &str) -> (StatusCode, Value) {
    common::paykit_review::confirm_call(&f.app, token, order_id, &json!({})).await
}

async fn payment_confirmed_events(pool: &PgPool, order_id: &str) -> i64 {
    count(
        pool,
        "SELECT COUNT(*) FROM events e JOIN payments p ON e.aggregate_id = 'payment:' || p.id::text \
         WHERE p.order_id = $1 AND e.kind = 'payment.confirmed'",
        order_id,
    )
    .await
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn who_marks_the_order_paid_freezes_at_the_bind(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    assert_eq!(
        stored_confirmation(&pool, &active.order.order_id)
            .await
            .as_deref(),
        Some("seller")
    );
    let view = read_order(&f, &f.buyer.token, &active.order.order_id).await;
    assert_eq!(view["payment_confirmation"], json!("seller"));
    let (status, health) = send(f.app.router.clone(), "GET", "/health", None, &Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(health["payment_confirmation"], json!("seller"));

    let g = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&g).await;
    assert_eq!(
        stored_confirmation(&pool, &active.order.order_id)
            .await
            .as_deref(),
        Some("automatic")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn seller_confirmed_usdt_waits_for_the_seller_while_finality_is_tracked(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_eq!(
        stored.state, "pending_payment",
        "the transfer alone pays nothing"
    );
    assert_eq!(
        stored.paykit_request_state.as_deref(),
        Some("awaiting_seller_confirmation")
    );
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
    assert_eq!(
        payment_row(&pool, &order_id).await.0,
        "awaiting_entitlement"
    );
    assert_eq!(payment_confirmed_events(&pool, &order_id).await, 0);
    let seen = delivered_notifications(&f.app, &f.seller.token, "usdt_payment_seen").await;
    assert_eq!(seen.len(), 1, "the seller is told the transfer arrived");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["next_actor"], json!("seller"));

    // Finality moves while the seller decides; the order still waits.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, at(2)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("final"));
    assert_eq!(stored.state, "pending_payment");

    // Only the listing's seller may attest it.
    let (status, _) = confirm(&f, &f.buyer.token, &order_id).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = confirm(&f, &f.seller.token, &order_id).await;
    assert_eq!(status, StatusCode::OK, "seller confirms: {body}");
    assert_eq!(body["order"]["state"], json!("paid"));
    assert_eq!(payment_confirmed_events(&pool, &order_id).await, 1);
    let receipt: (String, i64, i32) =
        sqlx::query_as("SELECT currency, total_minor, exponent FROM receipts WHERE order_id = $1")
            .bind(uuid(&order_id))
            .fetch_one(&pool)
            .await
            .expect("receipt");
    assert_eq!(
        (receipt.0.as_str(), receipt.1, receipt.2),
        ("USDT", TOTAL_USDT_UNITS as i64, 6),
        "the receipt follows the rail recorded at entry"
    );
    let stored = facts(&pool, &order_id).await;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 31),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "a final transfer ships: {body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seller_confirmed_usdt_transfer_that_disappears_is_marked_and_reverted(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, at(2)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("reverted"));
    assert_eq!(
        stored.paykit_request_state.as_deref(),
        Some("awaiting_seller_confirmation"),
        "the order neither advances nor silently reverts"
    );
    let disappeared: Option<bool> = sqlx::query_scalar(
        "SELECT (paykit_observation->>'disappeared')::boolean FROM orders WHERE id = $1",
    )
    .bind(uuid(&order_id))
    .fetch_one(&pool)
    .await
    .expect("observation");
    assert_eq!(disappeared, Some(true));

    // The transfer comes back: pending again, still waiting for the seller.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(3, true, true, false),
        ),
    );
    poll_now(&f.app, at(3)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
    assert_eq!(stored.state, "pending_payment");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn seller_confirmed_late_or_short_usdt_keeps_its_review_route(pool: PgPool) {
    for (matched, on_time) in [(false, true), (true, false)] {
        let f = seller_fixture(pool.clone()).await;
        let active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(usdt_leg(1, matched, on_time, false)),
                    paid_asset: None,
                },
            ),
        );
        poll_now(&f.app, at(1)).await;
        let stored = facts(&pool, &order_id).await;
        assert_ne!(
            stored.paykit_request_state.as_deref(),
            Some("awaiting_seller_confirmation"),
            "matched {matched}, on time {on_time}"
        );
        assert_ne!(stored.state, "paid");
        assert_ne!(payment_row(&pool, &order_id).await.0, "confirmed");
    }
    // A matched transfer of another amount than offered is never shown as waiting.
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut leg = usdt_leg(1, true, true, false);
    leg["observed_amount"] = json!((TOTAL_USDT_UNITS + 10_000).to_string());
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, leg),
    );
    poll_now(&f.app, at(1)).await;
    let (state, _, _, _, reason) = payment_row(&pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("amount_mismatch"))
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn seller_confirmed_bitcoin_through_the_paykit_method_waits_and_records_its_rail(
    pool: PgPool,
) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "pending_payment");
    assert_eq!(
        stored.paykit_request_state.as_deref(),
        Some("awaiting_seller_confirmation")
    );
    assert_eq!(
        stored.payment_asset.as_deref(),
        Some("BTC"),
        "the rail is recorded at entry, so a refund can follow it"
    );
    let seen = delivered_notifications(&f.app, &f.seller.token, "bitcoin_payment_seen").await;
    assert_eq!(seen.len(), 1);
    let (status, body) = confirm(&f, &f.seller.token, &order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["order"]["state"], json!("paid"));
    assert_eq!(payment_confirmed_events(&pool, &order_id).await, 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unconfirmed_usdt_payment_goes_to_review_and_the_seller_resolves_it_paid(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    let routed = marketplace_service::bitcoin_review::route_due_seller_confirmation_windows(
        &f.app.state,
        at(1)
            + Duration::seconds(
                marketplace_service::bitcoin_review::SELLER_CONFIRMATION_WINDOW_SECONDS + 1,
            ),
    )
    .await
    .expect("window reaper runs");
    assert_eq!(routed, 1);
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("paid"));
    assert_eq!(view["payment_asset"], json!("USDT"));
}

// --- interleaving (money path) ----------------------------------------------

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_usdt_confirmations_polls_and_the_window_reaper_pay_exactly_once(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(
        facts(&pool, &order_id)
            .await
            .paykit_request_state
            .as_deref(),
        Some("awaiting_seller_confirmation")
    );
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    let reaper_at = at(2)
        + Duration::seconds(
            marketplace_service::bitcoin_review::SELLER_CONFIRMATION_WINDOW_SECONDS,
        );
    let (first, second, _polled, reaped) = tokio::join!(
        confirm(&f, &f.seller.token, &order_id),
        confirm(&f, &f.seller.token, &order_id),
        poll_now(&f.app, at(2)),
        marketplace_service::bitcoin_review::route_due_seller_confirmation_windows(
            &f.app.state,
            reaper_at,
        ),
    );
    let reaped = reaped.expect("window reaper runs");
    let answers = [first, second];
    let paid_by_seller = answers
        .iter()
        .filter(|(code, _)| *code == StatusCode::OK)
        .count();
    for (code, body) in &answers {
        if *code != StatusCode::OK {
            assert_eq!(*code, StatusCode::CONFLICT, "{body}");
        }
    }
    let payment = payment_row(&pool, &order_id).await.0;
    if reaped == 1 {
        // The reaper won: the payment waits in review, never paid twice.
        assert_eq!(paid_by_seller, 0, "{answers:?}");
        assert_eq!(payment, "manual_review");
        assert_eq!(payment_confirmed_events(&pool, &order_id).await, 0);
    } else {
        assert!(paid_by_seller >= 1, "{answers:?}");
        assert_eq!(payment, "confirmed");
        assert_eq!(facts(&pool, &order_id).await.state, "paid");
        assert_eq!(payment_confirmed_events(&pool, &order_id).await, 1);
    }
    let receipts = count(
        &pool,
        "SELECT COUNT(*) FROM receipts WHERE order_id = $1",
        &order_id,
    )
    .await;
    assert!(receipts <= 1, "at most one receipt: {receipts}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_usdt_finality_recovers_via_live_seller_ship_and_operator_confirm_finality(
    pool: PgPool,
) {
    // 1. Live seller recovery: after the 7-day automatic polling cutoff, if
    //    paykit-server later reports finalized = true, `fulfillment.ship`
    //    runs a pre-tx live recheck, promotes payment_finality to 'final',
    //    resolves the escalation row, and ships cleanly.
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    let day8 = Utc::now() + Duration::days(8);
    poll_now(&f.app, day8).await;
    assert_eq!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .len(),
        1
    );
    // Paykit now reports the transfer finalized; seller signs in and ships on day 8.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    let day8_ship = day8 + Duration::minutes(5);
    f.app.clock.set(day8_ship);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8_ship + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh test session");
    let order_rev: i64 = sqlx::query_scalar("SELECT revision FROM orders WHERE id = $1::uuid")
        .bind(&order_id)
        .fetch_one(&pool)
        .await
        .expect("rev");
    let ship_cmd = order_command(
        "fulfillment.ship",
        &order_id,
        order_rev,
        json!({
            "carrier": "DHL",
            "tracking_number": "TRK-STALE-RECOVERY",
        }),
        8_901,
    );
    let (status, body) = execute(&f.app, &f.seller.token, &ship_cmd).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "live recheck unblocks fulfillment.ship past 7-day cutoff: {body}"
    );
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final")
    );
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty(),
        "escalation row resolved after live finality confirmation"
    );

    // 2. Operator CLI recovery (`confirm_usdt_finality`): even if paykit-server
    //    cannot confirm finality, an operator can confirm finality after
    //    verifying on Arbitrum, resolving the escalation row and unblocking ship.
    let g = fixture(pool.clone(), Setup::both()).await;
    let active2 = active_order(&g).await;
    let order_id2 = active2.order.order_id.clone();
    g.paykit.set_marketplace_status(
        active2.invoice,
        usdt_status(
            active2.invoice,
            active2.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&g.app, at(1)).await;
    poll_now(&g.app, day8).await;
    let confirmed = marketplace_service::paykit_attempts::confirm_usdt_finality(
        &pool,
        uuid(&order_id2),
        active2.invoice,
        "verified final on Arbitrum block 123456",
        "ops-admin",
        day8 + Duration::minutes(10),
    )
    .await
    .expect("confirm_usdt_finality runs");
    assert!(
        confirmed,
        "operator confirmation transitions finality to final"
    );
    assert_eq!(
        facts(&pool, &order_id2).await.payment_finality.as_deref(),
        Some("final")
    );
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty(),
        "operator confirmation resolves needs_review row"
    );
    let order2_rev: i64 = sqlx::query_scalar("SELECT revision FROM orders WHERE id = $1::uuid")
        .bind(&order_id2)
        .fetch_one(&pool)
        .await
        .expect("rev");
    let ship_cmd2 = order_command(
        "fulfillment.ship",
        &order_id2,
        order2_rev,
        json!({
            "carrier": "UPS",
            "tracking_number": "TRK-OPERATOR-RECOVERY",
        }),
        8_902,
    );
    let (status, body) = execute(&g.app, &g.seller.token, &ship_cmd2).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "operator confirmation unblocks ship: {body}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn expired_detected_paykit_order_stops_polling_after_fourteen_days(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    // Force expired payment with stuck 0-conf detected request state.
    let expired_at: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT paykit_expires_at FROM orders WHERE id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("paykit_expires_at");
    sqlx::query("UPDATE payments SET state = 'expired' WHERE order_id = $1::uuid")
        .bind(&order_id)
        .execute(&pool)
        .await
        .expect("expire payment");
    sqlx::query(
        "UPDATE orders SET paykit_request_state = 'detected', \
         paykit_last_checked_at = NULL WHERE id = $1::uuid",
    )
    .bind(&order_id)
    .execute(&pool)
    .await
    .expect("mark detected");

    let status_reads = || {
        f.paykit
            .calls()
            .iter()
            .filter(|call| call.path == "/marketplace/payment-requests/status")
            .count()
    };
    let before_day13 = status_reads();
    poll_now(&f.app, expired_at + Duration::days(13)).await;
    assert!(
        status_reads() > before_day13,
        "expired detected order still polled inside 14-day mempool window"
    );

    let before_day15 = status_reads();
    poll_now(&f.app, expired_at + Duration::days(15)).await;
    assert_eq!(
        status_reads(),
        before_day15 + 1,
        "first pass past 14 days performs one final post-cutoff check before retiring"
    );

    // The unconfirmed expired detected order MUST be handed off to an operator
    // review row (`detected_unconfirmed`, `expired_detected_unconfirmed`) before
    // polling stops.
    let review_queue = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("review queue");
    assert_eq!(review_queue.len(), 1);
    assert_eq!(review_queue[0].order_id, uuid(&order_id));
    assert_eq!(review_queue[0].review_reason, "detected_unconfirmed");
    assert_eq!(
        review_queue[0].observation.as_ref().expect("observation")["status"],
        json!("expired_detected_unconfirmed")
    );

    // Subsequent passes after the final check + handoff make zero Paykit calls.
    let after_handoff = status_reads();
    poll_now(&f.app, expired_at + Duration::days(15) + Duration::hours(1)).await;
    assert_eq!(
        status_reads(),
        after_handoff,
        "expired detected order stops polling after post-14-day final check and operator handoff"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn expired_detected_order_confirming_during_downtime_past_14_days_routes_to_late_money(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let expired_at: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT paykit_expires_at FROM orders WHERE id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("paykit_expires_at");
    sqlx::query("UPDATE payments SET state = 'expired' WHERE order_id = $1::uuid")
        .bind(&order_id)
        .execute(&pool)
        .await
        .expect("expire payment");
    sqlx::query(
        "UPDATE orders SET paykit_request_state = 'detected', \
         paykit_last_checked_at = $2 WHERE id = $1::uuid",
    )
    .bind(&order_id)
    .bind(expired_at + Duration::days(13))
    .execute(&pool)
    .await
    .expect("mark detected checked on day 13");

    // Worker was down from day 13 to day 15 while the detected Bitcoin
    // transaction confirmed on-chain.
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_now(&f.app, expired_at + Duration::days(15)).await;

    let payment_state: String =
        sqlx::query_scalar("SELECT state FROM payments WHERE order_id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("payment state");
    assert_eq!(
        payment_state, "manual_review",
        "late confirmation arriving while worker was down across day 14 must route to late-money manual_review instead of being dropped"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn buyer_confirm_pickup_recovers_stale_usdt_finality_and_concurrent_revision_bump_conflicts(
    pool: PgPool,
) {
    // 1. Buyer `fulfillment.confirm_pickup` recovers a 7-day-stale USDT pickup
    //    order cleanly and dismisses its escalation row atomically.
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    sqlx::query("UPDATE orders SET fulfillment = 'pickup' WHERE id = $1::uuid")
        .bind(&order_id)
        .execute(&pool)
        .await
        .expect("pickup order");
    let day8 = Utc::now() + Duration::days(8);
    poll_now(&f.app, day8).await;
    assert_eq!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .len(),
        1
    );

    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    let day8_pickup = day8 + Duration::minutes(5);
    f.app.clock.set(day8_pickup);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8_pickup + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");
    let rev = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "fulfillment.confirm_pickup",
            &order_id,
            rev,
            json!({}),
            8_910,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "buyer confirm_pickup recovers stale USDT finality: {body}"
    );
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final")
    );
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty(),
        "escalation row atomically dismissed on buyer pickup confirmation"
    );

    // 2. Concurrent revision bump while Paykit HTTP recheck is in flight must
    //    NOT be silently absorbed: fulfillment.ship must return 409 REVISION_CONFLICT.
    let g = fixture(pool.clone(), Setup::both()).await;
    let active2 = active_order(&g).await;
    let order_id2 = active2.order.order_id.clone();
    g.paykit.set_marketplace_status(
        active2.invoice,
        usdt_status(
            active2.invoice,
            active2.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&g.app, at(1)).await;
    poll_now(&g.app, day8).await;
    g.paykit.set_marketplace_status(
        active2.invoice,
        usdt_status(
            active2.invoice,
            active2.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    let day8_race = day8 + Duration::minutes(10);
    g.app.clock.set(day8_race);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8_race + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions 2");
    let pre_rev = facts(&pool, &order_id2).await.revision;

    let prior_calls = g
        .paykit
        .calls()
        .iter()
        .filter(|call| {
            call.path == "/marketplace/payment-requests/status"
                && call.body["invoice_id"] == json!(active2.invoice)
        })
        .count();
    let barrier = g.paykit.hold_marketplace_status(active2.invoice);
    let router = g.app.router.clone();
    let seller_token = g.seller.token.clone();
    let ship_cmd = order_command(
        "fulfillment.ship",
        &order_id2,
        pre_rev,
        json!({ "carrier": "DHL", "tracking_number": "TRK-RACE" }),
        8_911,
    );
    let ship_task = tokio::spawn(async move {
        send(
            router,
            "POST",
            "/v1/commands",
            Some(&seller_token),
            &ship_cmd,
        )
        .await
    });

    // Wait until recheck_stale_usdt_finality_once is paused inside Paykit HTTP.
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        g.paykit
            .wait_for_marketplace_status_requests(active2.invoice, prior_calls + 1),
    )
    .await
    .expect("recheck reached paykit status");

    // Simulate a concurrent write bumping `orders.revision` before recheck commits.
    sqlx::query("UPDATE orders SET revision = revision + 1 WHERE id = $1::uuid")
        .bind(&order_id2)
        .execute(&pool)
        .await
        .expect("concurrent revision bump");
    barrier.wait().await;

    let (status, body) = ship_task.await.expect("ship task joins");
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "concurrent revision bump during recheck must conflict: {body}"
    );
    assert_eq!(body["error"]["code"], json!("REVISION_CONFLICT"));
    assert_eq!(body["error"]["current_revision"], json!(pre_rev + 1));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn confirm_usdt_finality_enforces_usdt_upstream_and_seven_day_preconditions(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;

    // 1. Before 7 days have elapsed, confirm_usdt_finality refuses cleanly (false).
    let early = marketplace_service::paykit_attempts::confirm_usdt_finality(
        &pool,
        uuid(&order_id),
        active.invoice,
        "too early",
        "ops-admin",
        Utc::now() + Duration::days(6),
    )
    .await
    .expect("early call runs");
    assert!(
        !early,
        "confirm_usdt_finality must reject orders younger than 7 days"
    );
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );

    // 2. Non-USDT payment_asset is refused even past 7 days.
    let day8 = Utc::now() + Duration::days(8);
    sqlx::query("UPDATE orders SET payment_asset = 'BTC' WHERE id = $1::uuid")
        .bind(&order_id)
        .execute(&pool)
        .await
        .expect("set non-USDT asset");
    let wrong_asset = marketplace_service::paykit_attempts::confirm_usdt_finality(
        &pool,
        uuid(&order_id),
        active.invoice,
        "wrong asset",
        "ops-admin",
        day8,
    )
    .await
    .expect("wrong asset call runs");
    assert!(!wrong_asset, "non-USDT order must be refused");

    // 3. Restoring USDT and reaching >= 7 days succeeds.
    sqlx::query("UPDATE orders SET payment_asset = 'USDT' WHERE id = $1::uuid")
        .bind(&order_id)
        .execute(&pool)
        .await
        .expect("restore USDT asset");
    let confirmed = marketplace_service::paykit_attempts::confirm_usdt_finality(
        &pool,
        uuid(&order_id),
        active.invoice,
        "verified final on Arbitrum after 7d cutoff",
        "ops-admin",
        day8,
    )
    .await
    .expect("eligible call runs");
    assert!(
        confirmed,
        "eligible >=7d upstream USDT order confirms cleanly"
    );
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_usdt_recovery_preserves_second_rail_confirmed_bitcoin_needs_review(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();

    // 1. USDT payment settles as pending and crosses the 7-day polling bound,
    //    creating the `usdt_finality_pending` needs_review row.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    let day8 = Utc::now() + Duration::days(8);
    poll_now(&f.app, day8).await;
    let queue = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue");
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].review_reason, "detected_unconfirmed");

    // 2. Live Paykit status now returns BOTH finalized USDT AND confirmed
    //    Bitcoin on the second rail.
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(220, true, true, true)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    let day8_ship = day8 + Duration::minutes(5);
    f.app.clock.set(day8_ship);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8_ship + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");
    let rev = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "fulfillment.ship",
            &order_id,
            rev,
            json!({ "carrier": "DHL", "tracking_number": "TRK-SECOND-RAIL" }),
            8_920,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "seller ship succeeds once USDT is final: {body}"
    );
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("final"));
    assert!(
        stored.paykit_second_rail_at.is_some(),
        "second_rail_at stamped on order"
    );

    // 3. The operator review row MUST survive (converted in place to
    //    `payment_settled` / `status: "second_rail"`), NEVER dismissed!
    let queue_after = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after");
    assert_eq!(
        queue_after.len(),
        1,
        "second-rail confirmed Bitcoin must retain an open needs_review row"
    );
    assert_eq!(queue_after[0].order_id, uuid(&order_id));
    assert_eq!(queue_after[0].review_reason, "payment_settled");
    assert_eq!(
        queue_after[0].observation.as_ref().expect("observation")["status"],
        json!("second_rail")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_usdt_recovery_reopens_dismissed_finality_row_on_second_rail_confirmed_bitcoin(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();

    // 1. USDT payment settles as pending and crosses the 7-day polling bound,
    //    creating the `usdt_finality_pending` needs_review row.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    let day8 = Utc::now() + Duration::days(8);
    poll_now(&f.app, day8).await;

    // 2. Operator dismisses the stale finality row before Paykit sees
    //    confirmed Bitcoin on the second rail.
    let dismissed = marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&order_id),
        active.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Dismissed,
        "checked arbitrum tx still pending, no refund due",
        "ops-admin",
        day8 + Duration::minutes(1),
    )
    .await
    .expect("dismiss stale finality row");
    assert!(dismissed, "stale finality row must be dismissible");
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("empty queue")
            .is_empty(),
        "dismissed row leaves needs_review queue"
    );

    // 3. Subsequent live recheck returns finalized USDT + confirmed Bitcoin.
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(220, true, true, true)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    let day8_ship = day8 + Duration::minutes(5);
    f.app.clock.set(day8_ship);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8_ship + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");
    let rev = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "fulfillment.ship",
            &order_id,
            rev,
            json!({ "carrier": "DHL", "tracking_number": "TRK-REOPEN-RAIL" }),
            8_921,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "seller ship succeeds once USDT is final: {body}"
    );

    // 4. The previously dismissed row MUST reopen as `needs_review` with
    //    `payment_settled` / `second_rail` and cleared resolution columns.
    let queue_after = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after reopen");
    assert_eq!(
        queue_after.len(),
        1,
        "dismissed stale finality row must reopen when confirmed Bitcoin arrives on second rail"
    );
    assert_eq!(queue_after[0].order_id, uuid(&order_id));
    assert_eq!(queue_after[0].review_reason, "payment_settled");
    assert_eq!(
        queue_after[0].observation.as_ref().expect("observation")["status"],
        json!("second_rail")
    );
    let resolution: (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<DateTime<Utc>>,
    ) = sqlx::query_as(
        "SELECT resolution_outcome, resolution_note, resolved_by, resolved_at \
             FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&order_id))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("resolution columns");
    assert_eq!(resolution, (None, None, None, None));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_usdt_recheck_rejects_short_replacement_and_accepts_full_replacement(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();

    // 1. Settle on original USDT transfer TX_HASH (pending finality).
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg(2, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, f.app.clock.now()).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );

    // 2. Original tx authoritatively disappears in a reorg (`payment_finality = 'reverted'`),
    //    then advance past day 7 and Paykit reports a DIFFERENT finalized transfer that is SHORT.
    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, f.app.clock.now() + Duration::minutes(10)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("reverted")
    );
    let day8 = f.app.clock.now() + Duration::days(8);
    f.app.clock.set(day8);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8 + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");
    let short_replacement = "0x2222222222222222222222222222222222222222222222222222222222222222";
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": short_replacement,
                    "observed_amount": (TOTAL_USDT_UNITS - 5_000_000).to_string(),
                    "confirmations": 200,
                    "amount_matched": false,
                    "paid_on_time": false,
                    "finalized": true,
                })),
                paid_asset: None,
            },
        ),
    );
    let rev = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "fulfillment.ship",
            &order_id,
            rev,
            json!({ "carrier": "DHL", "tracking_number": "TRK-SHORT-REPL" }),
            9_101,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "short finalized replacement transfer must NOT promote fulfillment: {body}"
    );
    assert_eq!(body["error"]["reason"], json!("payment_not_final"));
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("reverted")
    );

    // 3. Now Paykit reports a finalized replacement transfer that satisfies all
    //    settlement rules (full required USDT amount + amount_matched = true).
    let full_replacement = "0x3333333333333333333333333333333333333333333333333333333333333333";
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": full_replacement,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 210,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "fulfillment.ship",
            &order_id,
            rev,
            json!({ "carrier": "DHL", "tracking_number": "TRK-FULL-REPL" }),
            9_102,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "full finalized replacement satisfying settlement rules promotes cleanly: {body}"
    );
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final")
    );
    let obs: Value =
        sqlx::query_scalar("SELECT paykit_observation FROM orders WHERE id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("updated observation");
    assert_eq!(obs["txid"], json!(full_replacement));
    assert_eq!(obs["replaced_txid"], json!(TX_HASH));
    let view_body = read_order(&f, &f.seller.token, &order_id).await;
    assert_eq!(
        view_body["paykit_observation"]["txid"],
        json!(full_replacement)
    );
    assert_eq!(
        view_body["paykit_observation"]["replaced_txid"],
        json!(TX_HASH)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_usdt_recheck_and_confirm_finality_honor_recorded_refund(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();

    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg(2, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, f.app.clock.now()).await;

    // Day 8: escalate stale USDT finality and operator records `refunded`.
    let day8 = f.app.clock.now() + Duration::days(8);
    poll_now(&f.app, day8).await;
    let refund_ref = "0x1010101010101010101010101010101010101010101010101010101010101010";
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&order_id),
        active.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        refund_ref,
        "ops@market",
        day8 + Duration::minutes(1),
    )
    .await
    .expect("resolve refunded"));

    // Original incoming transfer is still final on-chain: NEITHER live recheck
    // NOR confirm_usdt_finality may promote or release the refunded order.
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg(220, true, true, true)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    let day8_later = day8 + Duration::minutes(5);
    f.app.clock.set(day8_later);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8_later + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");
    let rev = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "fulfillment.ship",
            &order_id,
            rev,
            json!({ "carrier": "DHL", "tracking_number": "TRK-REFUNDED" }),
            9_111,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "live recheck must never release an order already resolved as refunded: {body}"
    );
    assert_eq!(body["error"]["reason"], json!("payment_not_final"));
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );

    let manual = marketplace_service::paykit_attempts::confirm_usdt_finality(
        &pool,
        uuid(&order_id),
        active.invoice,
        "should be refused after refund",
        "ops@market",
        day8_later,
    )
    .await
    .expect("confirm_usdt_finality runs");
    assert!(
        !manual,
        "confirm_usdt_finality must refuse an order whose finality review was resolved refunded"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_usdt_recheck_records_second_rail_btc_while_usdt_unresolved_and_preserves_prior_refund(
    pool: PgPool,
) {
    // Bind both orders up front while FX reference samples are fresh.
    let f = fixture(pool.clone(), Setup::both()).await;
    let active1 = active_order(&f).await;
    let order1 = active1.order.order_id.clone();
    let active2 = active_order(&f).await;
    let order2 = active2.order.order_id.clone();
    for (inv, dl) in [
        (active1.invoice, active1.deadline),
        (active2.invoice, active2.deadline),
    ] {
        f.paykit.set_marketplace_status(
            inv,
            status_body(
                inv,
                dl,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(usdt_leg(2, true, true, false)),
                    paid_asset: Some("USDT"),
                },
            ),
        );
    }
    poll_now(&f.app, f.app.clock.now()).await;

    // Part 1: USDT still unresolved (pending) + confirmed second-rail Bitcoin ->
    // fulfillment stays blocked, YET second-rail Bitcoin IS recorded durably.
    let day8 = f.app.clock.now() + Duration::days(8);
    f.app.clock.set(day8);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8 + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");
    f.paykit.set_marketplace_status(
        active1.invoice,
        status_body(
            active1.invoice,
            active1.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(2, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    let rev1 = facts(&pool, &order1).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "fulfillment.ship",
            &order1,
            rev1,
            json!({ "carrier": "DHL", "tracking_number": "TRK-UNRES-BTC" }),
            9_121,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("payment_not_final"));
    let second_rail_at: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT paykit_second_rail_at FROM orders WHERE id = $1::uuid")
            .bind(&order1)
            .fetch_one(&pool)
            .await
            .expect("second rail timestamp");
    assert!(
        second_rail_at.is_some(),
        "confirmed second-rail Bitcoin must be recorded even when USDT finality is still unresolved"
    );
    let queue1 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue1");
    assert_eq!(queue1.len(), 1);
    assert_eq!(queue1[0].order_id, uuid(&order1));
    assert_eq!(queue1[0].review_reason, "payment_settled");
    assert_eq!(
        queue1[0].observation.as_ref().expect("obs")["status"],
        json!("second_rail")
    );

    // Part 2: Order whose finality review was resolved `refunded` with refund
    // tx hash -> confirmed second-rail Bitcoin arrives -> opens second-rail
    // review while PRESERVING the prior refund decision in BOTH
    // `paykit_attempt_resolutions` and `observation.prior_resolution`, AND
    // still blocking finality promotion even if USDT is finalized.
    poll_now(&f.app, day8).await;
    let prior_refund_tx = "0x2020202020202020202020202020202020202020202020202020202020202020";
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&order2),
        active2.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        prior_refund_tx,
        "ops-alice",
        day8 + Duration::minutes(1),
    )
    .await
    .expect("resolve order2 refunded"));

    let day8_later = day8 + Duration::minutes(5);
    f.app.clock.set(day8_later);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8_later + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");
    f.paykit.set_marketplace_status(
        active2.invoice,
        status_body(
            active2.invoice,
            active2.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(4, true)),
                usdt: Some(usdt_leg(250, true, true, true)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    let rev2 = facts(&pool, &order2).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "fulfillment.ship",
            &order2,
            rev2,
            json!({ "carrier": "DHL", "tracking_number": "TRK-REF-REOPEN" }),
            9_122,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "refunded order stays blocked even when finalized USDT + second-rail BTC arrive: {body}"
    );
    assert_eq!(body["error"]["reason"], json!("payment_not_final"));

    let review2 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue2")
        .into_iter()
        .find(|row| row.order_id == uuid(&order2))
        .expect("second-rail review opened for order2");
    assert_eq!(review2.review_reason, "payment_settled");
    let obs2 = review2.observation.expect("obs2");
    assert_eq!(obs2["status"], json!("second_rail"));
    assert_eq!(obs2["prior_resolution"]["outcome"], json!("refunded"));
    assert_eq!(obs2["prior_resolution"]["note"], json!(prior_refund_tx));
    assert_eq!(obs2["prior_resolution"]["resolved_by"], json!("ops-alice"));

    let archived: (String, String, String) = sqlx::query_as(
        "SELECT action, note, operator FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&order2))
    .bind(active2.invoice)
    .fetch_one(&pool)
    .await
    .expect("archived prior refund decision");
    assert_eq!(
        archived,
        (
            "refunded".to_string(),
            prior_refund_tx.to_string(),
            "ops-alice".to_string()
        )
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn confirm_usdt_finality_persists_mandatory_note_even_without_open_review_row(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();

    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg(2, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, f.app.clock.now()).await;

    // Advance past day 7 WITHOUT running escalate_stale_usdt_finality so
    // `paykit_superseded_attempts` has 0 rows for this order.
    let day8 = f.app.clock.now() + Duration::days(8);
    let existing_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM paykit_superseded_attempts WHERE order_id = $1")
            .bind(uuid(&order_id))
            .fetch_one(&pool)
            .await
            .expect("count superseded");
    assert_eq!(existing_rows, 0);

    let note = "Verified Arbitrum finality directly at block 412990112";
    let confirmed = marketplace_service::paykit_attempts::confirm_usdt_finality(
        &pool,
        uuid(&order_id),
        active.invoice,
        note,
        "ops-bob",
        day8,
    )
    .await
    .expect("confirm_usdt_finality succeeds without prior review row");
    assert!(confirmed);
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final")
    );

    let persisted: (String, String, String, Option<String>) = sqlx::query_as(
        "SELECT action, note, operator, observation_status FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&order_id))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("persisted finality note");
    assert_eq!(
        persisted,
        (
            "finality_confirmed".to_string(),
            note.to_string(),
            "ops-bob".to_string(),
            Some("usdt_finality_pending".to_string()),
        )
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn resolve_needs_review_concurrent_with_usdt_finality_recheck_and_confirm_has_zero_deadlocks(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;

    // Helper: create a paid USDT order escalated past day 7 into `needs_review`.
    let make_escalated = |day8: DateTime<Utc>| {
        let f = &f;
        let pool = &pool;
        async move {
            let active = active_order(f).await;
            let oid = active.order.order_id.clone();
            f.paykit.set_marketplace_status(
                active.invoice,
                status_body(
                    active.invoice,
                    active.deadline,
                    StatusSpec {
                        payment_state: "confirmed",
                        bitcoin: None,
                        usdt: Some(usdt_leg(2, true, true, false)),
                        paid_asset: Some("USDT"),
                    },
                ),
            );
            poll_now(&f.app, f.app.clock.now()).await;
            let escalated = marketplace_service::workers::escalate_stale_usdt_finality(pool, day8)
                .await
                .expect("escalate stale usdt finality");
            assert!(escalated >= 1);
            (active, oid)
        }
    };

    let day8 = f.app.clock.now() + Duration::days(8);

    // Part A: Deterministic AB/BA lock-order test.
    // Connection A holds `orders FOR UPDATE` (exact lock state of
    // `recheck_stale_usdt_finality_once` / `confirm_usdt_finality` right before
    // locking `paykit_superseded_attempts`). `resolve_needs_review` on
    // connection B MUST block on `orders FOR KEY SHARE` BEFORE locking
    // `paykit_superseded_attempts`, so connection A acquires
    // `paykit_superseded_attempts FOR UPDATE` cleanly with zero `40P01`.
    let (active_det, oid_det) = make_escalated(day8).await;
    let oid_det_uuid = uuid(&oid_det);
    let mut tx_a = pool.begin().await.expect("begin tx A");
    let _: (i32,) = sqlx::query_as("SELECT 1 FROM orders WHERE id = $1 FOR UPDATE")
        .bind(oid_det_uuid)
        .fetch_one(&mut *tx_a)
        .await
        .expect("lock orders FOR UPDATE");

    let pool_b = pool.clone();
    let resolve_task = tokio::spawn(async move {
        marketplace_service::paykit_attempts::resolve_needs_review(
            &pool_b,
            oid_det_uuid,
            active_det.invoice,
            marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
            "0xdeadlock_refund_ref",
            "ops-alice",
            day8 + Duration::minutes(1),
        )
        .await
    });

    // Wait until resolve_task is blocked on the `orders FOR KEY SHARE` lock held by tx_a.
    let mut waiting = false;
    for _ in 0..100 {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND wait_event_type = 'Lock' \
               AND query LIKE '%FROM orders WHERE id = $1 FOR KEY SHARE%'",
        )
        .fetch_one(&pool)
        .await
        .expect("check pg_stat_activity");
        if count > 0 {
            waiting = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        waiting,
        "resolve_needs_review must acquire orders FOR KEY SHARE before locking paykit_superseded_attempts"
    );

    // Now connection A locks `paykit_superseded_attempts FOR UPDATE`. Without
    // the parent-before-child `orders FOR KEY SHARE` lock, PG aborts with 40P01.
    let state_a: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2 FOR UPDATE",
    )
    .bind(oid_det_uuid)
    .bind(active_det.invoice)
    .fetch_one(&mut *tx_a)
    .await
    .expect("connection A acquires paykit_superseded_attempts without 40P01 deadlock");
    assert_eq!(state_a, "needs_review");
    sqlx::query(
        "UPDATE paykit_superseded_attempts SET state = 'resolved', \
         resolution_outcome = 'dismissed', resolution_note = 'finalized first', \
         resolved_by = 'system', resolved_at = $3 \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(oid_det_uuid)
    .bind(active_det.invoice)
    .bind(day8 + Duration::seconds(30))
    .execute(&mut *tx_a)
    .await
    .expect("resolve superseded attempt in tx A");
    tx_a.commit().await.expect("commit tx A");

    let resolved_b = resolve_task
        .await
        .expect("resolve_task join")
        .expect("resolve_needs_review must not fail with 40P01");
    assert!(
        !resolved_b,
        "once tx A closed the review row, resolve_needs_review returns Ok(false) cleanly"
    );

    // Part B: Real concurrent multi-connection races across 6 fresh orders
    // (3 racing `resolve_needs_review(Refunded)` vs `recheck_stale_usdt_finality_once`,
    //  3 racing `resolve_needs_review(Refunded)` vs `confirm_usdt_finality`).
    for idx in 0..6usize {
        let (active, oid) = make_escalated(day8).await;
        let oid_uuid = uuid(&oid);
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(usdt_leg(220, true, true, true)),
                    paid_asset: Some("USDT"),
                },
            ),
        );
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let pool1 = pool.clone();
        let invoice = active.invoice;
        let race_now = day8 + Duration::minutes(2);
        let t_resolve = tokio::spawn(async move {
            b1.wait().await;
            marketplace_service::paykit_attempts::resolve_needs_review(
                &pool1,
                oid_uuid,
                invoice,
                marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
                &format!("0x{:064x}", 0x3000u64 + idx as u64),
                "ops-alice",
                race_now,
            )
            .await
        });
        let promoted: bool = if idx < 3 {
            let state = f.app.state.clone();
            let seller = f.seller.pubky.clone();
            let t_recheck = tokio::spawn(async move {
                b2.wait().await;
                marketplace_service::workers::recheck_stale_usdt_finality_once(
                    &state, oid_uuid, &seller, false, None, race_now,
                )
                .await
            });
            let (res_resolve, res_recheck) = tokio::join!(t_resolve, t_recheck);
            let resolved = res_resolve
                .expect("resolve join")
                .expect("resolve_needs_review must not deadlock against recheck");
            let recheck_rev = res_recheck
                .expect("recheck join")
                .expect("recheck_stale_usdt_finality_once must not deadlock against resolve");
            let did_promote = recheck_rev.is_some();
            assert_ne!(
                resolved, did_promote,
                "iter {idx}: resolve(refunded) and live recheck must serialize with strict mutual exclusion"
            );
            did_promote
        } else {
            let pool2 = pool.clone();
            let t_confirm = tokio::spawn(async move {
                b2.wait().await;
                marketplace_service::paykit_attempts::confirm_usdt_finality(
                    &pool2,
                    oid_uuid,
                    invoice,
                    &format!("Verified finality race {idx}"),
                    "ops-bob",
                    race_now,
                )
                .await
            });
            let (res_resolve, res_confirm) = tokio::join!(t_resolve, t_confirm);
            let resolved = res_resolve
                .expect("resolve join")
                .expect("resolve_needs_review must not deadlock against confirm_usdt_finality");
            let did_confirm = res_confirm
                .expect("confirm join")
                .expect("confirm_usdt_finality must not deadlock against resolve");
            assert_ne!(
                resolved, did_confirm,
                "iter {idx}: resolve(refunded) and confirm_usdt_finality must serialize with strict mutual exclusion"
            );
            did_confirm
        };
        let finality = facts(&pool, &oid).await.payment_finality;
        if promoted {
            assert_eq!(finality.as_deref(), Some("final"));
        } else {
            assert_ne!(finality.as_deref(), Some("final"));
        }
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn escalate_stale_detected_expired_orders_waits_for_final_post_cutoff_poll_across_batch_boundary(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;

    // Create 26 expired `detected` orders (1 more than PAYKIT_VERIFY_BATCH_SIZE = 25).
    // Orders 0..25 have paykit_last_checked_at = NULL (claimed first by
    // `ORDER BY paykit_last_checked_at ASC NULLS FIRST LIMIT 25`); order 25
    // (the 26th) has paykit_last_checked_at = day 13 so it misses Pass 1.
    let mut orders = Vec::with_capacity(26);
    for _ in 0..26 {
        orders.push(active_order(&f).await);
    }
    let max_expired_at: DateTime<Utc> =
        sqlx::query_scalar("SELECT MAX(paykit_expires_at) FROM orders")
            .fetch_one(&pool)
            .await
            .expect("max paykit_expires_at");
    let day13 = max_expired_at + Duration::days(13);
    let day15 = max_expired_at + Duration::days(15);

    for (idx, active) in orders.iter().enumerate() {
        sqlx::query("UPDATE payments SET state = 'expired' WHERE order_id = $1::uuid")
            .bind(&active.order.order_id)
            .execute(&pool)
            .await
            .expect("expire payment");
        let checked_at = if idx < 25 { None } else { Some(day13) };
        sqlx::query(
            "UPDATE orders SET paykit_request_state = 'detected', \
             paykit_last_checked_at = $2 \
             WHERE id = $1::uuid",
        )
        .bind(&active.order.order_id)
        .bind(checked_at)
        .execute(&pool)
        .await
        .expect("mark detected");
    }

    // 1. Direct escalation call BEFORE any post-14-day poll runs MUST escalate 0
    //    orders because none have `paykit_last_checked_at >= cutoff`.
    let premature =
        marketplace_service::workers::escalate_stale_detected_expired_orders(&pool, day15)
            .await
            .expect("direct escalate");
    assert_eq!(
        premature, 0,
        "unchecked post-cutoff expired detected orders must not escalate before their final poll"
    );

    // 2. Order 26 (index 25) confirmed late during downtime; orders 0..25 stay detected.
    let late_order = &orders[25];
    f.paykit.set_marketplace_status(
        late_order.invoice,
        status_body(
            late_order.invoice,
            late_order.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );

    // Pass 1 claims orders 0..25 (LIMIT 25), checks them, and escalates ONLY those 25.
    poll_now(&f.app, day15).await;
    let queue_pass1 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after pass 1");
    assert_eq!(
        queue_pass1.len(),
        25,
        "pass 1 must escalate only the 25 orders whose final post-cutoff poll already ran"
    );
    assert!(
        queue_pass1
            .iter()
            .all(|row| row.order_id != uuid(&late_order.order.order_id)),
        "unchecked 26th order must NOT be escalated to expired_detected_unconfirmed before its poll"
    );

    // Pass 2 claims order 26, observes its late confirmation, and routes it to
    // `payments.state = 'manual_review'` with ZERO orphaned `paykit_superseded_attempts` row.
    poll_now(&f.app, day15 + Duration::seconds(5)).await;
    let late_payment_state: String =
        sqlx::query_scalar("SELECT state FROM payments WHERE order_id = $1::uuid")
            .bind(&late_order.order.order_id)
            .fetch_one(&pool)
            .await
            .expect("late payment state");
    assert_eq!(late_payment_state, "manual_review");
    let orphaned_superseded: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_superseded_attempts WHERE order_id = $1::uuid",
    )
    .bind(&late_order.order.order_id)
    .fetch_one(&pool)
    .await
    .expect("count orphaned superseded rows");
    assert_eq!(
        orphaned_superseded, 0,
        "late-confirmed 26th order must not also carry a contradictory expired_detected_unconfirmed row"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn unfinalized_short_replacement_usdt_does_not_flip_reverted_to_pending_or_reset_clock(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let day0 = f.app.clock.now();
    let day1 = day0 + Duration::days(1);
    let day5 = day0 + Duration::days(5);
    let day8 = day0 + Duration::days(8);

    // 1. Settle on original USDT transfer (pending) on day 0, then reorg away on day 1.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, day0).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );

    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, day1).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("reverted")
    );
    let reverted_at: DateTime<Utc> =
        sqlx::query_scalar("SELECT payment_finality_at FROM orders WHERE id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("reverted payment_finality_at");

    // 2. Day 5: Paykit reports an UNFINALIZED short replacement transfer.
    //    Must NOT flip 'reverted' back to 'pending' or reset `payment_finality_at`.
    let short_replacement = "0x3333333333333333333333333333333333333333333333333333333333333333";
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": short_replacement,
                    "observed_amount": (TOTAL_USDT_UNITS - 5_000_000).to_string(),
                    "confirmations": 2,
                    "amount_matched": false,
                    "paid_on_time": false,
                    "finalized": false,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, day5).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("reverted"),
        "short unfinalized replacement must not flip reverted back to pending"
    );
    let after_short: DateTime<Utc> =
        sqlx::query_scalar("SELECT payment_finality_at FROM orders WHERE id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("payment_finality_at after short replacement");
    assert_eq!(
        after_short, reverted_at,
        "short unfinalized replacement must not reset the 7-day escalation clock"
    );

    // 3. Day 8 (7 days after day 1, only 3 days after day 5): escalation fires
    //    immediately on the original `reverted_at` clock.
    poll_now(&f.app, day8).await;
    let queue = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue");
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].order_id, uuid(&order_id));
    assert_eq!(
        queue[0].observation.as_ref().expect("observation")["status"],
        json!("usdt_finality_reverted")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn malformed_and_zero_usdt_tx_hash_never_promotes_finality_or_releases_fulfillment(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();

    // 1. Settle on valid original USDT transfer TX_HASH (pending finality).
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, f.app.clock.now()).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );

    // 2. Background settlement poll (`apply_settled_status`) receives malformed
    //    `"0x"` and all-zero sentinel hashes with finalized=true, amount_matched=true,
    //    and exact TOTAL_USDT_UNITS: finality MUST stay pending.
    let zero_hash = "0x0000000000000000000000000000000000000000000000000000000000000000";
    for (idx, bad_hash) in ["0x", "0xdeadbeef", zero_hash].into_iter().enumerate() {
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(
                active.invoice,
                active.deadline,
                json!({
                    "tx_hash": bad_hash,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 220,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                }),
            ),
        );
        poll_now(
            &f.app,
            f.app.clock.now() + Duration::minutes(10 * (idx as i64 + 1)),
        )
        .await;
        assert_eq!(
            facts(&pool, &order_id).await.payment_finality.as_deref(),
            Some("pending"),
            "background settlement must reject malformed/placeholder tx_hash {bad_hash:?}"
        );
    }

    // 3. Past day 7, stale participant live recheck (`fulfillment.ship`) with
    //    `"0x"` or all-zero hash MUST keep finality pending and block shipping.
    let day8 = f.app.clock.now() + Duration::days(8);
    f.app.clock.set(day8);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8 + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");
    for (idx, bad_hash) in ["0x", zero_hash].into_iter().enumerate() {
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(
                active.invoice,
                active.deadline,
                json!({
                    "tx_hash": bad_hash,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 220,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                }),
            ),
        );
        let rev = facts(&pool, &order_id).await.revision;
        let (status, body) = execute(
            &f.app,
            &f.seller.token,
            &order_command(
                "fulfillment.ship",
                &order_id,
                rev,
                json!({ "carrier": "DHL", "tracking_number": format!("TRK-BAD-{idx}") }),
                9_300 + idx as u64,
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::CONFLICT,
            "stale recheck must reject malformed/placeholder tx_hash {bad_hash:?}: {body}"
        );
        assert_eq!(body["error"]["reason"], json!("payment_not_final"));
        assert_eq!(
            facts(&pool, &order_id).await.payment_finality.as_deref(),
            Some("pending")
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn mixed_version_pre_0115_refund_and_second_rail_reopen_still_blocks_finality_promotion(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();

    // 1. Settle pending USDT and escalate past day 7 into `usdt_finality_pending`.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, f.app.clock.now()).await;
    let day8 = f.app.clock.now() + Duration::days(8);
    let escalated = marketplace_service::workers::escalate_stale_usdt_finality(&pool, day8)
        .await
        .expect("escalate");
    assert_eq!(escalated, 1);

    // 2. Simulate an OLD pre-0115 binary resolving the row as `refunded` (direct
    //    UPDATE on `paykit_superseded_attempts` without calling `record_attempt_resolution`),
    //    followed by an OLD pre-0115 worker executing old `flag_second_rail`
    //    (reopening as `payment_settled` / `second_rail` and clearing all resolution_* columns).
    sqlx::query(
        "UPDATE paykit_superseded_attempts SET state = 'resolved', \
         resolution_outcome = 'refunded', resolution_note = '0xlegacy_refund_tx', \
         resolved_by = 'ops-legacy', resolved_at = $3 \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&order_id))
    .bind(active.invoice)
    .bind(day8 + Duration::minutes(1))
    .execute(&pool)
    .await
    .expect("pre-0115 resolve");

    sqlx::query(
        "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
         review_reason = 'payment_settled', \
         observation = '{\"status\":\"second_rail\"}'::jsonb, \
         resolution_outcome = NULL, resolution_note = NULL, \
         resolved_by = NULL, resolved_at = NULL \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&order_id))
    .bind(active.invoice)
    .execute(&pool)
    .await
    .expect("pre-0115 reopen clearing resolution fields");

    // 3. New binary: Paykit reports finalized USDT, yet BOTH live recheck
    //    (`fulfillment.ship`) AND `confirm_usdt_finality` MUST refuse promotion
    //    because migration 0115's trigger captured the pre-0115 refund durably.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    let day8_ship = day8 + Duration::minutes(5);
    f.app.clock.set(day8_ship);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8_ship + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");
    let rev = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "fulfillment.ship",
            &order_id,
            rev,
            json!({ "carrier": "DHL", "tracking_number": "TRK-MIXED-REFUND" }),
            9_320,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "mixed-version refunded order must stay blocked on live recheck: {body}"
    );
    assert_eq!(body["error"]["reason"], json!("payment_not_final"));

    let manual = marketplace_service::paykit_attempts::confirm_usdt_finality(
        &pool,
        uuid(&order_id),
        active.invoice,
        "Attempting manual confirm after pre-0115 refund + reopen",
        "ops-new",
        day8_ship,
    )
    .await
    .expect("confirm_usdt_finality runs");
    assert!(
        !manual,
        "confirm_usdt_finality must also refuse after pre-0115 refund + reopen"
    );
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn two_workers_14_day_escalation_waits_for_gated_final_poll_and_concurrent_escalations_are_fenced(
    pool: PgPool,
) {
    // Part A: Worker A claims the post-14-day final check and pauses inside Paykit HTTP
    // (which will return Confirmed). While Worker A is in flight, Worker B runs
    // `verify_due_paykit_payments` AND `escalate_stale_detected_expired_orders` and MUST NOT
    // prematurely escalate the order into `expired_detected_unconfirmed`.
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let expired_at: DateTime<Utc> =
        sqlx::query_scalar("SELECT paykit_expires_at FROM orders WHERE id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("paykit_expires_at");
    let day15 = expired_at + Duration::days(15);
    sqlx::query("UPDATE payments SET state = 'expired' WHERE order_id = $1::uuid")
        .bind(&order_id)
        .execute(&pool)
        .await
        .expect("expire payment");
    sqlx::query(
        "UPDATE orders SET paykit_request_state = 'detected', \
         paykit_last_checked_at = NULL, paykit_last_check_completed_at = NULL \
         WHERE id = $1::uuid",
    )
    .bind(&order_id)
    .execute(&pool)
    .await
    .expect("mark detected");

    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    let prior_calls = f
        .paykit
        .calls()
        .iter()
        .filter(|call| {
            call.path == "/marketplace/payment-requests/status"
                && call.body["invoice_id"] == json!(active.invoice)
        })
        .count();
    let gate = f.paykit.hold_marketplace_status(active.invoice);
    let state_a = f.app.state.clone();
    let worker_a = tokio::spawn(async move {
        let paykit = state_a
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref())
            .expect("paykit client");
        marketplace_service::workers::verify_due_paykit_payments(&state_a, paykit, day15).await
    });

    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        f.paykit
            .wait_for_marketplace_status_requests(active.invoice, prior_calls + 1),
    )
    .await
    .expect("worker A reached gated paykit status");

    // Verify Worker A stamped `paykit_last_checked_at` (claim) but NOT
    // `paykit_last_check_completed_at` yet.
    let (claimed_at, completed_at): (Option<DateTime<Utc>>, Option<DateTime<Utc>>) =
        sqlx::query_as(
            "SELECT paykit_last_checked_at, paykit_last_check_completed_at \
         FROM orders WHERE id = $1::uuid",
        )
        .bind(&order_id)
        .fetch_one(&pool)
        .await
        .expect("check timestamps");
    assert!(claimed_at.is_some());
    assert!(completed_at.is_none());

    // Worker B runs while Worker A is still in flight: MUST NOT escalate!
    let escalated_b =
        marketplace_service::workers::escalate_stale_detected_expired_orders(&pool, day15)
            .await
            .expect("worker B escalate");
    assert_eq!(
        escalated_b, 0,
        "parallel worker must not escalate while Worker A's final poll is still in flight"
    );
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty()
    );

    // Release Worker A: late confirmation routes cleanly to `payments.state = 'manual_review'`
    // with ZERO contradictory `paykit_superseded_attempts` row.
    gate.wait().await;
    worker_a.await.expect("worker A join").expect("worker A ok");
    let payment_state: String =
        sqlx::query_scalar("SELECT state FROM payments WHERE order_id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("payment state");
    assert_eq!(payment_state, "manual_review");
    let superseded_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_superseded_attempts WHERE order_id = $1::uuid",
    )
    .bind(&order_id)
    .fetch_one(&pool)
    .await
    .expect("count superseded");
    assert_eq!(
        superseded_count, 0,
        "confirmed late payment must never also carry an expired_detected_unconfirmed row"
    );

    // Part B: Two parallel workers run `escalate_stale_detected_expired_orders`
    // simultaneously on a completed unconfirmed post-cutoff order: exactly 1 wins
    // and ZERO spurious `expired_detected_paykit_escalation_not_recorded` alerts fire.
    let active2 = active_order(&f).await;
    let oid2 = active2.order.order_id.clone();
    let exp2: DateTime<Utc> =
        sqlx::query_scalar("SELECT paykit_expires_at FROM orders WHERE id = $1::uuid")
            .bind(&oid2)
            .fetch_one(&pool)
            .await
            .expect("exp2");
    let day15_2 = exp2 + Duration::days(15);
    sqlx::query("UPDATE payments SET state = 'expired' WHERE order_id = $1::uuid")
        .bind(&oid2)
        .execute(&pool)
        .await
        .expect("expire 2");
    sqlx::query(
        "UPDATE orders SET paykit_request_state = 'detected', \
         paykit_last_checked_at = $2, paykit_last_check_completed_at = $2 \
         WHERE id = $1::uuid",
    )
    .bind(&oid2)
    .bind(day15_2)
    .execute(&pool)
    .await
    .expect("mark completed detected 2");

    let (logs, _guard) = LogBuffer::capture();
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let b1 = barrier.clone();
    let b2 = barrier.clone();
    let p1 = pool.clone();
    let p2 = pool.clone();
    let t1 = tokio::spawn(async move {
        b1.wait().await;
        marketplace_service::workers::escalate_stale_detected_expired_orders(&p1, day15_2).await
    });
    let t2 = tokio::spawn(async move {
        b2.wait().await;
        marketplace_service::workers::escalate_stale_detected_expired_orders(&p2, day15_2).await
    });
    let (r1, r2) = tokio::join!(t1, t2);
    let c1 = r1.expect("join 1").expect("escalate 1");
    let c2 = r2.expect("join 2").expect("escalate 2");
    assert_eq!(c1 + c2, 1, "exactly one overlapping escalator must win");
    let text = logs.text();
    assert!(
        !text.contains("expired_detected_paykit_escalation_not_recorded"),
        "overlapping escalations must not emit spurious escalation_not_recorded alerts: {text}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn initial_usdt_settlement_and_seller_window_reject_malformed_and_zero_tx_hash(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let zero_hash = "0x0000000000000000000000000000000000000000000000000000000000000000";

    // 1. First-settlement path: Paykit reports finalized=true USDT with "0x"
    //    or all-zero hash. Status ingestion (`multi_asset_echo`) rejects both
    //    fail-closed so payment stays `awaiting_entitlement`, `payment_finality`
    //    stays NULL, and order stays `pending_payment` (cannot ship or push).
    let active1 = active_order(&f).await;
    let oid1 = active1.order.order_id.clone();
    for (idx, bad_hash) in ["0x", zero_hash].into_iter().enumerate() {
        f.paykit.set_marketplace_status(
            active1.invoice,
            usdt_status(
                active1.invoice,
                active1.deadline,
                json!({
                    "tx_hash": bad_hash,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 220,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                }),
            ),
        );
        assert_eq!(
            poll_now(&f.app, at(idx as i64 + 1)).await,
            0,
            "first settlement with malformed/zero hash {bad_hash:?} must fail closed"
        );
        assert_eq!(payment_row(&pool, &oid1).await.0, "awaiting_entitlement");
        let stored = facts(&pool, &oid1).await;
        assert_eq!(stored.state, "pending_payment");
        assert_eq!(stored.payment_finality, None);
    }

    // 2. Seller-window refresh (`awaiting_seller_confirmation`, PAYMENT_CONFIRMATION=seller):
    //    Enter seller window on a valid pending USDT transfer, then receive "0x"
    //    or all-zero finalized=true USDT on refresh. Finality must stay `pending`,
    //    shipping stays blocked, and connector pushes cannot claim the order.
    let active2 = active_order(&f).await;
    let oid2 = active2.order.order_id.clone();
    sqlx::query("UPDATE orders SET payment_confirmation = 'seller' WHERE id = $1::uuid")
        .bind(&oid2)
        .execute(&pool)
        .await
        .expect("set seller confirmation");
    f.paykit.set_marketplace_status(
        active2.invoice,
        usdt_status(
            active2.invoice,
            active2.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(4)).await;
    let stored2 = facts(&pool, &oid2).await;
    assert_eq!(
        stored2.paykit_request_state.as_deref(),
        Some("awaiting_seller_confirmation")
    );
    assert_eq!(stored2.payment_finality.as_deref(), Some("pending"));

    for (idx, bad_hash) in ["0x", zero_hash].into_iter().enumerate() {
        f.paykit.set_marketplace_status(
            active2.invoice,
            usdt_status(
                active2.invoice,
                active2.deadline,
                json!({
                    "tx_hash": bad_hash,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 220,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                }),
            ),
        );
        poll_now(&f.app, at(5 + idx as i64)).await;
        assert_eq!(
            facts(&pool, &oid2).await.payment_finality.as_deref(),
            Some("pending"),
            "seller-window refresh must never promote malformed/zero tx_hash {bad_hash:?}"
        );
    }

    // Confirm via seller tap -> order is paid, finality is STILL pending ->
    // fulfillment.ship MUST refuse with `payment_not_final`.
    let (confirm_status, confirm_body) =
        common::paykit_review::confirm_call(&f.app, &f.seller.token, &oid2, &json!({})).await;
    assert_eq!(
        confirm_status,
        StatusCode::OK,
        "seller confirm: {confirm_body}"
    );
    let rev2 = facts(&pool, &oid2).await.revision;
    let (ship_status, ship_body) =
        execute(&f.app, &f.seller.token, &ship(&oid2, rev2, 9_401)).await;
    assert_eq!(ship_status, StatusCode::CONFLICT, "{ship_body}");
    assert_eq!(ship_body["error"]["reason"], json!("payment_not_final"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn unknown_dual_rail_blocks_paid_resolution_shipping_and_connector_push(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();

    // Both rails hold money without a named `paid_asset`: enters manual_review
    // with `payment_asset = NULL`, `payment_finality = NULL`, `paykit_second_rail_at != NULL`.
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, false)),
                usdt: Some(usdt_leg(1, false, false, false)),
                paid_asset: None,
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_asset, None);
    assert_eq!(stored.payment_finality, None);
    assert!(stored.paykit_second_rail_at.is_some());

    // 1. Resolving `paid_rail_unknown` as `paid` MUST be refused (fail closed).
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid", "reason": "attempting to fulfill unknown rail" }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("refund_rail_unknown"));
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");

    // 2. Defense-in-depth: even if an order were already in `state = 'paid'`
    //    with `paykit_second_rail_at IS NOT NULL AND payment_asset IS NULL AND
    //    payment_finality IS NULL`, BOTH `fulfillment.ship` AND connector push
    //    claiming/building MUST fail closed!
    sqlx::query("UPDATE orders SET state = 'paid' WHERE id = $1::uuid")
        .bind(&order_id)
        .execute(&pool)
        .await
        .expect("force paid state for defense-in-depth check");
    let rev = facts(&pool, &order_id).await.revision;
    let (ship_status, ship_body) =
        execute(&f.app, &f.seller.token, &ship(&order_id, rev, 9_410)).await;
    assert_eq!(ship_status, StatusCode::CONFLICT, "{ship_body}");
    assert_eq!(ship_body["error"]["reason"], json!("payment_not_final"));

    // Enqueue a connector push row for this unknown-rail order: `claim_due_pushes`
    // must NOT claim it, and `order_push::build_push` must withhold with PAYMENT_NOT_FINAL.
    let conn_id = Uuid::new_v4();
    let now = f.app.clock.now();
    sqlx::query(
        "INSERT INTO connector_connections \
         (id, seller_pubky, provider, shop, status, connected_at, created_at, updated_at) \
         VALUES ($1, $2, 'shopify', 'dual-rail.myshopify.com', 'connected', $3, $3, $3)",
    )
    .bind(conn_id)
    .bind(&f.seller.pubky)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed connection");
    sqlx::query(
        "INSERT INTO connector_order_push \
         (id, connection_id, seller_pubky, pubky_order_id, provider, state, attempts, \
          next_attempt_at, created_at, updated_at) \
         VALUES ($1, $2, $3, $4::uuid, 'shopify', 'pending', 0, $5, $5, $5)",
    )
    .bind(Uuid::new_v4())
    .bind(conn_id)
    .bind(&f.seller.pubky)
    .bind(&order_id)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed push");

    let claimed = marketplace_service::connectors::ledger::claim_due_pushes(
        &pool,
        now,
        std::time::Duration::from_secs(60),
        &["shopify".to_string()],
        10,
    )
    .await
    .expect("claim_due_pushes");
    assert!(
        claimed.is_empty(),
        "claim_due_pushes must never claim an unknown dual-rail order with NULL finality"
    );

    let conn = marketplace_service::connectors::store::get(&pool, conn_id)
        .await
        .expect("get conn")
        .expect("conn row");
    let snap = marketplace_service::connectors::order_push::load_order(&pool, uuid(&order_id))
        .await
        .expect("load snap")
        .expect("snap");
    let keys = marketplace_service::connectors::keys::ConnectorKeys::from_hex(
        "1111111111111111111111111111111111111111111111111111111111111111",
        None,
    )
    .expect("keys");
    let built =
        marketplace_service::connectors::order_push::build_push(&pool, &keys, &conn, &snap, now)
            .await
            .expect("build_push");
    let withheld = built.expect_err("build_push must withhold unknown dual-rail order");
    assert_eq!(
        withheld.reason,
        marketplace_service::connectors::ledger::reason::PAYMENT_NOT_FINAL
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn background_settled_poll_closes_open_usdt_finality_review_and_resolve_refuses_refund_once_final(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;

    // Part A: Background settled poll (`apply_settled_status`) promotes pending
    // USDT to `final` and closes any matching open `usdt_finality_*` review in
    // the same transaction so an operator cannot later resolve it as refunded.
    let active1 = active_order(&f).await;
    let oid1 = active1.order.order_id.clone();
    let day0 = f.app.clock.now();
    f.paykit.set_marketplace_status(
        active1.invoice,
        usdt_status(
            active1.invoice,
            active1.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, day0).await;
    assert_eq!(
        facts(&pool, &oid1).await.payment_finality.as_deref(),
        Some("pending")
    );
    // Escalate at day 8 to create the open `usdt_finality_pending` review row,
    // then move `payment_finality_at` forward slightly so a previously claimed
    // background poll runs `apply_settled_status` with finalized USDT.
    let day8 = day0 + Duration::days(8);
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(&pool, day8)
            .await
            .expect("escalate"),
        1
    );
    assert_eq!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .len(),
        1
    );
    sqlx::query("UPDATE orders SET payment_finality_at = $2 WHERE id = $1::uuid")
        .bind(&oid1)
        .bind(day8 - Duration::days(1))
        .execute(&pool)
        .await
        .expect("keep inside settled poll claim window");
    f.paykit.set_marketplace_status(
        active1.invoice,
        usdt_status(
            active1.invoice,
            active1.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, day8 + Duration::minutes(10)).await;
    assert_eq!(
        facts(&pool, &oid1).await.payment_finality.as_deref(),
        Some("final")
    );
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue after background promotion")
            .is_empty(),
        "apply_settled_status must close matching open usdt_finality_* review on promotion"
    );

    // Part B: Even if an open `usdt_finality_pending` row exists on an order
    // whose `payment_finality` is already `final`, `resolve_needs_review` MUST
    // refuse `ReviewOutcome::Refunded` under the parent `orders FOR KEY SHARE` lock.
    let active2 = active_order(&f).await;
    let oid2 = active2.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active2.invoice,
        usdt_status(
            active2.invoice,
            active2.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, day0).await;
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(&pool, day8)
            .await
            .expect("escalate 2"),
        1
    );
    sqlx::query(
        "UPDATE orders SET payment_finality = 'final', \
         payment_finality_fence = payment_finality_fence + 1 WHERE id = $1::uuid",
    )
    .bind(&oid2)
    .execute(&pool)
    .await
    .expect("mark final without closing review");

    let err = marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid2),
        active2.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        "0xcontradictory_refund_ref",
        "ops-alice",
        day8 + Duration::minutes(15),
    )
    .await
    .expect_err("resolve_needs_review must refuse Refunded once order payment_finality is final");
    assert!(
        err.to_string().contains("already final"),
        "unexpected error: {err}"
    );
    let refunded_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND action = 'refunded'",
    )
    .bind(uuid(&oid2))
    .fetch_one(&pool)
    .await
    .expect("count refunded");
    assert_eq!(refunded_count, 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn expired_detected_order_with_existing_watching_attempt_still_escalates_past_14_days(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let expired_at: DateTime<Utc> =
        sqlx::query_scalar("SELECT paykit_expires_at FROM orders WHERE id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("paykit_expires_at");
    let day15 = expired_at + Duration::days(15);

    // Seed an existing `watching` row in `paykit_superseded_attempts` for the
    // order's CURRENT invoice (exact state produced when a voided preparing
    // request was later retracked live via `track_invoice_live_after_void`).
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, reference, paykit_api, payment_reference, \
          operation_id, payment_window_seconds, asset, total_sats, expires_at, \
          released_at, state) \
         SELECT id, paykit_invoice_id, paykit_request_reference, paykit_api, \
                paykit_payment_reference, paykit_operation_id, \
                paykit_payment_window_seconds, paykit_asset, paykit_total_sats, \
                paykit_expires_at, $2, 'watching' \
         FROM orders WHERE id = $1",
    )
    .bind(uuid(&order_id))
    .bind(f.app.clock.now())
    .execute(&pool)
    .await
    .expect("seed watching row");
    let initial_state: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&order_id))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("watching row");
    assert_eq!(initial_state, "watching");

    // Invoice reaches `detected`, expires, and completes its post-cutoff check.
    sqlx::query("UPDATE payments SET state = 'expired' WHERE order_id = $1::uuid")
        .bind(&order_id)
        .execute(&pool)
        .await
        .expect("expire payment");
    sqlx::query(
        "UPDATE orders SET paykit_request_state = 'detected', \
         paykit_last_checked_at = $2, paykit_last_check_completed_at = $2 \
         WHERE id = $1::uuid",
    )
    .bind(&order_id)
    .bind(day15)
    .execute(&pool)
    .await
    .expect("mark detected checked at day 15");

    let escalated1 =
        marketplace_service::workers::escalate_stale_detected_expired_orders(&pool, day15)
            .await
            .expect("escalate existing watching row");
    assert_eq!(
        escalated1, 1,
        "existing watching row for current invoice must transition to needs_review on day-14 handoff"
    );
    let queue = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue");
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].order_id, uuid(&order_id));
    assert_eq!(queue[0].review_reason, "detected_unconfirmed");
    assert_eq!(
        queue[0].observation.as_ref().expect("obs")["status"],
        json!("expired_detected_unconfirmed")
    );

    // Second pass is idempotent (0 rows escalated).
    let escalated2 =
        marketplace_service::workers::escalate_stale_detected_expired_orders(&pool, day15)
            .await
            .expect("second pass idempotent");
    assert_eq!(escalated2, 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn manual_review_refund_rejects_all_zero_hashes_for_usdt_and_bitcoin(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;

    // 1. USDT manual review: ZERO_TRANSACTION_HASH must be rejected.
    let active_usdt = active_order(&f).await;
    let oid_usdt = active_usdt.order.order_id.clone();
    let mut short_leg = usdt_leg(2, false, true, false);
    short_leg["observed_amount"] = json!((TOTAL_USDT_UNITS - 1_000_000).to_string());
    f.paykit.set_marketplace_status(
        active_usdt.invoice,
        status_body(
            active_usdt.invoice,
            active_usdt.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(short_leg),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(payment_row(&pool, &oid_usdt).await.0, "manual_review");

    let (status_u, body_u) = resolve_call(
        &f.app,
        &f.seller.token,
        &oid_usdt,
        Some(Uuid::new_v4()),
        &json!({
            "outcome": "refunded",
            "external_refund_reference": marketplace_service::refund_destination::ZERO_TRANSACTION_HASH
        }),
    )
    .await;
    assert_eq!(status_u, StatusCode::UNPROCESSABLE_ENTITY, "{body_u}");
    assert_eq!(body_u["error"]["reason"], json!("invalid_refund_reference"));

    // 2. Bitcoin manual review: bare 64-zero txid must be rejected.
    let active_btc = active_order(&f).await;
    let oid_btc = active_btc.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active_btc.invoice,
        status_body(
            active_btc.invoice,
            active_btc.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, false)),
                usdt: None,
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(2)).await;
    assert_eq!(payment_row(&pool, &oid_btc).await.0, "manual_review");

    let (status_b, body_b) = resolve_call(
        &f.app,
        &f.seller.token,
        &oid_btc,
        Some(Uuid::new_v4()),
        &json!({
            "outcome": "refunded",
            "external_refund_reference": marketplace_service::refund_destination::ZERO_BARE_TRANSACTION_HASH
        }),
    )
    .await;
    assert_eq!(status_b, StatusCode::UNPROCESSABLE_ENTITY, "{body_b}");
    assert_eq!(body_b["error"]["reason"], json!("invalid_refund_reference"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_replacement_settlement_updates_paid_amount_and_refund_caps_for_usd_and_non_usd_orders(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;

    // === Part A: USD-priced order ($137.00 -> offered 137_000_000 USDT units) ===
    // 1. Overpaid tx A (150_000_000 units, amount_matched=false, pending finality)
    //    records payment_amount_minor=150_000_000 and enters manual_review.
    let active_usd = active_order(&f).await;
    let oid_usd = active_usd.order.order_id.clone();
    let overpaid_units: u64 = TOTAL_USDT_UNITS + 13_000_000; // 150_000_000
    let mut overpaid_leg = usdt_leg(2, false, true, false);
    overpaid_leg["observed_amount"] = json!(overpaid_units.to_string());
    f.paykit.set_marketplace_status(
        active_usd.invoice,
        status_body(
            active_usd.invoice,
            active_usd.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(overpaid_leg),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(payment_row(&pool, &oid_usd).await.0, "manual_review");

    // 2. Seller resolves amount-mismatch review as `paid` (finality stays pending).
    let (res_status, res_body) = resolve_call(
        &f.app,
        &f.seller.token,
        &oid_usd,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid", "reason": "accepted overpayment" }),
    )
    .await;
    assert_eq!(res_status, StatusCode::OK, "resolve paid: {res_body}");
    let (pre_order_amt, pre_pay_amt): (Option<i64>, i64) = sqlx::query_as(
        "SELECT o.payment_amount_minor, p.amount_minor \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
    )
    .bind(&oid_usd)
    .fetch_one(&pool)
    .await
    .expect("pre replacement amounts");
    assert_eq!(pre_order_amt, Some(overpaid_units as i64));
    assert_eq!(pre_pay_amt, overpaid_units as i64);

    // 3. Tx A authoritatively disappears in a reorg (`payment_finality = 'reverted'`),
    //    then Paykit reports finalized exact replacement tx B carrying TOTAL_USDT_UNITS (137_000_000).
    f.paykit.set_marketplace_status(
        active_usd.invoice,
        nothing_observed(active_usd.invoice, active_usd.deadline),
    );
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        facts(&pool, &oid_usd).await.payment_finality.as_deref(),
        Some("reverted")
    );
    let tx_b = "0x4444444444444444444444444444444444444444444444444444444444444444";
    f.paykit.set_marketplace_status(
        active_usd.invoice,
        usdt_status(
            active_usd.invoice,
            active_usd.deadline,
            json!({
                "tx_hash": tx_b,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(3)).await;

    let (post_order_amt, post_pay_amt, post_finality): (Option<i64>, i64, Option<String>) =
        sqlx::query_as(
            "SELECT o.payment_amount_minor, p.amount_minor, o.payment_finality \
             FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
        )
        .bind(&oid_usd)
        .fetch_one(&pool)
        .await
        .expect("post replacement amounts");
    assert_eq!(post_finality.as_deref(), Some("final"));
    assert_eq!(
        post_order_amt,
        Some(TOTAL_USDT_UNITS as i64),
        "orders.payment_amount_minor must update to the finalized replacement amount"
    );
    assert_eq!(
        post_pay_amt, TOTAL_USDT_UNITS as i64,
        "payments.amount_minor must update to the finalized replacement amount"
    );
    let v_usd_body = read_order(&f, &f.seller.token, &oid_usd).await;
    assert_eq!(v_usd_body["paykit_observation"]["txid"], json!(tx_b));
    assert_eq!(
        v_usd_body["paykit_observation"]["replaced_txid"],
        json!(TX_HASH)
    );

    // 4. Refund cap must reflect tx B (13_700 cents), NOT stale overpaid tx A (15_000 cents)!
    let (addr_status, addr_body) = confirm_refund_address(&f, &oid_usd, 9_601).await;
    assert_eq!(addr_status, StatusCode::OK, "confirm addr: {addr_body}");
    sqlx::query(
        "UPDATE orders SET state = 'cancelled', revision = revision + 1 WHERE id = $1::uuid",
    )
    .bind(&oid_usd)
    .execute(&pool)
    .await
    .expect("cancel usd order");
    let rev = facts(&pool, &oid_usd).await.revision;
    let refund_tx = "0x5555555555555555555555555555555555555555555555555555555555555555";
    let (over_status, over_body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            &oid_usd,
            rev,
            json!({ "amount_minor": 15_000, "transaction_id": refund_tx }),
            9_602,
        ),
    )
    .await;
    assert_eq!(
        over_status,
        StatusCode::CONFLICT,
        "refund above replacement tx B (13700 cents) must be refused: {over_body}"
    );
    assert_eq!(over_body["error"]["code"], json!("INVALID_STATE"));
    let (ok_status, ok_body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            &oid_usd,
            rev,
            json!({ "amount_minor": 13_700, "transaction_id": refund_tx }),
            9_603,
        ),
    )
    .await;
    assert_eq!(
        ok_status,
        StatusCode::OK,
        "exact replacement refund (13700 cents) must succeed: {ok_body}"
    );

    // === Part B: Non-USD (EUR-priced, USDT0 refund unit) via live recheck ===
    let active_eur = active_order(&f).await;
    let oid_eur = active_eur.order.order_id.clone();
    let eur_offered_usdt: u64 = 100_000_000;
    let eur_overpaid_usdt: i64 = 150_000_000;
    let day0 = f.app.clock.now();
    // Settle initial overpaid pending USDT, then convert order row to EUR-priced
    // USDT0 with offered 100M units and stale overpaid 150M units past day 7.
    f.paykit.set_marketplace_status(
        active_eur.invoice,
        usdt_status(
            active_eur.invoice,
            active_eur.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, day0).await;
    sqlx::query(
        "UPDATE orders \
         SET currency = 'EUR', \
             bitcoin_quote_currency = 'EUR', \
             paykit_payment_amounts = $2, \
             payment_amount_minor = $3, \
             payment_quote_basis = 'fixed_rate', \
             payment_finality = 'reverted', \
             payment_finality_at = $4 \
         WHERE id = $1::uuid",
    )
    .bind(&oid_eur)
    .bind(json!({ "BTC": quoted_sats(), "USDT": eur_offered_usdt }))
    .bind(eur_overpaid_usdt)
    .bind(day0 - Duration::days(8))
    .execute(&pool)
    .await
    .expect("seed EUR USDT0 overpaid order past day 7");
    sqlx::query("UPDATE payments SET amount_minor = $2 WHERE order_id = $1::uuid")
        .bind(&oid_eur)
        .bind(eur_overpaid_usdt)
        .execute(&pool)
        .await
        .expect("seed payment amount_minor");

    // Replacement tx C finalizes with exact offered 100_000_000 USDT0 units.
    let tx_c = "0x6666666666666666666666666666666666666666666666666666666666666666";
    f.paykit.set_marketplace_status(
        active_eur.invoice,
        usdt_status(
            active_eur.invoice,
            active_eur.deadline,
            json!({
                "tx_hash": tx_c,
                "observed_amount": eur_offered_usdt.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    let rev_eur = facts(&pool, &oid_eur).await.revision;
    let (ship_status, ship_body) =
        execute(&f.app, &f.seller.token, &ship(&oid_eur, rev_eur, 9_610)).await;
    assert_eq!(
        ship_status,
        StatusCode::OK,
        "live recheck promotes EUR USDT0 replacement cleanly: {ship_body}"
    );
    let (eur_order_amt, eur_pay_amt): (Option<i64>, i64) = sqlx::query_as(
        "SELECT o.payment_amount_minor, p.amount_minor \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
    )
    .bind(&oid_eur)
    .fetch_one(&pool)
    .await
    .expect("EUR post replacement amounts");
    assert_eq!(eur_order_amt, Some(eur_offered_usdt as i64));
    assert_eq!(eur_pay_amt, eur_offered_usdt as i64);

    // Confirm refund cap rejects 150M USDT0 units and accepts 100M USDT0 units.
    let (addr2_status, addr2_body) = confirm_refund_address(&f, &oid_eur, 9_611).await;
    assert_eq!(addr2_status, StatusCode::OK, "confirm addr2: {addr2_body}");
    sqlx::query(
        "UPDATE orders SET state = 'cancelled', revision = revision + 1 WHERE id = $1::uuid",
    )
    .bind(&oid_eur)
    .execute(&pool)
    .await
    .expect("cancel eur order");
    let rev_eur = facts(&pool, &oid_eur).await.revision;
    let refund_tx_eur = "0x7777777777777777777777777777777777777777777777777777777777777777";
    let (over_eur_status, over_eur_body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            &oid_eur,
            rev_eur,
            json!({
                "amount_minor": eur_overpaid_usdt,
                "amount_unit": "usdt0",
                "transaction_id": refund_tx_eur
            }),
            9_612,
        ),
    )
    .await;
    assert_eq!(
        over_eur_status,
        StatusCode::CONFLICT,
        "USDT0 refund above replacement tx C (100M) must be refused: {over_eur_body}"
    );
    assert_eq!(over_eur_body["error"]["code"], json!("INVALID_STATE"));
    let (ok_eur_status, ok_eur_body) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            &oid_eur,
            rev_eur,
            json!({
                "amount_minor": eur_offered_usdt,
                "amount_unit": "usdt0",
                "transaction_id": refund_tx_eur
            }),
            9_613,
        ),
    )
    .await;
    assert_eq!(
        ok_eur_status,
        StatusCode::OK,
        "exact USDT0 replacement refund (100M) must succeed: {ok_eur_body}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn resolved_and_open_second_rail_rows_do_not_suppress_usdt_finality_escalation_or_block_finality_promotion(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let day0 = f.app.clock.now();
    let day8 = day0 + Duration::days(8);

    // === Part A: Pending USDT -> second-rail BTC confirmed & resolved refunded ->
    //     day-8 finality escalation STILL reopens `usdt_finality_pending` AND
    //     original USDT finality promotion is NOT blocked by the second-rail refund! ===
    let active1 = active_order(&f).await;
    let oid1 = active1.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active1.invoice,
        usdt_status(
            active1.invoice,
            active1.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, day0).await;
    f.paykit.set_marketplace_status(
        active1.invoice,
        status_body(
            active1.invoice,
            active1.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(2, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, day0 + Duration::minutes(10)).await;
    let resolved_sr = marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid1),
        active1.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        "0xbtc_second_rail_refund_tx",
        "ops-alice",
        day0 + Duration::minutes(20),
    )
    .await
    .expect("resolve second-rail BTC as refunded");
    assert!(resolved_sr);

    // Day 8: stale pending USDT MUST escalate even though second-rail was resolved!
    let esc1 = marketplace_service::workers::escalate_stale_usdt_finality(&pool, day8)
        .await
        .expect("escalate after resolved second-rail");
    assert_eq!(
        esc1, 1,
        "resolved second-rail row must not suppress original USDT finality escalation"
    );
    let q1 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue1");
    assert_eq!(q1.len(), 1);
    assert_eq!(q1[0].order_id, uuid(&oid1));
    assert_eq!(q1[0].review_reason, "detected_unconfirmed");
    let obs1 = q1[0].observation.as_ref().expect("obs1");
    assert_eq!(obs1["status"], json!("usdt_finality_pending"));
    assert_eq!(
        obs1["prior_resolution"]["note"],
        json!("0xbtc_second_rail_refund_tx")
    );

    // Verify original USDT finality promotion is NOT falsely blocked by the second-rail BTC refund.
    f.paykit.set_marketplace_status(
        active1.invoice,
        usdt_status(
            active1.invoice,
            active1.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    f.app.clock.set(day8 + Duration::minutes(5));
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8 + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");
    let rev1 = facts(&pool, &oid1).await.revision;
    let (ship1_status, ship1_body) =
        execute(&f.app, &f.seller.token, &ship(&oid1, rev1, 9_620)).await;
    assert_eq!(
        ship1_status,
        StatusCode::OK,
        "second-rail BTC refund must not block original USDT finality promotion: {ship1_body}"
    );
    assert_eq!(
        facts(&pool, &oid1).await.payment_finality.as_deref(),
        Some("final")
    );

    // === Part B: Reverted USDT after resolved second-rail -> escalates as
    //     `usdt_finality_reverted`, then once resolved is NOT re-escalated! ===
    f.app.clock.set(day0);
    let active2 = active_order(&f).await;
    let oid2 = active2.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active2.invoice,
        usdt_status(
            active2.invoice,
            active2.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, day0).await;
    f.paykit.set_marketplace_status(
        active2.invoice,
        status_body(
            active2.invoice,
            active2.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_now(&f.app, day0 + Duration::minutes(10)).await;
    assert_eq!(
        facts(&pool, &oid2).await.payment_finality.as_deref(),
        Some("reverted")
    );
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid2),
        active2.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        "0xbtc_second_rail_refund_2",
        "ops-alice",
        day0 + Duration::minutes(20),
    )
    .await
    .expect("resolve second-rail 2"));

    let esc2 = marketplace_service::workers::escalate_stale_usdt_finality(
        &pool,
        day8 + Duration::hours(1),
    )
    .await
    .expect("escalate reverted after resolved second-rail");
    assert_eq!(esc2, 1);
    let q2 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue2");
    assert_eq!(q2.len(), 1);
    assert_eq!(
        q2[0].observation.as_ref().expect("obs2")["status"],
        json!("usdt_finality_reverted")
    );
    // Once the USDT finality review itself is resolved, subsequent sweeps must NOT re-escalate.
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid2),
        active2.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Dismissed,
        "verified reverted transfer handled",
        "ops-bob",
        day8 + Duration::hours(2),
    )
    .await
    .expect("dismiss reverted review"));
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(
            &pool,
            day8 + Duration::hours(3),
        )
        .await
        .expect("no re-escalation after finality review resolved"),
        0
    );

    // === Part C: Open (unresolved) second-rail `payment_settled` review when
    //     USDT finality hits day 7: must NOT clobber `payment_settled`, annotates
    //     `usdt_finality_stale` once, and reopens as `usdt_finality_pending`
    //     after the second-rail review is resolved! ===
    f.app.clock.set(day0);
    let active3 = active_order(&f).await;
    let oid3 = active3.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active3.invoice,
        usdt_status(
            active3.invoice,
            active3.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, day0).await;
    f.paykit.set_marketplace_status(
        active3.invoice,
        status_body(
            active3.invoice,
            active3.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(2, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, day0 + Duration::minutes(10)).await;
    // Leave second-rail review OPEN and run day-8 escalation.
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(
            &pool,
            day8 + Duration::hours(1),
        )
        .await
        .expect("annotate open second-rail"),
        1
    );
    let q3 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue3");
    assert_eq!(q3.len(), 1);
    assert_eq!(
        q3[0].review_reason, "payment_settled",
        "open second-rail review must not be overwritten with detected_unconfirmed"
    );
    assert_eq!(
        q3[0].observation.as_ref().expect("obs3")["usdt_finality_stale"]["status"],
        json!("usdt_finality_pending")
    );
    // Repeated pass before second-rail resolution does not re-escalate.
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(
            &pool,
            day8 + Duration::hours(2),
        )
        .await
        .expect("annotated row idempotent"),
        0
    );
    // Once operator resolves second-rail BTC, next sweep surfaces the dedicated USDT finality review!
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid3),
        active3.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        "0xbtc_second_rail_refund_3",
        "ops-alice",
        day8 + Duration::hours(3),
    )
    .await
    .expect("resolve open second-rail 3"));
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(
            &pool,
            day8 + Duration::hours(4),
        )
        .await
        .expect("escalate USDT finality once second-rail closed"),
        1
    );
    let q3_after = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue3 after");
    assert_eq!(q3_after.len(), 1);
    assert_eq!(q3_after[0].review_reason, "detected_unconfirmed");
    assert_eq!(
        q3_after[0].observation.as_ref().expect("obs3 after")["status"],
        json!("usdt_finality_pending")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn cross_order_usdt_refund_hash_uniqueness_enforced_across_bitcoin_resolve_and_record_external(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;

    // Helper: create a USDT order in `manual_review` with confirmed buyer refund address.
    let make_usdt_review = |step: i64, cmd_num: u64| {
        let f = &f;
        let pool = &pool;
        async move {
            let active = active_order(f).await;
            let oid = active.order.order_id.clone();
            let mut short_leg = usdt_leg(2, false, true, false);
            short_leg["observed_amount"] = json!((TOTAL_USDT_UNITS - 1_000_000).to_string());
            f.paykit.set_marketplace_status(
                active.invoice,
                status_body(
                    active.invoice,
                    active.deadline,
                    StatusSpec {
                        payment_state: "confirmed",
                        bitcoin: None,
                        usdt: Some(short_leg),
                        paid_asset: None,
                    },
                ),
            );
            poll_now(&f.app, at(step)).await;
            assert_eq!(payment_row(pool, &oid).await.0, "manual_review");
            let (st, bd) = confirm_refund_address(f, &oid, cmd_num).await;
            assert_eq!(st, StatusCode::OK, "confirm dest: {bd}");
            oid
        }
    };

    // Helper: create a cancelled paid USDT order with confirmed buyer refund address
    // ready for `refund.record_external`.
    let make_usdt_cancelled = |step: i64, cmd_num: u64| {
        let f = &f;
        let pool = &pool;
        async move {
            let active = active_order(f).await;
            let oid = active.order.order_id.clone();
            f.paykit.set_marketplace_status(
                active.invoice,
                usdt_status(
                    active.invoice,
                    active.deadline,
                    usdt_leg(220, true, true, true),
                ),
            );
            poll_now(&f.app, at(step)).await;
            assert_eq!(payment_row(pool, &oid).await.0, "confirmed");
            let (st, bd) = confirm_refund_address(f, &oid, cmd_num).await;
            assert_eq!(st, StatusCode::OK, "confirm dest: {bd}");
            sqlx::query(
                "UPDATE orders SET state = 'cancelled', revision = revision + 1 WHERE id = $1::uuid",
            )
            .bind(&oid)
            .execute(pool)
            .await
            .expect("cancel order");
            oid
        }
    };

    let review_1 = make_usdt_review(1, 9_701).await;
    let review_2 = make_usdt_review(2, 9_702).await;
    let cancelled_3 = make_usdt_cancelled(3, 9_703).await;
    let cancelled_4 = make_usdt_cancelled(4, 9_704).await;

    let hash_h1 = "0x8888888888888888888888888888888888888888888888888888888888888888";
    let hash_h2 = "0x9999999999999999999999999999999999999999999999999999999999999999";
    let hash_h3 = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    // 1. Resolve review_1 via `bitcoin/resolve` with H1 -> OK.
    let (s1, b1) = resolve_call(
        &f.app,
        &f.seller.token,
        &review_1,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": hash_h1 }),
    )
    .await;
    assert_eq!(s1, StatusCode::OK, "review_1 resolve H1: {b1}");

    // 2. Resolve review_2 via `bitcoin/resolve` with SAME H1 -> REFUSED!
    let (s2, b2) = resolve_call(
        &f.app,
        &f.seller.token,
        &review_2,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": hash_h1 }),
    )
    .await;
    assert_eq!(
        s2,
        StatusCode::UNPROCESSABLE_ENTITY,
        "second bitcoin/resolve with same USDT tx hash must be refused: {b2}"
    );
    assert_eq!(b2["error"]["reason"], json!("invalid_refund_reference"));
    assert_eq!(payment_row(&pool, &review_2).await.0, "manual_review");

    // 3. Cross-path (`bitcoin/resolve` -> `refund.record_external`): cancelled_3
    //    trying H1 MUST be refused (`refund_transaction_already_recorded`).
    let (s3_dup, b3_dup) = record_usdt_refund(&f, &cancelled_3, hash_h1, 9_705).await;
    assert_eq!(
        s3_dup,
        StatusCode::UNPROCESSABLE_ENTITY,
        "refund.record_external must reject hash already recorded by bitcoin/resolve: {b3_dup}"
    );
    assert_eq!(
        b3_dup["error"]["reason"],
        json!("refund_transaction_already_recorded")
    );

    // 4. Reverse cross-path (`refund.record_external` -> `bitcoin/resolve`):
    //    cancelled_3 records H2 -> OK; review_2 trying H2 -> REFUSED!
    let (s3_ok, b3_ok) = record_usdt_refund(&f, &cancelled_3, hash_h2, 9_706).await;
    assert_eq!(s3_ok, StatusCode::OK, "cancelled_3 record H2: {b3_ok}");
    let (s2_dup, b2_dup) = resolve_call(
        &f.app,
        &f.seller.token,
        &review_2,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": hash_h2 }),
    )
    .await;
    assert_eq!(
        s2_dup,
        StatusCode::UNPROCESSABLE_ENTITY,
        "bitcoin/resolve must reject hash already recorded by refund.record_external: {b2_dup}"
    );
    assert_eq!(b2_dup["error"]["reason"], json!("invalid_refund_reference"));

    // 5. Concurrent serialization race: `bitcoin/resolve` on review_2 vs
    //    `refund.record_external` on cancelled_4 with SAME H3 -> exactly 1 wins!
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let b_a = barrier.clone();
    let b_b = barrier.clone();
    let router_a = f.app.router.clone();
    let router_b = f.app.router.clone();
    let token_a = f.seller.token.clone();
    let token_b = f.seller.token.clone();
    let rev_c4 = facts(&pool, &cancelled_4).await.revision;
    let oid_r2 = review_2.clone();
    let oid_c4 = cancelled_4.clone();
    let cmd_c4 = order_command(
        "refund.record_external",
        &oid_c4,
        rev_c4,
        json!({ "amount_minor": UNDERPAID_CENTS, "transaction_id": hash_h3 }),
        9_707,
    );

    let task_resolve = tokio::spawn(async move {
        use axum::body::Body;
        use axum::http::Request;
        use http_body_util::BodyExt;
        use tower::ServiceExt;

        b_a.wait().await;
        let payload = json!({ "outcome": "refunded", "external_refund_reference": hash_h3 });
        let req = Request::builder()
            .method("POST")
            .uri(format!("/v0/orders/{oid_r2}/bitcoin/resolve"))
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token_a}"))
            .header("Idempotency-Key", Uuid::new_v4().to_string())
            .body(Body::from(
                serde_json::to_vec(&payload).expect("body serializes"),
            ))
            .expect("request builds");
        let resp = router_a.oneshot(req).await.expect("request executes");
        let st = resp.status();
        let bytes = resp
            .into_body()
            .collect()
            .await
            .expect("body reads")
            .to_bytes();
        let val: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (st, val)
    });
    let task_record = tokio::spawn(async move {
        b_b.wait().await;
        send(router_b, "POST", "/v1/commands", Some(&token_b), &cmd_c4).await
    });
    let ((st_r, body_r), (st_c, body_c)) =
        tokio::join!(async { task_resolve.await.expect("resolve join") }, async {
            task_record.await.expect("record join")
        });
    let winners = usize::from(st_r == StatusCode::OK) + usize::from(st_c == StatusCode::OK);
    assert_eq!(
        winners, 1,
        "exactly one concurrent USDT refund writer may claim H3 (resolve={st_r}:{body_r}, record={st_c}:{body_c})"
    );
    let recorded_h3: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM orders \
         WHERE external_refund IS NOT NULL AND external_refund ? 'transaction_id' \
           AND lower(external_refund->>'transaction_id') = lower($1)",
    )
    .bind(hash_h3)
    .fetch_one(&pool)
    .await
    .expect("count H3");
    assert_eq!(recorded_h3, 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn pending_usdt_different_transfer_does_not_overwrite_amounts_or_promote_and_surfaces_review(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let overpaid_units: u64 = 150_000_000;
    let tx_a = "0x1212121212121212121212121212121212121212121212121212121212121212";
    let tx_b = "0x3434343434343434343434343434343434343434343434343434343434343434";
    let tx_c = "0x4545454545454545454545454545454545454545454545454545454545454545";

    // === Part A: Background settled poll (`apply_settled_status`) ===
    // 1. Overpaid pending tx A (150 USDT) enters manual review and is approved `paid`.
    let active_bg = active_order(&f).await;
    let oid_bg = active_bg.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active_bg.invoice,
        status_body(
            active_bg.invoice,
            active_bg.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": tx_a,
                    "observed_amount": overpaid_units.to_string(),
                    "confirmations": 2,
                    "amount_matched": false,
                    "paid_on_time": true,
                    "finalized": false,
                })),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(payment_row(&pool, &oid_bg).await.0, "manual_review");
    let (res_st, res_bd) = resolve_call(
        &f.app,
        &f.seller.token,
        &oid_bg,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(res_st, StatusCode::OK, "approve overpaid tx A: {res_bd}");
    assert_eq!(
        facts(&pool, &oid_bg).await.payment_finality.as_deref(),
        Some("pending")
    );

    // 2a. Finding #1: Zero-confirmation (non-included) DIFFERENT tx B arrives while
    //     tx A is `pending`: MUST NOT manufacture `reverted`, MUST keep `pending` +
    //     tx A observation/amounts, and MUST surface `usdt_different_transfer` review!
    f.paykit.set_marketplace_status(
        active_bg.invoice,
        status_body(
            active_bg.invoice,
            active_bg.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": tx_b,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 0,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": false,
                })),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        facts(&pool, &oid_bg).await.payment_finality.as_deref(),
        Some("pending"),
        "0-conf different tx B must NOT flip pending finality to reverted"
    );
    let q_zero = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("needs review after 0-conf B");
    assert_eq!(q_zero.len(), 1);
    assert_eq!(q_zero[0].review_reason, "upstream_inconsistent");
    assert_eq!(
        q_zero[0].observation.as_ref().expect("obs")["alternate_txid"],
        json!(tx_b)
    );
    assert_eq!(
        q_zero[0].observation.as_ref().expect("obs")["alternate_finalized"],
        json!(false)
    );

    // 2b. Now Paykit reports finalized tx B (137 USDT) WITHOUT tx A ever reverting.
    //     Must STILL NOT promote finality, MUST NOT overwrite observation/amounts/refund cap,
    //     and updates tx B in place to finalized=true.
    f.paykit.set_marketplace_status(
        active_bg.invoice,
        usdt_status(
            active_bg.invoice,
            active_bg.deadline,
            json!({
                "tx_hash": tx_b,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(3)).await;

    let (ord_amt, pay_amt, fin, obs): (Option<i64>, i64, Option<String>, Value) = sqlx::query_as(
        "SELECT o.payment_amount_minor, p.amount_minor, o.payment_finality, o.paykit_observation \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
    )
    .bind(&oid_bg)
    .fetch_one(&pool)
    .await
    .expect("post different-tx state");
    assert_eq!(
        fin.as_deref(),
        Some("pending"),
        "different tx B while tx A is pending must not promote finality"
    );
    assert_eq!(
        obs["txid"],
        json!(tx_a),
        "orders.paykit_observation.txid must remain original tx A"
    );
    assert_eq!(
        ord_amt,
        Some(overpaid_units as i64),
        "orders.payment_amount_minor must stay at 150M units"
    );
    assert_eq!(
        pay_amt, overpaid_units as i64,
        "payments.amount_minor must stay at 150M units"
    );

    // Seller-facing refund cap still reflects 15_000 cents (tx A), not lowered to 13_700 cents.
    let v_bd = read_order(&f, &f.seller.token, &oid_bg).await;
    assert_eq!(v_bd["refund_cap"]["amount_minor"], json!(15_000));

    // 2c. Finding #4: Third distinct finalized transfer C arrives before A finalizes:
    //     MUST retain BOTH B and C in `alternate_transfers` (never erasing B!).
    f.paykit.set_marketplace_status(
        active_bg.invoice,
        usdt_status(
            active_bg.invoice,
            active_bg.deadline,
            json!({
                "tx_hash": tx_c,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 225,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(4)).await;

    // Operator review row exists with original A AND BOTH alternates B and C.
    let queue = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("needs review");
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].order_id, uuid(&oid_bg));
    assert_eq!(queue[0].review_reason, "upstream_inconsistent");
    let q_obs = queue[0].observation.as_ref().expect("review obs");
    assert_eq!(q_obs["status"], json!("usdt_different_transfer"));
    assert_eq!(q_obs["original_txid"], json!(tx_a));
    assert_eq!(q_obs["original_amount_minor"], json!(overpaid_units));
    assert_eq!(q_obs["alternate_txid"], json!(tx_c));
    assert_eq!(q_obs["alternate_amount_minor"], json!(TOTAL_USDT_UNITS));
    assert_eq!(q_obs["alternate_finalized"], json!(true));
    let alts = q_obs["alternate_transfers"]
        .as_array()
        .expect("alternate_transfers array");
    assert_eq!(alts.len(), 2, "must retain both B and C: {alts:?}");
    assert!(alts
        .iter()
        .any(|e| e["txid"] == json!(tx_b) && e["finalized"] == json!(true)));
    assert!(alts
        .iter()
        .any(|e| e["txid"] == json!(tx_c) && e["finalized"] == json!(true)));

    // 3. If original tx A itself later finalizes, finality promotes to `final` with
    //    150M units intact AND the open `usdt_different_transfer` review (with BOTH
    //    B and C) is NOT silently auto-dismissed (and remains resolvable as `Refunded`!).
    f.paykit.set_marketplace_status(
        active_bg.invoice,
        status_body(
            active_bg.invoice,
            active_bg.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": tx_a,
                    "observed_amount": overpaid_units.to_string(),
                    "confirmations": 220,
                    "amount_matched": false,
                    "paid_on_time": true,
                    "finalized": true,
                })),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(5)).await;
    assert_eq!(
        facts(&pool, &oid_bg).await.payment_finality.as_deref(),
        Some("final")
    );
    let queue_after_final = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("needs review after A finalizes");
    assert_eq!(
        queue_after_final.len(),
        1,
        "different-transfer review must NOT be auto-dismissed when original tx A finalizes"
    );
    let after_final_obs = queue_after_final[0].observation.as_ref().expect("obs");
    assert_eq!(after_final_obs["status"], json!("usdt_different_transfer"));
    assert_eq!(
        after_final_obs["alternate_transfers"]
            .as_array()
            .expect("alts")
            .len(),
        2
    );
    assert!(
        marketplace_service::paykit_attempts::resolve_needs_review_for_alternates(
            &pool,
            uuid(&oid_bg),
            active_bg.invoice,
            marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
            "refunded both alternate transfers B and C",
            None,
            &[
                marketplace_service::paykit_attempts::AlternateTransferRefund {
                    alternate_txid: tx_b.to_string(),
                    refund_tx_hash:
                        "0x4040404040404040404040404040404040404040404040404040404040404040"
                            .to_string(),
                },
                marketplace_service::paykit_attempts::AlternateTransferRefund {
                    alternate_txid: tx_c.to_string(),
                    refund_tx_hash:
                        "0x4041404140414041404140414041404140414041404140414041404140414041"
                            .to_string(),
                },
            ],
            "ops-alice",
            at(6),
        )
        .await
        .expect("resolve different-transfer review as refunded after original tx A finalized")
    );

    // === Part B: Live recheck (`recheck_stale_usdt_finality_once`) past day 7 ===
    //     Covers Finding #3: USDT-only (`btc_obs = None`) live recheck with
    //     non-finalized (0-conf AND 1-conf) AND finalized different transfer B.
    let active_live = active_order(&f).await;
    let oid_live = active_live.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active_live.invoice,
        status_body(
            active_live.invoice,
            active_live.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": tx_a,
                    "observed_amount": overpaid_units.to_string(),
                    "confirmations": 2,
                    "amount_matched": false,
                    "paid_on_time": true,
                    "finalized": false,
                })),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(7)).await;
    let (res2_st, res2_bd) = resolve_call(
        &f.app,
        &f.seller.token,
        &oid_live,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(res2_st, StatusCode::OK, "approve live tx A: {res2_bd}");

    // Day 8: escalate stale finality, then attempt `fulfillment.ship` with USDT-only
    // (`bitcoin: None`) DIFFERENT tx B at: (1) confirmations=0 finalized=false,
    // (2) confirmations=1 finalized=false, and (3) confirmations=220 finalized=true.
    let day8 = f.app.clock.now() + Duration::days(8);
    let esc = marketplace_service::workers::escalate_stale_usdt_finality(&pool, day8)
        .await
        .expect("escalate day 8");
    assert_eq!(esc, 1);
    f.app.clock.set(day8 + Duration::minutes(5));
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8 + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");

    // Step B1: confirmations=0, finalized=false, bitcoin=None
    f.paykit.set_marketplace_status(
        active_live.invoice,
        status_body(
            active_live.invoice,
            active_live.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": tx_b,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 0,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": false,
                })),
                paid_asset: None,
            },
        ),
    );
    let rev_live = facts(&pool, &oid_live).await.revision;
    let (ship0_st, ship0_bd) =
        execute(&f.app, &f.seller.token, &ship(&oid_live, rev_live, 9_800)).await;
    assert_eq!(
        ship0_st,
        StatusCode::CONFLICT,
        "0-conf B blocks ship: {ship0_bd}"
    );
    assert_eq!(ship0_bd["error"]["reason"], json!("payment_not_final"));
    let q_live0 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("live queue after 0-conf B");
    assert_eq!(q_live0.len(), 1);
    assert_eq!(q_live0[0].review_reason, "upstream_inconsistent");
    assert_eq!(
        q_live0[0].observation.as_ref().expect("obs")["alternate_txid"],
        json!(tx_b)
    );
    assert_eq!(
        q_live0[0].observation.as_ref().expect("obs")["alternate_confirmations"],
        json!(0)
    );

    // Step B2: confirmations=1, finalized=false, bitcoin=None (Pass 2 finding!)
    f.paykit.set_marketplace_status(
        active_live.invoice,
        usdt_status(
            active_live.invoice,
            active_live.deadline,
            json!({
                "tx_hash": tx_b,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 1,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": false,
            }),
        ),
    );
    let (ship1_st, ship1_bd) =
        execute(&f.app, &f.seller.token, &ship(&oid_live, rev_live, 9_801)).await;
    assert_eq!(
        ship1_st,
        StatusCode::CONFLICT,
        "1-conf B blocks ship: {ship1_bd}"
    );
    assert_eq!(ship1_bd["error"]["reason"], json!("payment_not_final"));
    let q_live1 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("live queue after 1-conf B");
    assert_eq!(q_live1.len(), 1);
    assert_eq!(
        q_live1[0].observation.as_ref().expect("obs")["alternate_confirmations"],
        json!(1)
    );
    assert_eq!(
        q_live1[0].observation.as_ref().expect("obs")["alternate_finalized"],
        json!(false)
    );

    // Step B3: confirmations=220, finalized=true, bitcoin=None
    f.paykit.set_marketplace_status(
        active_live.invoice,
        usdt_status(
            active_live.invoice,
            active_live.deadline,
            json!({
                "tx_hash": tx_b,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    let (ship_st, ship_bd) =
        execute(&f.app, &f.seller.token, &ship(&oid_live, rev_live, 9_802)).await;
    assert_eq!(
        ship_st,
        StatusCode::CONFLICT,
        "live recheck must refuse shipping on different finalized tx B while tx A is pending: {ship_bd}"
    );
    assert_eq!(ship_bd["error"]["reason"], json!("payment_not_final"));
    let (live_ord_amt, live_pay_amt, live_fin, live_obs): (
        Option<i64>,
        i64,
        Option<String>,
        Value,
    ) = sqlx::query_as(
        "SELECT o.payment_amount_minor, p.amount_minor, o.payment_finality, o.paykit_observation \
             FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
    )
    .bind(&oid_live)
    .fetch_one(&pool)
    .await
    .expect("live post state");
    assert_eq!(live_fin.as_deref(), Some("pending"));
    assert_eq!(live_obs["txid"], json!(tx_a));
    assert_eq!(live_ord_amt, Some(overpaid_units as i64));
    assert_eq!(live_pay_amt, overpaid_units as i64);

    // Review row upgraded from stale finality to `usdt_different_transfer` preserving
    // BOTH transfers AND the prior stale-finality context.
    let q_live = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("live queue");
    assert_eq!(q_live.len(), 1);
    assert_eq!(q_live[0].order_id, uuid(&oid_live));
    assert_eq!(q_live[0].review_reason, "upstream_inconsistent");
    let live_q_obs = q_live[0].observation.as_ref().expect("live q obs");
    assert_eq!(live_q_obs["status"], json!("usdt_different_transfer"));
    assert_eq!(live_q_obs["original_txid"], json!(tx_a));
    assert_eq!(live_q_obs["alternate_txid"], json!(tx_b));
    assert_eq!(live_q_obs["alternate_finalized"], json!(true));
    assert_eq!(
        live_q_obs["usdt_finality_stale"]["status"],
        json!("usdt_finality_pending")
    );

    // === Part C: Coexistence with open `payment_settled` second-rail review & no reopen loop ===
    f.app.clock.set(at(0));
    let active_sr = active_order(&f).await;
    let oid_sr = active_sr.order.order_id.clone();
    // 1. Settle pending USDT tx_a, then confirm second-rail BTC (`payment_settled` open).
    f.paykit.set_marketplace_status(
        active_sr.invoice,
        usdt_status(
            active_sr.invoice,
            active_sr.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    f.paykit.set_marketplace_status(
        active_sr.invoice,
        status_body(
            active_sr.invoice,
            active_sr.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(3, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(2)).await;
    // 2. While `payment_settled` is OPEN, Paykit reports different finalized tx_b AND
    //    then third distinct finalized tx_c: MUST NOT clobber `payment_settled` AND
    //    MUST retain BOTH tx_b and tx_c in nested `usdt_different_transfer.alternate_transfers`.
    f.paykit.set_marketplace_status(
        active_sr.invoice,
        usdt_status(
            active_sr.invoice,
            active_sr.deadline,
            json!({
                "tx_hash": tx_b,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(3)).await;
    f.paykit.set_marketplace_status(
        active_sr.invoice,
        usdt_status(
            active_sr.invoice,
            active_sr.deadline,
            json!({
                "tx_hash": tx_c,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 225,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(4)).await;
    assert_eq!(
        facts(&pool, &oid_sr).await.payment_finality.as_deref(),
        Some("pending")
    );
    let q_sr = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue with open second-rail");
    let sr_item = q_sr
        .iter()
        .find(|item| item.order_id == uuid(&oid_sr))
        .expect("oid_sr row");
    assert_eq!(sr_item.review_reason, "payment_settled");
    let sr_obs = sr_item.observation.as_ref().expect("sr obs");
    let nested_alts = sr_obs["usdt_different_transfer"]["alternate_transfers"]
        .as_array()
        .expect("nested alternate_transfers");
    assert_eq!(
        nested_alts.len(),
        2,
        "must preserve both B and C on open payment_settled"
    );
    assert!(nested_alts.iter().any(|e| e["txid"] == json!(tx_b)));
    assert!(nested_alts.iter().any(|e| e["txid"] == json!(tx_c)));

    // 3. Finding #2: Operator resolves second-rail BTC (`payment_settled`), then
    //    `escalate_stale_usdt_finality` runs WITHOUT polling B or C again, and THEN
    //    original A finalizes via `apply_settled_status`: B and C MUST survive open
    //    in `needs_review` (NEVER auto-dismissed)!
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid_sr),
        active_sr.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        "0xbtc_second_rail_refunded",
        "ops-bob",
        at(5),
    )
    .await
    .expect("resolve payment_settled"));
    let sr_day8 = at(1) + Duration::days(8);
    let esc_sr = marketplace_service::workers::escalate_stale_usdt_finality(&pool, sr_day8)
        .await
        .expect("escalate after resolved payment_settled with nested B/C");
    assert_eq!(esc_sr, 1);
    let q_sr2 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after stale escalation");
    let sr_item2 = q_sr2
        .iter()
        .find(|item| item.order_id == uuid(&oid_sr))
        .expect("oid_sr reopened directly as different transfer");
    assert_eq!(sr_item2.review_reason, "upstream_inconsistent");
    let sr_obs2 = sr_item2.observation.as_ref().expect("sr obs2");
    assert_eq!(sr_obs2["status"], json!("usdt_different_transfer"));
    assert_eq!(
        sr_obs2["usdt_finality_stale"]["status"],
        json!("usdt_finality_pending")
    );
    assert_eq!(
        sr_obs2["prior_resolution"]["note"],
        json!("0xbtc_second_rail_refunded")
    );
    let reopened_alts = sr_obs2["alternate_transfers"]
        .as_array()
        .expect("reopened alternate_transfers");
    assert_eq!(reopened_alts.len(), 2);
    assert!(reopened_alts.iter().any(|e| e["txid"] == json!(tx_b)));
    assert!(reopened_alts.iter().any(|e| e["txid"] == json!(tx_c)));

    // Now original A (TX_HASH) finalizes via background poll: `payment_finality`
    // becomes `final`, while the open `usdt_different_transfer` review carrying B & C
    // MUST remain OPEN in `needs_review`!
    f.paykit.set_marketplace_status(
        active_sr.invoice,
        usdt_status(
            active_sr.invoice,
            active_sr.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, at(6)).await;
    assert_eq!(
        facts(&pool, &oid_sr).await.payment_finality.as_deref(),
        Some("final")
    );
    let q_sr_after_a = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after original A finalized");
    let sr_still_open = q_sr_after_a
        .iter()
        .find(|item| item.order_id == uuid(&oid_sr))
        .expect("nested B/C must stay open in needs_review after original A finalizes");
    assert_eq!(sr_still_open.review_reason, "upstream_inconsistent");
    let still_alts = sr_still_open.observation.as_ref().expect("obs")["alternate_transfers"]
        .as_array()
        .expect("still open alts");
    assert_eq!(still_alts.len(), 2);

    // 4. Confirmed alternate transfers {B, C} MUST refuse `Dismissed` and
    //    close via `Refunded` with a valid nonzero Arbitrum tx hash; subsequent
    //    polls reporting B OR C MUST NOT reopen.
    assert!(
        marketplace_service::paykit_attempts::resolve_needs_review(
            &pool,
            uuid(&oid_sr),
            active_sr.invoice,
            marketplace_service::paykit_attempts::ReviewOutcome::Dismissed,
            "cannot dismiss confirmed alternate transfers",
            "ops-bob",
            at(7),
        )
        .await
        .is_err(),
        "confirmed alternate transfers must refuse Dismissed"
    );
    assert!(
        marketplace_service::paykit_attempts::resolve_needs_review_for_alternates(
            &pool,
            uuid(&oid_sr),
            active_sr.invoice,
            marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
            "refunded both alternate transfers B and C",
            None,
            &[
                marketplace_service::paykit_attempts::AlternateTransferRefund {
                    alternate_txid: tx_b.to_string(),
                    refund_tx_hash:
                        "0x7711771177117711771177117711771177117711771177117711771177117711"
                            .to_string(),
                },
                marketplace_service::paykit_attempts::AlternateTransferRefund {
                    alternate_txid: tx_c.to_string(),
                    refund_tx_hash:
                        "0x7722772277227722772277227722772277227722772277227722772277227722"
                            .to_string(),
                },
            ],
            "ops-bob",
            at(7),
        )
        .await
        .expect("resolve different transfer as refunded")
    );
    let q_sr3 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after different transfer resolved");
    assert!(
        q_sr3.iter().all(|item| item.order_id != uuid(&oid_sr)),
        "resolved usdt_different_transfer must leave queue"
    );

    // === Part D: Defense-in-depth `confirm_usdt_finality` on a `detected_unconfirmed`
    //     row carrying nested `prior_usdt_different_transfer` transitions to
    //     `upstream_inconsistent` / `usdt_different_transfer` instead of dismissing! ===
    f.app.clock.set(at(0));
    let active_cf = active_order(&f).await;
    let oid_cf = active_cf.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active_cf.invoice,
        usdt_status(
            active_cf.invoice,
            active_cf.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    let cf_day8 = at(1) + Duration::days(8);
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(&pool, cf_day8)
            .await
            .expect("escalate cf"),
        1
    );
    // Simulate a legacy `detected_unconfirmed` row carrying nested `prior_usdt_different_transfer`.
    sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET observation = jsonb_set( \
             observation, \
             '{prior_usdt_different_transfer}', \
             $3, \
             true \
         ) \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid_cf))
    .bind(active_cf.invoice)
    .bind(json!({
        "status": "usdt_different_transfer",
        "original_txid": TX_HASH,
        "alternate_txid": tx_b,
        "alternate_transfers": [
            { "txid": tx_b, "amount_minor": TOTAL_USDT_UNITS, "finalized": true }
        ]
    }))
    .execute(&pool)
    .await
    .expect("seed legacy nested diff");
    assert!(marketplace_service::paykit_attempts::confirm_usdt_finality(
        &pool,
        uuid(&oid_cf),
        active_cf.invoice,
        "verified original tx A finalized on Arbitrum",
        "ops-carol",
        cf_day8 + Duration::hours(1),
    )
    .await
    .expect("confirm_usdt_finality"));
    assert_eq!(
        facts(&pool, &oid_cf).await.payment_finality.as_deref(),
        Some("final")
    );
    let q_cf = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after confirm_usdt_finality");
    let cf_item = q_cf
        .iter()
        .find(|item| item.order_id == uuid(&oid_cf))
        .expect("confirm_usdt_finality must preserve nested different transfer as needs_review");
    assert_eq!(cf_item.review_reason, "upstream_inconsistent");
    let cf_obs = cf_item.observation.as_ref().expect("cf obs");
    assert_eq!(cf_obs["status"], json!("usdt_different_transfer"));
    assert_eq!(cf_obs["alternate_txid"], json!(tx_b));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn seller_window_different_usdt_tx_preserves_original_observation_and_surfaces_review(
    pool: PgPool,
) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let tx_a = TX_HASH;
    let tx_b = "0x5656565656565656565656565656565656565656565656565656565656565656";
    let tx_c = "0x7878787878787878787878787878787878787878787878787878787878787878";

    // 1. Order enters `awaiting_seller_confirmation` on pending USDT tx A.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    let entered = facts(&pool, &order_id).await;
    assert_eq!(
        entered.paykit_request_state.as_deref(),
        Some("awaiting_seller_confirmation")
    );
    assert_eq!(entered.payment_finality.as_deref(), Some("pending"));

    // 2a. Finding #1: Zero-confirmation (non-included) DIFFERENT tx B arrives inside
    //     the seller window while tx A is `pending`: MUST NOT manufacture `reverted`,
    //     MUST NOT overwrite `orders.paykit_observation.txid` (stays tx A!), and MUST
    //     surface `usdt_different_transfer` review preserving both A and B.
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": tx_b,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 0,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": false,
                })),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending"),
        "0-conf different tx B inside seller window must NOT flip finality to reverted"
    );
    let obs_after_b0: Value =
        sqlx::query_scalar("SELECT paykit_observation FROM orders WHERE id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("obs after b0");
    assert_eq!(
        obs_after_b0["txid"],
        json!(tx_a),
        "0-conf different tx B must NOT overwrite seller-window paykit_observation.txid"
    );

    // 2b. Subsequent finalized tx B while tx A is still `pending`: STILL refuses
    //     promotion and preserves original tx A observation + updates review to finalized=true.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            json!({
                "tx_hash": tx_b,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(3)).await;

    let after_b = facts(&pool, &order_id).await;
    assert_eq!(after_b.payment_finality.as_deref(), Some("pending"));
    let obs_after_b: Value =
        sqlx::query_scalar("SELECT paykit_observation FROM orders WHERE id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("obs after b");
    assert_eq!(
        obs_after_b["txid"],
        json!(tx_a),
        "refresh_usdt_inside_seller_window must preserve original tx A"
    );
    let q = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("seller-window review queue");
    assert_eq!(q.len(), 1);
    assert_eq!(q[0].order_id, uuid(&order_id));
    assert_eq!(q[0].review_reason, "upstream_inconsistent");
    let q_obs = q[0].observation.as_ref().expect("q obs");
    assert_eq!(q_obs["status"], json!("usdt_different_transfer"));
    assert_eq!(q_obs["original_txid"], json!(tx_a));
    assert_eq!(q_obs["alternate_txid"], json!(tx_b));
    assert_eq!(q_obs["alternate_finalized"], json!(true));

    // 3. Now original tx A authoritatively disappears (`payment_finality = 'reverted'`).
    //    A 0-conf non-included replacement tx C must STILL not overwrite `txid = tx_a`;
    //    only once finalized exact replacement tx C arrives is it accepted as Replacement,
    //    recording `replaced_txid = tx_a` and exposing it in seller order view.
    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, at(4)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("reverted")
    );
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": tx_c,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 0,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": false,
                })),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(5)).await;
    let obs_after_c0: Value =
        sqlx::query_scalar("SELECT paykit_observation FROM orders WHERE id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .expect("obs after c0");
    assert_eq!(
        obs_after_c0["txid"],
        json!(tx_a),
        "non-included tx C after revert must NOT overwrite paykit_observation.txid before verification"
    );
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            json!({
                "tx_hash": tx_c,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(6)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final")
    );
    let v_bd = read_order(&f, &f.seller.token, &order_id).await;
    assert_eq!(v_bd["paykit_observation"]["txid"], json!(tx_c));
    assert_eq!(v_bd["paykit_observation"]["replaced_txid"], json!(tx_a));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn nested_usdt_alternates_survive_all_payment_settled_and_finality_interleavings(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let tx_b = "0xb1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1";
    let tx_c = "0xc2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2";

    async fn seed_open_second_rail_with_bc(
        f: &Fixture,
        invoice: Uuid,
        deadline: DateTime<Utc>,
        tx_b: &str,
        tx_c: &str,
    ) {
        f.paykit.set_marketplace_status(
            invoice,
            usdt_status(invoice, deadline, usdt_leg(2, true, true, false)),
        );
        poll_now(&f.app, at(1)).await;
        f.paykit.set_marketplace_status(
            invoice,
            status_body(
                invoice,
                deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: Some(bitcoin_leg(3, true)),
                    usdt: Some(usdt_leg(3, true, true, false)),
                    paid_asset: Some("USDT"),
                },
            ),
        );
        poll_now(&f.app, at(2)).await;
        for (step, tx_alt) in [(3, tx_b), (4, tx_c)] {
            f.paykit.set_marketplace_status(
                invoice,
                usdt_status(
                    invoice,
                    deadline,
                    json!({
                        "tx_hash": tx_alt,
                        "observed_amount": TOTAL_USDT_UNITS.to_string(),
                        "confirmations": 220,
                        "amount_matched": true,
                        "paid_on_time": true,
                        "finalized": true,
                    }),
                ),
            );
            poll_now(&f.app, at(step)).await;
        }
    }

    // === Case (a): resolve `payment_settled` -> immediate finality promotion of A
    //     (NO `escalate_stale_usdt_finality` in between) + subsequent BTC re-poll ===
    let active_a = active_order(&f).await;
    let oid_a = active_a.order.order_id.clone();
    seed_open_second_rail_with_bc(&f, active_a.invoice, active_a.deadline, tx_b, tx_c).await;

    // Resolving `payment_settled` IMMEDIATELY archives second-rail refund and hands off
    // in place to `needs_review` `upstream_inconsistent` / `usdt_different_transfer` {B, C}.
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid_a),
        active_a.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        "0xbtc_refund_case_a",
        "ops-alice",
        at(5),
    )
    .await
    .expect("resolve payment_settled case a"));
    let q_a1 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after resolve case a");
    let item_a1 = q_a1
        .iter()
        .find(|item| item.order_id == uuid(&oid_a))
        .expect("immediate handoff to usdt_different_transfer");
    assert_eq!(item_a1.review_reason, "upstream_inconsistent");
    let obs_a1 = item_a1.observation.as_ref().expect("obs a1");
    assert_eq!(obs_a1["status"], json!("usdt_different_transfer"));
    assert_eq!(
        obs_a1["prior_resolution"]["note"],
        json!("0xbtc_refund_case_a")
    );
    let alts_a1 = obs_a1["alternate_transfers"].as_array().expect("alts a1");
    assert_eq!(alts_a1.len(), 2);
    assert!(alts_a1.iter().any(|e| e["txid"] == json!(tx_b)));
    assert!(alts_a1.iter().any(|e| e["txid"] == json!(tx_c)));

    // Verify `paykit_attempt_resolutions` has exact 1 archived `payment_settled` row (no duplicate).
    let sr_res_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2 AND review_reason = 'payment_settled'",
    )
    .bind(uuid(&oid_a))
    .bind(active_a.invoice)
    .fetch_one(&pool)
    .await
    .expect("sr audit count");
    assert_eq!(sr_res_count, 1);

    // Immediately promote original A to `final` (WITHOUT `escalate_stale_usdt_finality`)
    // while BTC second-rail is still present on the status response.
    f.paykit.set_marketplace_status(
        active_a.invoice,
        status_body(
            active_a.invoice,
            active_a.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(6, true)),
                usdt: Some(usdt_leg(220, true, true, true)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(6)).await;
    assert_eq!(
        facts(&pool, &oid_a).await.payment_finality.as_deref(),
        Some("final")
    );
    // Open `usdt_different_transfer` {B, C} MUST survive finality promotion AND BTC re-poll!
    let q_a2 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after immediate A finalization + BTC re-poll");
    let item_a2 = q_a2
        .iter()
        .find(|item| item.order_id == uuid(&oid_a))
        .expect("usdt_different_transfer must survive A promotion and BTC re-poll");
    assert_eq!(item_a2.review_reason, "upstream_inconsistent");
    assert_eq!(
        item_a2.observation.as_ref().expect("obs a2")["alternate_transfers"]
            .as_array()
            .expect("alts a2")
            .len(),
        2
    );
    // Resolve {B, C} cleanly; re-poll BTC second-rail -> MUST NOT reopen `payment_settled`!
    assert!(
        marketplace_service::paykit_attempts::resolve_needs_review_for_alternates(
            &pool,
            uuid(&oid_a),
            active_a.invoice,
            marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
            "refunded case a alternates B and C",
            None,
            &[
                marketplace_service::paykit_attempts::AlternateTransferRefund {
                    alternate_txid: tx_b.to_string(),
                    refund_tx_hash:
                        "0x5050505050505050505050505050505050505050505050505050505050505050"
                            .to_string(),
                },
                marketplace_service::paykit_attempts::AlternateTransferRefund {
                    alternate_txid: tx_c.to_string(),
                    refund_tx_hash:
                        "0x5051505150515051505150515051505150515051505150515051505150515051"
                            .to_string(),
                },
            ],
            "ops-alice",
            at(7),
        )
        .await
        .expect("resolve bc case a")
    );
    poll_now(&f.app, at(8)).await;
    let q_a3 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after resolving bc + BTC re-poll");
    assert!(
        q_a3.iter().all(|item| item.order_id != uuid(&oid_a)),
        "resolved second-rail BTC must never reopen payment_settled"
    );

    // === Case (b): finality promotion of A FIRST while `payment_settled` with {B, C} is OPEN,
    //     THEN `resolve_needs_review` on `payment_settled` -> immediate handoff to {B, C} ===
    let active_b = active_order(&f).await;
    let oid_b = active_b.order.order_id.clone();
    seed_open_second_rail_with_bc(&f, active_b.invoice, active_b.deadline, tx_b, tx_c).await;

    // Original A finalizes while `payment_settled` is still OPEN.
    f.paykit.set_marketplace_status(
        active_b.invoice,
        usdt_status(
            active_b.invoice,
            active_b.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, at(9)).await;
    assert_eq!(
        facts(&pool, &oid_b).await.payment_finality.as_deref(),
        Some("final")
    );
    // `payment_settled` is still open; now operator resolves it.
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid_b),
        active_b.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        "0xbtc_refund_case_b",
        "ops-bob",
        at(10),
    )
    .await
    .expect("resolve payment_settled after A final"));
    // Row MUST immediately hand off in place to open `usdt_different_transfer` {B, C}!
    let q_b1 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after case b handoff");
    let item_b1 = q_b1
        .iter()
        .find(|item| item.order_id == uuid(&oid_b))
        .expect("case b must hand off to open usdt_different_transfer");
    assert_eq!(item_b1.review_reason, "upstream_inconsistent");
    let obs_b1 = item_b1.observation.as_ref().expect("obs b1");
    assert_eq!(obs_b1["status"], json!("usdt_different_transfer"));
    assert_eq!(
        obs_b1["prior_resolution"]["note"],
        json!("0xbtc_refund_case_b")
    );
    assert_eq!(
        obs_b1["alternate_transfers"]
            .as_array()
            .expect("alts b1")
            .len(),
        2
    );
    // Confirmed alternates {B, C} refuse `Dismissed` and close via `Refunded`.
    assert!(
        marketplace_service::paykit_attempts::resolve_needs_review(
            &pool,
            uuid(&oid_b),
            active_b.invoice,
            marketplace_service::paykit_attempts::ReviewOutcome::Dismissed,
            "cannot dismiss confirmed case b alternates",
            "ops-bob",
            at(11),
        )
        .await
        .is_err(),
        "confirmed case b alternates must refuse Dismissed"
    );
    assert!(
        marketplace_service::paykit_attempts::resolve_needs_review_for_alternates(
            &pool,
            uuid(&oid_b),
            active_b.invoice,
            marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
            "refunded case b alternates B and C",
            None,
            &[
                marketplace_service::paykit_attempts::AlternateTransferRefund {
                    alternate_txid: tx_b.to_string(),
                    refund_tx_hash:
                        "0x8822882288228822882288228822882288228822882288228822882288228822"
                            .to_string(),
                },
                marketplace_service::paykit_attempts::AlternateTransferRefund {
                    alternate_txid: tx_c.to_string(),
                    refund_tx_hash:
                        "0x8823882388238823882388238823882388238823882388238823882388238823"
                            .to_string(),
                },
            ],
            "ops-bob",
            at(11),
        )
        .await
        .expect("resolve bc case b as refunded")
    );
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue empty after case b")
            .iter()
            .all(|item| item.order_id != uuid(&oid_b))
    );

    // === Case (c): pre-r7i already-resolved `payment_settled` row carrying nested {B, C}
    //     -> finality promotion (`apply_settled_status` AND `confirm_usdt_finality`) reopens {B, C} ===
    let active_c1 = active_order(&f).await;
    let oid_c1 = active_c1.order.order_id.clone();
    seed_open_second_rail_with_bc(&f, active_c1.invoice, active_c1.deadline, tx_b, tx_c).await;
    // Simulate a pre-r7i replica marking `payment_settled` directly `resolved` while leaving
    // nested `usdt_different_transfer` {B, C} inside `observation`.
    sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET state = 'resolved', resolution_outcome = 'refunded', \
             resolution_note = '0xpre_r7i_btc_refund_c1', \
             resolved_by = 'ops-legacy', resolved_at = $3 \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid_c1))
    .bind(active_c1.invoice)
    .bind(at(12))
    .execute(&pool)
    .await
    .expect("simulate pre-r7i resolved payment_settled c1");

    f.paykit.set_marketplace_status(
        active_c1.invoice,
        usdt_status(
            active_c1.invoice,
            active_c1.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, at(13)).await;
    assert_eq!(
        facts(&pool, &oid_c1).await.payment_finality.as_deref(),
        Some("final")
    );
    let q_c1 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after pre-r7i c1 promotion");
    let item_c1 = q_c1
        .iter()
        .find(|item| item.order_id == uuid(&oid_c1))
        .expect("apply_settled_status must reopen pre-r7i resolved payment_settled nested {B, C}");
    assert_eq!(item_c1.review_reason, "upstream_inconsistent");
    let obs_c1 = item_c1.observation.as_ref().expect("obs c1");
    assert_eq!(obs_c1["status"], json!("usdt_different_transfer"));
    assert_eq!(
        obs_c1["prior_resolution"]["note"],
        json!("0xpre_r7i_btc_refund_c1")
    );
    assert_eq!(
        obs_c1["alternate_transfers"]
            .as_array()
            .expect("alts c1")
            .len(),
        2
    );

    // Same defense-in-depth via `confirm_usdt_finality` on a second pre-r7i order.
    let active_c2 = active_order(&f).await;
    let oid_c2 = active_c2.order.order_id.clone();
    seed_open_second_rail_with_bc(&f, active_c2.invoice, active_c2.deadline, tx_b, tx_c).await;
    sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET state = 'resolved', resolution_outcome = 'refunded', \
             resolution_note = '0xpre_r7i_btc_refund_c2', \
             resolved_by = 'ops-legacy', resolved_at = $3 \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid_c2))
    .bind(active_c2.invoice)
    .bind(at(14))
    .execute(&pool)
    .await
    .expect("simulate pre-r7i resolved payment_settled c2");
    let c2_day8 = at(1) + Duration::days(8);
    assert!(marketplace_service::paykit_attempts::confirm_usdt_finality(
        &pool,
        uuid(&oid_c2),
        active_c2.invoice,
        "confirmed tx A final on Arbitrum",
        "ops-carol",
        c2_day8,
    )
    .await
    .expect("confirm_usdt_finality c2"));
    assert_eq!(
        facts(&pool, &oid_c2).await.payment_finality.as_deref(),
        Some("final")
    );
    let q_c2 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after confirm_usdt_finality c2");
    let item_c2 = q_c2
        .iter()
        .find(|item| item.order_id == uuid(&oid_c2))
        .expect("confirm_usdt_finality must reopen pre-r7i resolved payment_settled nested {B, C}");
    assert_eq!(item_c2.review_reason, "upstream_inconsistent");
    assert_eq!(
        item_c2.observation.as_ref().expect("obs c2")["alternate_transfers"]
            .as_array()
            .expect("alts c2")
            .len(),
        2
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn post_final_different_usdt_transfer_and_reappearing_replaced_tx_surface_review(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let tx_a = TX_HASH;
    let tx_b = "0xd1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1";
    let tx_c = "0xe2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2";

    // === Part (a): Transfer A settles and reaches `final`, then during 24-hour tail
    //     Paykit reports different USDT transfer B (first 0-conf, then finalized) ===
    let active_a = active_order(&f).await;
    let oid_a = active_a.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active_a.invoice,
        usdt_status(
            active_a.invoice,
            active_a.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(
        facts(&pool, &oid_a).await.payment_finality.as_deref(),
        Some("final")
    );

    // 1. 0-conf different USDT transfer B arrives during 24-hour observation tail.
    f.paykit.set_marketplace_status(
        active_a.invoice,
        status_body(
            active_a.invoice,
            active_a.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": tx_b,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 0,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": false,
                })),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(2)).await;
    // 2. Finalized different USDT transfer B arrives during 24-hour tail.
    f.paykit.set_marketplace_status(
        active_a.invoice,
        usdt_status(
            active_a.invoice,
            active_a.deadline,
            json!({
                "tx_hash": tx_b,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(3)).await;

    let (fin_a, amt_a, pay_amt_a, obs_a): (Option<String>, Option<i64>, i64, Value) =
        sqlx::query_as(
            "SELECT o.payment_finality, o.payment_amount_minor, p.amount_minor, o.paykit_observation \
             FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
        )
        .bind(&oid_a)
        .fetch_one(&pool)
        .await
        .expect("post-final order a");
    assert_eq!(fin_a.as_deref(), Some("final"));
    assert_eq!(obs_a["txid"], json!(tx_a));
    assert_eq!(amt_a, Some(TOTAL_USDT_UNITS as i64));
    assert_eq!(pay_amt_a, TOTAL_USDT_UNITS as i64);

    let q_a = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("post-final queue a");
    let item_a = q_a
        .iter()
        .find(|item| item.order_id == uuid(&oid_a))
        .expect("post-final different transfer B must open operator review");
    assert_eq!(item_a.review_reason, "upstream_inconsistent");
    let item_a_obs = item_a.observation.as_ref().expect("obs a");
    assert_eq!(item_a_obs["status"], json!("usdt_different_transfer"));
    assert_eq!(item_a_obs["original_txid"], json!(tx_a));
    assert_eq!(item_a_obs["alternate_txid"], json!(tx_b));
    assert_eq!(item_a_obs["alternate_finalized"], json!(true));

    // Resolving B suppresses repeat polls reporting B.
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid_a),
        active_a.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        "0x6060606060606060606060606060606060606060606060606060606060606060",
        "ops-alice",
        at(4),
    )
    .await
    .expect("resolve post-final B"));
    poll_now(&f.app, at(5)).await;
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue after resolving post-final B")
            .iter()
            .all(|item| item.order_id != uuid(&oid_a))
    );

    // === Part (b): Replacement B reaches `final` (with `replaced_txid == A`),
    //     then earlier reverted transfer A reappears during 24-hour tail ===
    let active_b = active_order(&f).await;
    let oid_b = active_b.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active_b.invoice,
        usdt_status(
            active_b.invoice,
            active_b.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(6)).await;
    f.paykit.set_marketplace_status(
        active_b.invoice,
        nothing_observed(active_b.invoice, active_b.deadline),
    );
    poll_now(&f.app, at(7)).await;
    assert_eq!(
        facts(&pool, &oid_b).await.payment_finality.as_deref(),
        Some("reverted")
    );
    f.paykit.set_marketplace_status(
        active_b.invoice,
        usdt_status(
            active_b.invoice,
            active_b.deadline,
            json!({
                "tx_hash": tx_b,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(8)).await;
    assert_eq!(
        facts(&pool, &oid_b).await.payment_finality.as_deref(),
        Some("final")
    );
    // Earlier reverted transfer A reappears during the 24-hour observation tail!
    f.paykit.set_marketplace_status(
        active_b.invoice,
        usdt_status(
            active_b.invoice,
            active_b.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, at(9)).await;

    let (fin_b, obs_b): (Option<String>, Value) = sqlx::query_as(
        "SELECT payment_finality, paykit_observation FROM orders WHERE id = $1::uuid",
    )
    .bind(&oid_b)
    .fetch_one(&pool)
    .await
    .expect("post-reappear order b");
    assert_eq!(fin_b.as_deref(), Some("final"));
    assert_eq!(obs_b["txid"], json!(tx_b));
    assert_eq!(obs_b["replaced_txid"], json!(tx_a));

    let q_b = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after A reappears");
    let item_b = q_b
        .iter()
        .find(|item| item.order_id == uuid(&oid_b))
        .expect("reappearing replaced transfer A must open operator review");
    assert_eq!(item_b.review_reason, "upstream_inconsistent");
    let item_b_obs = item_b.observation.as_ref().expect("obs b");
    assert_eq!(item_b_obs["status"], json!("usdt_different_transfer"));
    assert_eq!(item_b_obs["original_txid"], json!(tx_b));
    assert_eq!(item_b_obs["alternate_txid"], json!(tx_a));

    // === Part (c): Post-`final` poll reporting BOTH different USDT hash C AND
    //     second-rail Bitcoin simultaneously -> BOTH persisted in one tx ===
    let active_c = active_order(&f).await;
    let oid_c = active_c.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active_c.invoice,
        usdt_status(
            active_c.invoice,
            active_c.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, at(10)).await;
    assert_eq!(
        facts(&pool, &oid_c).await.payment_finality.as_deref(),
        Some("final")
    );
    f.paykit.set_marketplace_status(
        active_c.invoice,
        status_body(
            active_c.invoice,
            active_c.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(json!({
                    "tx_hash": tx_c,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 220,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(11)).await;
    let q_c1 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after simultaneous post-final USDT C + BTC");
    let item_c1 = q_c1
        .iter()
        .find(|item| item.order_id == uuid(&oid_c))
        .expect("simultaneous post-final review row");
    assert_eq!(item_c1.review_reason, "payment_settled");
    assert_eq!(
        item_c1.observation.as_ref().expect("obs c1")["usdt_different_transfer"]["alternate_txid"],
        json!(tx_c)
    );
    // Resolving `payment_settled` immediately hands off to open `usdt_different_transfer` for C.
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid_c),
        active_c.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        "0xbtc_refund_post_final_c",
        "ops-bob",
        at(12),
    )
    .await
    .expect("resolve post-final payment_settled c"));
    let q_c2 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after handing off post-final c");
    let item_c2 = q_c2
        .iter()
        .find(|item| item.order_id == uuid(&oid_c))
        .expect("handed-off post-final C review");
    assert_eq!(item_c2.review_reason, "upstream_inconsistent");
    assert_eq!(
        item_c2.observation.as_ref().expect("obs c2")["alternate_txid"],
        json!(tx_c)
    );

    // After `paykit_second_rail_at` is set AND `payment_finality == "final"`, a
    // distinct finalized USDT transfer D arriving within the 24-hour observation
    // tail MUST STILL be claimed and merged alongside C into `alternate_transfers`!
    let tx_d = "0xe3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3";
    f.paykit.set_marketplace_status(
        active_c.invoice,
        status_body(
            active_c.invoice,
            active_c.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(6, true)),
                usdt: Some(json!({
                    "tx_hash": tx_d,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 220,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(13)).await;
    let q_c3 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after post-final D with second_rail_at already set");
    let item_c3 = q_c3
        .iter()
        .find(|item| item.order_id == uuid(&oid_c))
        .expect("post-final D must merge into open review even when paykit_second_rail_at is set");
    assert_eq!(item_c3.review_reason, "upstream_inconsistent");
    let alts_c3 = item_c3.observation.as_ref().expect("obs c3")["alternate_transfers"]
        .as_array()
        .expect("alts c3");
    assert_eq!(alts_c3.len(), 2, "must retain both C and D: {alts_c3:?}");
    assert!(alts_c3.iter().any(|e| e["txid"] == json!(tx_c)));
    assert!(alts_c3.iter().any(|e| e["txid"] == json!(tx_d)));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn resolved_alternate_usdt_tx_does_not_flicker_back_into_active_open_review(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();
    let tx_b = "0xf1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1";
    let tx_c = "0xf2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2";
    let tx_d = "0xf3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3";

    // 1. Settle pending USDT A, observe B and C, resolve {B, C}.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    for (step, tx_alt) in [(2, tx_b), (3, tx_c)] {
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(
                active.invoice,
                active.deadline,
                json!({
                    "tx_hash": tx_alt,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 220,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                }),
            ),
        );
        poll_now(&f.app, at(step)).await;
    }
    assert!(
        marketplace_service::paykit_attempts::resolve_needs_review_for_alternates(
            &pool,
            uuid(&oid),
            active.invoice,
            marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
            "refunded {B, C}",
            None,
            &[
                marketplace_service::paykit_attempts::AlternateTransferRefund {
                    alternate_txid: tx_b.to_string(),
                    refund_tx_hash:
                        "0x7070707070707070707070707070707070707070707070707070707070707070"
                            .to_string(),
                },
                marketplace_service::paykit_attempts::AlternateTransferRefund {
                    alternate_txid: tx_c.to_string(),
                    refund_tx_hash:
                        "0x7071707170717071707170717071707170717071707170717071707170717071"
                            .to_string(),
                },
            ],
            "ops-alice",
            at(4),
        )
        .await
        .expect("resolve {B, C}")
    );

    // 2. New distinct transfer D arrives -> opens review with ONLY [D] and
    //    `resolved_alternate_txids: [B, C]`.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            json!({
                "tx_hash": tx_d,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(5)).await;

    // 3. Paykit flickers back to already-resolved B while D is open -> B MUST NOT re-append!
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            json!({
                "tx_hash": tx_b,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(6)).await;
    let q1 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after B flicker");
    assert_eq!(q1.len(), 1);
    let alts1 = q1[0].observation.as_ref().expect("obs1")["alternate_transfers"]
        .as_array()
        .expect("alts1");
    assert_eq!(
        alts1.len(),
        1,
        "already-resolved B must not re-append alongside open D: {alts1:?}"
    );
    assert_eq!(alts1[0]["txid"], json!(tx_d));

    // 4. Second-rail BTC confirms while D is open, carrying `resolved_alternate_txids: [B, C]`;
    //    Paykit flickers back to already-resolved C -> C MUST NOT re-append onto `payment_settled`!
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(json!({
                    "tx_hash": tx_c,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 220,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(7)).await;
    let q2 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after BTC + C flicker");
    assert_eq!(q2.len(), 1);
    assert_eq!(q2[0].review_reason, "payment_settled");
    let nested_alts = q2[0].observation.as_ref().expect("obs2")["usdt_different_transfer"]
        ["alternate_transfers"]
        .as_array()
        .expect("nested alts");
    assert_eq!(
        nested_alts.len(),
        1,
        "already-resolved C must not re-append onto open payment_settled: {nested_alts:?}"
    );
    assert_eq!(nested_alts[0]["txid"], json!(tx_d));

    // 5. Simulate an r7h-shaped legacy `payment_settled` row: strip outer and
    //    nested `resolved_alternate_txids` while retaining nested
    //    `usdt_different_transfer.prior_resolution` for {B, C}. Resolving
    //    `payment_settled` must harvest {B, C} before replacing `prior_resolution`
    //    so a subsequent B flicker STILL does not re-append alongside D!
    sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET observation = jsonb_set( \
             observation - 'resolved_alternate_txids', \
             '{usdt_different_transfer}', \
             (observation->'usdt_different_transfer') - 'resolved_alternate_txids', \
             true \
         ) \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .execute(&pool)
    .await
    .expect("strip resolved_alternate_txids to r7h shape");
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid),
        active.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        "0xbtc_refund_legacy_flicker",
        "ops-alice",
        at(8),
    )
    .await
    .expect("resolve legacy payment_settled"));
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            json!({
                "tx_hash": tx_b,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(9)).await;
    let q3 = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after legacy handoff + B flicker");
    assert_eq!(q3.len(), 1);
    assert_eq!(q3[0].review_reason, "upstream_inconsistent");
    let alts3 = q3[0].observation.as_ref().expect("obs3")["alternate_transfers"]
        .as_array()
        .expect("alts3");
    assert_eq!(
        alts3.len(),
        1,
        "legacy nested prior_resolution [B, C] must suppress B after handoff: {alts3:?}"
    );
    assert_eq!(alts3[0]["txid"], json!(tx_d));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn dismissed_usdt_finality_review_re_escalates_on_newer_finality_episode_while_refunded_stays_terminal(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;

    // === Part A: Dismissed finality review at t0 -> newer finality episode at t1 > t0
    //     -> at t1 + 7 days, `escalate_stale_usdt_finality` MUST re-escalate (returns 1)
    //     and reopen as `needs_review` with `prior_resolution` preserved ===
    let active_d = active_order(&f).await;
    let oid_d = active_d.order.order_id.clone();
    let base = at(1);
    f.paykit.set_marketplace_status(
        active_d.invoice,
        usdt_status(
            active_d.invoice,
            active_d.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, base).await;
    let day8 = base + Duration::days(8);
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(&pool, day8)
            .await
            .expect("first escalation"),
        1
    );
    // Resolve the first episode as `dismissed` at t0.
    let t0 = day8 + Duration::hours(1);
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid_d),
        active_d.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Dismissed,
        "transient rpc lag during episode 1",
        "ops-alice",
        t0,
    )
    .await
    .expect("dismiss episode 1"));
    // Repeat sweep on the SAME episode MUST return 0.
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(&pool, t0 + Duration::hours(1))
            .await
            .expect("same episode suppressed"),
        0
    );

    // Transfer subsequently disappears at t1 > t0, starting a NEW `reverted` finality episode.
    let t1 = t0 + Duration::hours(2);
    sqlx::query(
        "UPDATE orders SET payment_finality = 'reverted', payment_finality_at = $2, \
         revision = revision + 1, updated_at = $2 WHERE id = $1::uuid",
    )
    .bind(&oid_d)
    .bind(t1)
    .execute(&pool)
    .await
    .expect("start newer reverted episode at t1 > t0");

    // Before t1 + 7 days -> still 0.
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(&pool, t1 + Duration::days(6))
            .await
            .expect("before new 7d cutoff"),
        0
    );
    // At t1 + 7 days -> MUST re-escalate (returns 1) and reopen as `needs_review`!
    let t1_day7 = t1 + Duration::days(7);
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(&pool, t1_day7)
            .await
            .expect("re-escalate newer episode after prior dismissal"),
        1
    );
    let q = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue after re-escalation");
    let reopened = q
        .iter()
        .find(|item| item.order_id == uuid(&oid_d))
        .expect("reopened episode 2 review");
    assert_eq!(reopened.review_reason, "detected_unconfirmed");
    let obs = reopened.observation.as_ref().expect("reopened obs");
    assert_eq!(obs["status"], json!("usdt_finality_reverted"));
    assert_eq!(obs["prior_resolution"]["outcome"], json!("dismissed"));
    assert_eq!(
        obs["prior_resolution"]["note"],
        json!("transient rpc lag during episode 1")
    );
    // Immediate repeat sweep while open MUST return 0.
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(
            &pool,
            t1_day7 + Duration::hours(1),
        )
        .await
        .expect("repeat sweep while open returns 0"),
        0
    );

    // === Part B: Contrast: earlier `refunded` finality decision at t0 remains TERMINAL
    //     and MUST NOT re-escalate even on a newer finality episode at t1 + 7 days ===
    let active_r = active_order(&f).await;
    let oid_r = active_r.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active_r.invoice,
        usdt_status(
            active_r.invoice,
            active_r.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, base).await;
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(&pool, day8)
            .await
            .expect("first escalation refunded order"),
        1
    );
    assert!(marketplace_service::paykit_attempts::resolve_needs_review(
        &pool,
        uuid(&oid_r),
        active_r.invoice,
        marketplace_service::paykit_attempts::ReviewOutcome::Refunded,
        "0x8080808080808080808080808080808080808080808080808080808080808080",
        "ops-bob",
        t0,
    )
    .await
    .expect("refund episode 1"));
    sqlx::query(
        "UPDATE orders SET payment_finality = 'reverted', payment_finality_at = $2, \
         revision = revision + 1, updated_at = $2 WHERE id = $1::uuid",
    )
    .bind(&oid_r)
    .bind(t1)
    .execute(&pool)
    .await
    .expect("start newer reverted episode on refunded order");
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(&pool, t1_day7)
            .await
            .expect("refunded finality review must remain terminal"),
        0
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn operator_usdt_attempt_refund_enforces_nonzero_hash_and_cross_order_uniqueness_across_all_paths(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{
        resolve_needs_review, resolve_needs_review_with_refund_tx, ReviewOutcome,
    };

    let f = fixture(pool.clone(), Setup::both()).await;
    let base = at(1);
    let day8 = base + Duration::days(8);
    let tx_alt = "0x9191919191919191919191919191919191919191919191919191919191919191";
    let hash_h1 = "0xa1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1";
    let hash_h1_upper = "0xA1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1";
    let hash_h2 = "0xb2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2";
    let hash_h3 = "0xc3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3";
    let hash_h4 = "0xd4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4";

    // Order 1: stale `usdt_finality_pending` review.
    let active1 = active_order(&f).await;
    let oid1 = active1.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active1.invoice,
        usdt_status(
            active1.invoice,
            active1.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, base).await;
    assert_eq!(
        marketplace_service::workers::escalate_stale_usdt_finality(&pool, day8)
            .await
            .expect("escalate order1"),
        1
    );

    // Order 2: open `usdt_different_transfer` review.
    let active2 = active_order(&f).await;
    let oid2 = active2.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active2.invoice,
        usdt_status(
            active2.invoice,
            active2.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(2)).await;
    f.paykit.set_marketplace_status(
        active2.invoice,
        usdt_status(
            active2.invoice,
            active2.deadline,
            json!({
                "tx_hash": tx_alt,
                "observed_amount": TOTAL_USDT_UNITS.to_string(),
                "confirmations": 220,
                "amount_matched": true,
                "paid_on_time": true,
                "finalized": true,
            }),
        ),
    );
    poll_now(&f.app, at(3)).await;

    // Order 3: cancelled USDT order with confirmed destination for `refund.record_external`.
    let active3 = active_order(&f).await;
    let oid3 = active3.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active3.invoice,
        usdt_status(
            active3.invoice,
            active3.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, at(4)).await;
    let (st3, bd3) = confirm_refund_address(&f, &oid3, 9_901).await;
    assert_eq!(st3, StatusCode::OK, "confirm dest 3: {bd3}");
    sqlx::query(
        "UPDATE orders SET state = 'cancelled', revision = revision + 1 WHERE id = $1::uuid",
    )
    .bind(&oid3)
    .execute(&pool)
    .await
    .expect("cancel order3");

    // Order 4: underpaid USDT order in `manual_review` for `bitcoin/resolve`.
    let active4 = active_order(&f).await;
    let oid4 = active4.order.order_id.clone();
    let mut short_leg = usdt_leg(2, false, true, false);
    short_leg["observed_amount"] = json!((TOTAL_USDT_UNITS - 1_000_000).to_string());
    f.paykit.set_marketplace_status(
        active4.invoice,
        status_body(
            active4.invoice,
            active4.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(short_leg),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(5)).await;
    assert_eq!(payment_row(&pool, &oid4).await.0, "manual_review");
    let (st4, bd4) = confirm_refund_address(&f, &oid4, 9_902).await;
    assert_eq!(st4, StatusCode::OK, "confirm dest 4: {bd4}");

    // 1. Validation: missing, malformed, and all-zero hashes MUST be rejected on
    //    both `usdt_finality_pending` and `usdt_different_transfer` reviews.
    for bad in [
        "refunded manually",
        "0x1234",
        marketplace_service::refund_destination::ZERO_TRANSACTION_HASH,
        marketplace_service::refund_destination::ZERO_BARE_TRANSACTION_HASH,
    ] {
        assert!(
            resolve_needs_review(
                &pool,
                uuid(&oid1),
                active1.invoice,
                ReviewOutcome::Refunded,
                bad,
                "ops-alice",
                day8 + Duration::minutes(1),
            )
            .await
            .is_err(),
            "bad USDT refund reference `{bad}` must be rejected on usdt_finality_pending"
        );
        assert!(
            resolve_needs_review(
                &pool,
                uuid(&oid2),
                active2.invoice,
                ReviewOutcome::Refunded,
                bad,
                "ops-alice",
                day8 + Duration::minutes(1),
            )
            .await
            .is_err(),
            "bad USDT refund reference `{bad}` must be rejected on usdt_different_transfer"
        );
    }
    // Contradictory `--refund-tx` on `Dismissed` must be rejected.
    assert!(resolve_needs_review_with_refund_tx(
        &pool,
        uuid(&oid1),
        active1.invoice,
        ReviewOutcome::Dismissed,
        "dismissed with spurious hash",
        Some(hash_h1),
        "ops-alice",
        day8 + Duration::minutes(1),
    )
    .await
    .is_err());

    // 2. Resolve Order 1 via explicit `--refund-tx` (`H1`) + freeform note -> succeeds,
    //    stores normalized `refund_tx_hash = H1` in exact 1 `paykit_attempt_resolutions` row.
    assert!(resolve_needs_review_with_refund_tx(
        &pool,
        uuid(&oid1),
        active1.invoice,
        ReviewOutcome::Refunded,
        "returned buyer funds on Arbitrum",
        Some(hash_h1),
        "ops-alice",
        day8 + Duration::minutes(2),
    )
    .await
    .expect("resolve order1 with explicit refund_tx_hash"));
    let stored_hashes: Vec<Option<String>> = sqlx::query_scalar(
        "SELECT refund_tx_hash FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid1))
    .bind(active1.invoice)
    .fetch_all(&pool)
    .await
    .expect("stored refund hashes");
    assert_eq!(stored_hashes, vec![Some(hash_h1.to_string())]);

    // 3. `H1` (even uppercase!) MUST now be rejected across ALL 3 paths on other orders:
    //    (i) Order 2 `resolve_needs_review(Refunded)`
    assert!(
        resolve_needs_review(
            &pool,
            uuid(&oid2),
            active2.invoice,
            ReviewOutcome::Refunded,
            hash_h1_upper,
            "ops-alice",
            day8 + Duration::minutes(3),
        )
        .await
        .is_err(),
        "duplicate H1 across operator reviews on different orders must be rejected"
    );
    //    (ii) Order 3 `refund.record_external`
    let rev3 = facts(&pool, &oid3).await.revision;
    let (ext_dup_st, ext_dup_bd) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            &oid3,
            rev3,
            json!({ "amount_minor": TOTAL_CENTS, "transaction_id": hash_h1 }),
            9_903,
        ),
    )
    .await;
    assert_eq!(ext_dup_st, StatusCode::UNPROCESSABLE_ENTITY, "{ext_dup_bd}");
    assert_eq!(
        ext_dup_bd["error"]["reason"],
        json!("refund_transaction_already_recorded")
    );
    //    (iii) Order 4 `bitcoin/resolve` (`outcome = refunded`)
    let (br_dup_st, br_dup_bd) = resolve_call(
        &f.app,
        &f.seller.token,
        &oid4,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": hash_h1 }),
    )
    .await;
    assert_eq!(br_dup_st, StatusCode::UNPROCESSABLE_ENTITY, "{br_dup_bd}");
    assert_eq!(
        br_dup_bd["error"]["reason"],
        json!("invalid_refund_reference")
    );

    // 4. Reverse directions: `refund.record_external` (H2) AND `bitcoin/resolve` (H3)
    //    each block `resolve_needs_review(Refunded)` on Order 2!
    let (ext_ok_st, ext_ok_bd) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            &oid3,
            rev3,
            json!({ "amount_minor": TOTAL_CENTS, "transaction_id": hash_h2 }),
            9_904,
        ),
    )
    .await;
    assert_eq!(ext_ok_st, StatusCode::OK, "order3 record H2: {ext_ok_bd}");
    assert!(
        resolve_needs_review(
            &pool,
            uuid(&oid2),
            active2.invoice,
            ReviewOutcome::Refunded,
            hash_h2,
            "ops-alice",
            day8 + Duration::minutes(4),
        )
        .await
        .is_err(),
        "H2 from refund.record_external must block operator USDT review refund on Order 2"
    );

    let (br_ok_st, br_ok_bd) = resolve_call(
        &f.app,
        &f.seller.token,
        &oid4,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": hash_h3 }),
    )
    .await;
    assert_eq!(
        br_ok_st,
        StatusCode::OK,
        "order4 bitcoin/resolve H3: {br_ok_bd}"
    );
    assert!(
        resolve_needs_review(
            &pool,
            uuid(&oid2),
            active2.invoice,
            ReviewOutcome::Refunded,
            hash_h3,
            "ops-alice",
            day8 + Duration::minutes(5),
        )
        .await
        .is_err(),
        "H3 from bitcoin/resolve must block operator USDT review refund on Order 2"
    );

    // Fresh nonzero H4 succeeds on Order 2!
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid2),
        active2.invoice,
        ReviewOutcome::Refunded,
        hash_h4,
        "ops-alice",
        day8 + Duration::minutes(6),
    )
    .await
    .expect("fresh H4 resolves Order 2"));

    // 5. Bitcoin second-rail (`payment_settled` with BTC on a USDT order) still accepts
    //    a non-EVM Bitcoin refund reference while still rejecting all-zero sentinel hashes.
    let active5 = active_order(&f).await;
    let oid5 = active5.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active5.invoice,
        usdt_status(
            active5.invoice,
            active5.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(6)).await;
    f.paykit.set_marketplace_status(
        active5.invoice,
        status_body(
            active5.invoice,
            active5.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(3, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(7)).await;
    assert!(
        resolve_needs_review(
            &pool,
            uuid(&oid5),
            active5.invoice,
            ReviewOutcome::Refunded,
            marketplace_service::refund_destination::ZERO_BARE_TRANSACTION_HASH,
            "ops-bob",
            at(8),
        )
        .await
        .is_err(),
        "all-zero bare hash must be refused even on BTC second-rail refund"
    );
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid5),
        active5.invoice,
        ReviewOutcome::Refunded,
        "btc-onchain-refund-tx-ref-12345",
        "ops-bob",
        at(8),
    )
    .await
    .expect("BTC second-rail refund must not require EVM 0x hash"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn terminal_late_money_and_closed_unpaid_current_attempts_transition_to_needs_review_for_second_rail_different_transfer_and_stale_finality(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{list_needs_review, verify_due_released_attempts};
    use marketplace_service::workers::escalate_stale_usdt_finality;

    let f = fixture(pool.clone(), Setup::both()).await;
    let client = f
        .app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
        .expect("paykit client");

    let usdt_leg_tx = |tx_hash: &str, confirmations: u32, finalized: bool| {
        let mut leg = usdt_leg(confirmations, true, true, finalized);
        leg["tx_hash"] = json!(tx_hash);
        leg
    };

    // 1. End-to-end real `route_released_settlement`: a released BTC attempt is
    //    restored as the order's current invoice with `paykit_superseded_attempts.state = 'late_money'`,
    //    accepted as paid by the seller, and later receives second-rail USDT money.
    //    `flag_second_rail` MUST transition `(order_id, first)` from `late_money`
    //    to `needs_review` (`payment_settled`), preserve `prior_attempt.state == "late_money"`,
    //    and surface the row in `list_needs_review`.
    let order1 = checkout_usd(&f).await;
    let oid1 = order1.order_id.clone();
    let (st, bd) = bind(&f, &oid1, "paykit").await;
    assert_eq!(st, StatusCode::OK, "bind1: {bd}");
    let inv1 = facts(&pool, &oid1)
        .await
        .paykit_invoice_id
        .expect("first invoice");
    f.paykit.fail_commands_with(409, "invoice_finalized");
    drain(&f).await;
    f.paykit.clear_command_failure();
    let (st, bd) = bind(&f, &oid1, "paykit").await;
    assert_eq!(st, StatusCode::OK, "bind2: {bd}");
    drain(&f).await;

    let dl1 = at(1) + Duration::minutes(30);
    f.paykit.set_marketplace_status(
        inv1,
        status_body(
            inv1,
            dl1,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    let routed = verify_due_released_attempts(&f.app.state, client, at(1))
        .await
        .expect("verify released attempts");
    assert_eq!(routed, 1, "released BTC attempt must be routed");
    assert_eq!(facts(&pool, &oid1).await.paykit_invoice_id, Some(inv1));
    let pre_state1: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid1))
    .bind(inv1)
    .fetch_one(&pool)
    .await
    .expect("read late_money state");
    assert_eq!(pre_state1, "late_money");

    // Seller accepts late settlement as paid (`payments.state = 'confirmed'`),
    // leaving `(oid1, inv1)` in `paykit_superseded_attempts` with `state = 'late_money'`.
    let (res_st, res_bd) = resolve_call(
        &f.app,
        &f.seller.token,
        &oid1,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(res_st, StatusCode::OK, "resolve paid: {res_bd}");

    // Second-rail USDT arrives on restored invoice `inv1`.
    let tx1 = "0x1111aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111aaaa";
    f.paykit.set_marketplace_status(
        inv1,
        status_body(
            inv1,
            dl1,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg_tx(tx1, 3, false)),
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_now(&f.app, at(3)).await;
    let (st1, reason1, obs1): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid1))
    .bind(inv1)
    .fetch_one(&pool)
    .await
    .expect("read order1 attempt");
    assert_eq!(st1, "needs_review");
    assert_eq!(reason1.as_deref(), Some("payment_settled"));
    assert_eq!(obs1["prior_attempt"]["state"], json!("late_money"));

    // 2. `closed_unpaid` current attempt receives second-rail BTC money:
    //    must also transition to `needs_review` (`payment_settled`) and preserve prior state.
    let active2 = active_order(&f).await;
    let oid2 = active2.order.order_id.clone();
    let tx2 = "0x2222bbbb2222bbbb2222bbbb2222bbbb2222bbbb2222bbbb2222bbbb2222bbbb";
    f.paykit.set_marketplace_status(
        active2.invoice,
        status_body(
            active2.invoice,
            active2.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg_tx(tx2, 2, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(4)).await;
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, closed_at, observation) \
         VALUES ($1, $2, 'upstream', $3, 'op-closed-unpaid', 3600, 'USD', 10000, $4, \
                 'closed_unpaid', $4, '{\"status\":\"unpaid\"}'::jsonb)",
    )
    .bind(uuid(&oid2))
    .bind(active2.invoice)
    .bind(Uuid::new_v4())
    .bind(at(4))
    .execute(&pool)
    .await
    .expect("seed closed_unpaid current attempt");
    f.paykit.set_marketplace_status(
        active2.invoice,
        status_body(
            active2.invoice,
            active2.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: Some(usdt_leg_tx(tx2, 3, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(5)).await;
    let (st2, reason2, obs2): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid2))
    .bind(active2.invoice)
    .fetch_one(&pool)
    .await
    .expect("read order2 attempt");
    assert_eq!(st2, "needs_review");
    assert_eq!(reason2.as_deref(), Some("payment_settled"));
    assert_eq!(obs2["prior_attempt"]["state"], json!("closed_unpaid"));

    // 3. `late_money` current USDT attempt later observes a DIFFERENT USDT
    //    transfer hash: `flag_different_usdt_transfer` transitions it to
    //    `needs_review` (`upstream_inconsistent` / `usdt_different_transfer`).
    let active3 = active_order(&f).await;
    let oid3 = active3.order.order_id.clone();
    let tx3 = "0x3333cccc3333cccc3333cccc3333cccc3333cccc3333cccc3333cccc3333cccc";
    let tx3_alt = "0x4444dddd4444dddd4444dddd4444dddd4444dddd4444dddd4444dddd4444dddd";
    f.paykit.set_marketplace_status(
        active3.invoice,
        status_body(
            active3.invoice,
            active3.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg_tx(tx3, 2, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(6)).await;
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, closed_at, observation) \
         VALUES ($1, $2, 'upstream', $3, 'op-late-money-3', 3600, 'USD', 10000, $4, \
                 'late_money', $4, '{\"status\":\"confirmed\"}'::jsonb)",
    )
    .bind(uuid(&oid3))
    .bind(active3.invoice)
    .bind(Uuid::new_v4())
    .bind(at(6))
    .execute(&pool)
    .await
    .expect("seed late_money current attempt on order 3");
    f.paykit.set_marketplace_status(
        active3.invoice,
        status_body(
            active3.invoice,
            active3.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg_tx(tx3_alt, 2, true)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(7)).await;
    let (st3, reason3, obs3): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid3))
    .bind(active3.invoice)
    .fetch_one(&pool)
    .await
    .expect("read order3 attempt");
    assert_eq!(st3, "needs_review");
    assert_eq!(reason3.as_deref(), Some("upstream_inconsistent"));
    assert_eq!(obs3["status"], json!("usdt_different_transfer"));
    assert_eq!(obs3["prior_attempt"]["state"], json!("late_money"));

    // 4. `late_money` AND `closed_unpaid` current USDT attempts stay unfinalized
    //    past day 7: `escalate_stale_usdt_finality` discovers BOTH and transitions
    //    them to `needs_review` (`detected_unconfirmed` / `usdt_finality_pending`).
    let active4 = active_order(&f).await;
    let oid4 = active4.order.order_id.clone();
    let tx4 = "0x5555eeee5555eeee5555eeee5555eeee5555eeee5555eeee5555eeee5555eeee";
    f.paykit.set_marketplace_status(
        active4.invoice,
        status_body(
            active4.invoice,
            active4.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg_tx(tx4, 2, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(8)).await;
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, closed_at, observation) \
         VALUES ($1, $2, 'upstream', $3, 'op-late-money-4', 3600, 'USD', 10000, $4, \
                 'late_money', $4, '{\"status\":\"confirmed\"}'::jsonb)",
    )
    .bind(uuid(&oid4))
    .bind(active4.invoice)
    .bind(Uuid::new_v4())
    .bind(at(8))
    .execute(&pool)
    .await
    .expect("seed late_money current attempt on order 4");

    let active5 = active_order(&f).await;
    let oid5 = active5.order.order_id.clone();
    let tx5 = "0x6666ffff6666ffff6666ffff6666ffff6666ffff6666ffff6666ffff6666ffff";
    f.paykit.set_marketplace_status(
        active5.invoice,
        status_body(
            active5.invoice,
            active5.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg_tx(tx5, 2, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, at(8)).await;
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, closed_at, observation) \
         VALUES ($1, $2, 'upstream', $3, 'op-closed-unpaid-5', 3600, 'USD', 10000, $4, \
                 'closed_unpaid', $4, '{\"status\":\"unpaid\"}'::jsonb)",
    )
    .bind(uuid(&oid5))
    .bind(active5.invoice)
    .bind(Uuid::new_v4())
    .bind(at(8))
    .execute(&pool)
    .await
    .expect("seed closed_unpaid current attempt on order 5");

    let day8 = at(8) + Duration::days(8);
    let escalated = escalate_stale_usdt_finality(&pool, day8)
        .await
        .expect("escalate stale usdt finality");
    assert!(
        escalated >= 2,
        "stale late_money and closed_unpaid USDT orders must both be escalated (got {escalated})"
    );
    for (oid, inv, expected_prior) in [
        (&oid4, active4.invoice, "late_money"),
        (&oid5, active5.invoice, "closed_unpaid"),
    ] {
        let (st, reason, obs): (String, Option<String>, Value) = sqlx::query_as(
            "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
             WHERE order_id = $1 AND invoice_id = $2",
        )
        .bind(uuid(oid))
        .bind(inv)
        .fetch_one(&pool)
        .await
        .expect("read escalated attempt");
        assert_eq!(st, "needs_review");
        assert_eq!(reason.as_deref(), Some("detected_unconfirmed"));
        assert_eq!(obs["status"], json!("usdt_finality_pending"));
        assert_eq!(obs["prior_attempt"]["state"], json!(expected_prior));
    }

    // All 5 orders appear in the operator review queue!
    let queue = list_needs_review(&pool).await.expect("list needs review");
    for expected_oid in [&oid1, &oid2, &oid3, &oid4, &oid5] {
        assert!(
            queue.iter().any(|row| row.order_id == uuid(expected_oid)),
            "order {expected_oid} must appear in list_needs_review"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_paykit_final_response_cannot_promote_reverted_usdt_payment_to_final(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();

    // 1. Settle paid USDT order with `payment_finality = 'pending'` at t0.
    let t0 = at(1);
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, t0).await;
    assert_eq!(
        facts(&pool, &oid).await.payment_finality.as_deref(),
        Some("pending")
    );

    // 2. Worker A claims at t1 = t0 + 60s and receives a `final` observation
    //    for the original transfer, then pauses BEFORE committing to Postgres.
    let t1 = t0 + Duration::seconds(60);
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    let prior_calls = f
        .paykit
        .calls()
        .iter()
        .filter(|call| {
            call.path == "/marketplace/payment-requests/status"
                && call.body["invoice_id"] == json!(active.invoice)
        })
        .count();
    let gate_a = f.paykit.hold_marketplace_status(active.invoice);
    let state_a = f.app.state.clone();
    let worker_a = tokio::spawn(async move {
        let paykit = state_a
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref())
            .expect("paykit client");
        marketplace_service::workers::verify_due_paykit_payments(&state_a, paykit, t1).await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        f.paykit
            .wait_for_marketplace_status_requests(active.invoice, prior_calls + 1),
    )
    .await
    .expect("worker A received final body and paused at barrier");

    // 3. While Worker A is paused with its stale `final` body, Worker B runs at
    //    t2 = t1 + 60s, receives a non-included/disappeared response for that
    //    same transfer, and writes `payment_finality = 'reverted'`.
    let t2 = t1 + Duration::seconds(60);
    f.paykit.clear_marketplace_status_rendezvous();
    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, t2).await;
    assert_eq!(
        facts(&pool, &oid).await.payment_finality.as_deref(),
        Some("reverted"),
        "Worker B must record reverted"
    );

    // 4. Release Worker A: its stale `final` response MUST be fenced so
    //    `orders.payment_finality` stays `'reverted'` (NOT `'final'`) and
    //    `paykit_last_check_completed_at` stays at t2!
    gate_a.wait().await;
    worker_a
        .await
        .expect("worker A join")
        .expect("worker A returns Ok");
    assert_eq!(
        facts(&pool, &oid).await.payment_finality.as_deref(),
        Some("reverted"),
        "stale final response from Worker A must NEVER promote a reverted transfer to final"
    );
    let completed_after_a: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT paykit_last_check_completed_at FROM orders WHERE id = $1::uuid")
            .bind(&oid)
            .fetch_one(&pool)
            .await
            .expect("completed_at after worker A");
    assert_eq!(
        completed_after_a.map(|ts| ts.timestamp_micros()),
        Some(t2.timestamp_micros())
    );

    // 5. Also verify same-timestamp fence: Worker A2 claims at t3 = t2 + 60s
    //    while `pending`, pauses with `final`, another writer writes `reverted`
    //    at the EXACT SAME timestamp t3, and Worker A2 MUST still be fenced!
    let t3 = t2 + Duration::seconds(60);
    // Move order back to `pending` cleanly via a fresh poll at t2 + 30s first.
    let t2_5 = t2 + Duration::seconds(30);
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, t2_5).await;
    assert_eq!(
        facts(&pool, &oid).await.payment_finality.as_deref(),
        Some("pending")
    );
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    let prior_calls_2 = f
        .paykit
        .calls()
        .iter()
        .filter(|call| {
            call.path == "/marketplace/payment-requests/status"
                && call.body["invoice_id"] == json!(active.invoice)
        })
        .count();
    let gate_a2 = f.paykit.hold_marketplace_status(active.invoice);
    let state_a2 = f.app.state.clone();
    let worker_a2 = tokio::spawn(async move {
        let paykit = state_a2
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref())
            .expect("paykit client");
        marketplace_service::workers::verify_due_paykit_payments(&state_a2, paykit, t3).await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        f.paykit
            .wait_for_marketplace_status_requests(active.invoice, prior_calls_2 + 1),
    )
    .await
    .expect("worker A2 paused at barrier");
    // Concurrent revert written at the exact same timestamp t3!
    sqlx::query(
        "UPDATE orders SET payment_finality = 'reverted', payment_finality_at = $2, \
         paykit_last_check_completed_at = GREATEST(COALESCE(paykit_last_check_completed_at, $2), $2), \
         revision = revision + 1, updated_at = $2 \
         WHERE id = $1::uuid",
    )
    .bind(&oid)
    .bind(t3)
    .execute(&pool)
    .await
    .expect("same-timestamp revert");
    gate_a2.wait().await;
    worker_a2
        .await
        .expect("worker A2 join")
        .expect("worker A2 Ok");
    assert_eq!(
        facts(&pool, &oid).await.payment_finality.as_deref(),
        Some("reverted"),
        "same-timestamp stale final response must also be fenced when order became reverted"
    );

    // 6. A genuinely fresh poll started AFTER `reverted` (at t4 = t3 + 60s)
    //    observing a finalized transfer still promotes cleanly to `'final'`!
    let t4 = t3 + Duration::seconds(60);
    f.paykit.clear_marketplace_status_rendezvous();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, t4).await;
    assert_eq!(
        facts(&pool, &oid).await.payment_finality.as_deref(),
        Some("final"),
        "fresh poll after reverted must promote cleanly to final"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_different_transfer_refuses_dismissed_for_confirmed_or_unknown_alternates_and_permits_explicit_zero_conf(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{
        list_needs_review, resolve_needs_review, ReviewOutcome,
    };

    let f = fixture(pool.clone(), Setup::both()).await;
    let usdt_leg_tx = |tx_hash: &str, confirmations: u32, finalized: bool| {
        let mut leg = usdt_leg(confirmations, true, true, finalized);
        leg["tx_hash"] = json!(tx_hash);
        leg
    };

    // Helper: create a settled pending USDT order on TX_HASH, then observe one
    // alternate USDT transfer with specified `(tx, confirmations, finalized)`.
    async fn seed_alt(
        f: &Fixture,
        alt_tx: &str,
        confirmations: u32,
        finalized: bool,
    ) -> (String, Uuid, DateTime<Utc>) {
        let mut alt_leg = usdt_leg(confirmations, true, true, finalized);
        alt_leg["tx_hash"] = json!(alt_tx);
        let active = active_order(f).await;
        let oid = active.order.order_id.clone();
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(
                active.invoice,
                active.deadline,
                usdt_leg(2, true, true, false),
            ),
        );
        poll_now(&f.app, at(1)).await;
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(alt_leg),
                    paid_asset: (confirmations > 0).then_some("USDT"),
                },
            ),
        );
        poll_now(&f.app, at(2)).await;
        (oid, active.invoice, active.deadline)
    }

    // (a) Finalized alternate USDT transfer -> REFUSES `Dismissed`, succeeds on `Refunded` + valid hash.
    let alt_final = "0xaa01aa01aa01aa01aa01aa01aa01aa01aa01aa01aa01aa01aa01aa01aa01aa01";
    let refund_a = "0xbb01bb01bb01bb01bb01bb01bb01bb01bb01bb01bb01bb01bb01bb01bb01bb01";
    let (oid_a, inv_a, _) = seed_alt(&f, alt_final, 200, true).await;
    let err_a = resolve_needs_review(
        &pool,
        uuid(&oid_a),
        inv_a,
        ReviewOutcome::Dismissed,
        "attempting to dismiss finalized alternate",
        "ops-alice",
        at(3),
    )
    .await
    .expect_err("finalized alternate USDT transfer MUST refuse Dismissed");
    assert!(
        err_a.to_string().contains("refunded"),
        "expected refunded-required error, got: {err_a}"
    );
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid_a),
        inv_a,
        ReviewOutcome::Refunded,
        refund_a,
        "ops-alice",
        at(3),
    )
    .await
    .expect("refunded with valid Arbitrum hash succeeds"));

    // (b) Included unfinalized (1-conf) alternate USDT transfer -> REFUSES `Dismissed`, succeeds on `Refunded`.
    let alt_inc = "0xaa02aa02aa02aa02aa02aa02aa02aa02aa02aa02aa02aa02aa02aa02aa02aa02";
    let refund_b = "0xbb02bb02bb02bb02bb02bb02bb02bb02bb02bb02bb02bb02bb02bb02bb02bb02";
    let (oid_b, inv_b, _) = seed_alt(&f, alt_inc, 1, false).await;
    assert!(
        resolve_needs_review(
            &pool,
            uuid(&oid_b),
            inv_b,
            ReviewOutcome::Dismissed,
            "attempting to dismiss included 1-conf alternate",
            "ops-alice",
            at(3),
        )
        .await
        .is_err(),
        "included 1-conf alternate USDT transfer MUST refuse Dismissed"
    );
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid_b),
        inv_b,
        ReviewOutcome::Refunded,
        refund_b,
        "ops-alice",
        at(3),
    )
    .await
    .expect("refunded with valid Arbitrum hash succeeds"));

    // (c) Unknown-confirmation legacy/partial `usdt_different_transfer` -> FAILS CLOSED on `Dismissed`.
    let alt_legacy = "0xaa03aa03aa03aa03aa03aa03aa03aa03aa03aa03aa03aa03aa03aa03aa03aa03";
    let (oid_c, inv_c, _) = seed_alt(&f, alt_legacy, 0, false).await;
    // Strip confirmation/finalized fields to mimic a partial legacy observation.
    sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET observation = jsonb_build_object( \
             'status', 'usdt_different_transfer', \
             'original_txid', $3, \
             'alternate_txid', $4 \
         ) \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid_c))
    .bind(inv_c)
    .bind(TX_HASH)
    .bind(alt_legacy)
    .execute(&pool)
    .await
    .expect("write partial legacy observation");
    assert!(
        resolve_needs_review(
            &pool,
            uuid(&oid_c),
            inv_c,
            ReviewOutcome::Dismissed,
            "attempting to dismiss unknown-confirmation legacy row",
            "ops-alice",
            at(3),
        )
        .await
        .is_err(),
        "unknown-confirmation legacy usdt_different_transfer MUST fail closed on Dismissed"
    );

    // (d) Explicitly 0-confirmation / unincluded alternate USDT transfer -> PERMITS `Dismissed`!
    let alt_zero = "0xaa04aa04aa04aa04aa04aa04aa04aa04aa04aa04aa04aa04aa04aa04aa04aa04";
    let (oid_d, inv_d, _) = seed_alt(&f, alt_zero, 0, false).await;
    // Verify the written observation explicitly recorded `included = false` and `status = "unconfirmed"`.
    let obs_d: Value = sqlx::query_scalar(
        "SELECT observation FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid_d))
    .bind(inv_d)
    .fetch_one(&pool)
    .await
    .expect("load obs_d");
    assert_eq!(obs_d["alternate_included"], json!(false));
    assert_eq!(obs_d["alternate_status"], json!("unconfirmed"));
    assert_eq!(obs_d["alternate_transfers"][0]["included"], json!(false));
    assert_eq!(
        obs_d["alternate_transfers"][0]["status"],
        json!("unconfirmed")
    );
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid_d),
        inv_d,
        ReviewOutcome::Dismissed,
        "verified 0-conf alternate never included on Arbitrum",
        "ops-alice",
        at(3),
    )
    .await
    .expect("explicitly 0-conf unincluded alternate MUST permit Dismissed"));

    // (e) Mixed array `[0-conf alt_e1, 1-conf alt_e2]` -> REFUSES `Dismissed` (any confirmed blocks dismissal)!
    let alt_e1 = "0xaa05aa05aa05aa05aa05aa05aa05aa05aa05aa05aa05aa05aa05aa05aa05aa05";
    let alt_e2 = "0xaa06aa06aa06aa06aa06aa06aa06aa06aa06aa06aa06aa06aa06aa06aa06aa06";
    let refund_e = "0xbb05bb05bb05bb05bb05bb05bb05bb05bb05bb05bb05bb05bb05bb05bb05bb05";
    let (oid_e, inv_e, dl_e) = seed_alt(&f, alt_e1, 0, false).await;
    f.paykit.set_marketplace_status(
        inv_e,
        usdt_status(inv_e, dl_e, usdt_leg_tx(alt_e2, 1, false)),
    );
    poll_now(&f.app, at(3)).await;
    assert!(
        resolve_needs_review(
            &pool,
            uuid(&oid_e),
            inv_e,
            ReviewOutcome::Dismissed,
            "attempting to dismiss mixed 0-conf + 1-conf alternates",
            "ops-alice",
            at(4),
        )
        .await
        .is_err(),
        "mixed array containing any 1-conf alternate MUST refuse Dismissed"
    );
    assert!(
        marketplace_service::paykit_attempts::resolve_needs_review_for_alternates(
            &pool,
            uuid(&oid_e),
            inv_e,
            ReviewOutcome::Refunded,
            "refunded 1-conf alternate before dismissing remaining 0-conf alternate",
            None,
            &[
                marketplace_service::paykit_attempts::AlternateTransferRefund {
                    alternate_txid: alt_e2.to_string(),
                    refund_tx_hash: refund_e.to_string(),
                }
            ],
            "ops-alice",
            at(4),
        )
        .await
        .expect("partial refund of 1-conf alternate succeeds")
    );
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid_e),
        inv_e,
        ReviewOutcome::Dismissed,
        "remaining 0-conf alternate cleanly dismissed after refunding 1-conf alternate",
        "ops-alice",
        at(5),
    )
    .await
    .expect("mixed array closes cleanly once 1-conf alternate is refunded and 0-conf dismissed"));

    // Confirm resolved rows left the review queue while unclosed legacy row C stayed open.
    let queue = list_needs_review(&pool).await.expect("list needs review");
    assert!(queue.iter().any(|row| row.order_id == uuid(&oid_c)));
    for closed in [&oid_a, &oid_b, &oid_d, &oid_e] {
        assert!(queue.iter().all(|row| row.order_id != uuid(closed)));
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_initial_usdt_settlement_dual_rail_and_detected_polls_are_fenced_after_newer_undetected_check(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;

    // Helper: run Poll A at `t1` with `stale_body`, hold it at the HTTP barrier
    // before DB locks, run Poll B at `t2` with `nothing_observed` to completion,
    // then release Poll A.
    async fn run_stale_over_undetected(
        f: &Fixture,
        invoice: Uuid,
        deadline: DateTime<Utc>,
        stale_body: Value,
        t1: DateTime<Utc>,
        t2: DateTime<Utc>,
    ) {
        f.paykit.set_marketplace_status(invoice, stale_body);
        let prior_calls = f
            .paykit
            .calls()
            .iter()
            .filter(|call| {
                call.path == "/marketplace/payment-requests/status"
                    && call.body["invoice_id"] == json!(invoice)
            })
            .count();
        let gate_a = f.paykit.hold_marketplace_status(invoice);
        let state_a = f.app.state.clone();
        let worker_a = tokio::spawn(async move {
            let paykit = state_a
                .payments
                .as_ref()
                .and_then(|payments| payments.paykit.as_ref())
                .expect("paykit client");
            marketplace_service::workers::verify_due_paykit_payments(&state_a, paykit, t1).await
        });
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            f.paykit
                .wait_for_marketplace_status_requests(invoice, prior_calls + 1),
        )
        .await
        .expect("poll A paused at HTTP barrier");

        // Poll B runs after the poll interval with newer `Undetected` response
        // and stamps `paykit_last_check_completed_at = t2`.
        f.paykit.clear_marketplace_status_rendezvous();
        f.paykit
            .set_marketplace_status(invoice, nothing_observed(invoice, deadline));
        poll_now(&f.app, t2).await;

        // Release stale Poll A.
        gate_a.wait().await;
        worker_a
            .await
            .expect("poll A join")
            .expect("poll A returns Ok");
    }

    let t1 = at(1);
    let t2 = t1 + Duration::seconds(60);
    let t3 = t2 + Duration::seconds(60);

    // Part A: Exact Kimi Pass 2 P1 sequence on `apply_confirmed_paykit_payment`
    // (`record_settlement_rail` on initial USDT settlement).
    let active_a = active_order(&f).await;
    let oid_a = active_a.order.order_id.clone();
    run_stale_over_undetected(
        &f,
        active_a.invoice,
        active_a.deadline,
        usdt_status(
            active_a.invoice,
            active_a.deadline,
            usdt_leg(220, true, true, true),
        ),
        t1,
        t2,
    )
    .await;

    let facts_a = facts(&pool, &oid_a).await;
    assert_eq!(
        facts_a.state, "pending_payment",
        "stale initial USDT finalized response MUST NOT confirm the order"
    );
    assert_eq!(
        facts_a.payment_finality, None,
        "stale initial USDT finalized response MUST NOT set terminal payment_finality = final"
    );
    assert_eq!(facts_a.payment_asset, None);
    let (obs_a, completed_a): (Option<Value>, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT paykit_observation, paykit_last_check_completed_at FROM orders WHERE id = $1::uuid",
    )
    .bind(&oid_a)
    .fetch_one(&pool)
    .await
    .expect("read order A after stale poll");
    assert_eq!(
        obs_a, None,
        "stale initial poll must leave observation untouched"
    );
    assert_eq!(
        completed_a.map(|ts| ts.timestamp_micros()),
        Some(t2.timestamp_micros()),
        "stale poll must preserve newer Poll B completion timestamp"
    );

    // Fresh Poll C after t2 settles and finalizes cleanly!
    f.paykit.set_marketplace_status(
        active_a.invoice,
        usdt_status(
            active_a.invoice,
            active_a.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, t3).await;
    let facts_a2 = facts(&pool, &oid_a).await;
    assert_eq!(facts_a2.state, "paid");
    assert_eq!(facts_a2.payment_asset.as_deref(), Some("USDT"));
    assert_eq!(facts_a2.payment_finality.as_deref(), Some("final"));

    // Part B: Stale `apply_dual_rail_review` (`record_settlement_rail` on
    // simultaneous BTC + finalized USDT) MUST be fenced before recording rail,
    // finality, or manual_review.
    let active_b = active_order(&f).await;
    let oid_b = active_b.order.order_id.clone();
    let dual_body = status_body(
        active_b.invoice,
        active_b.deadline,
        StatusSpec {
            payment_state: "confirmed",
            bitcoin: Some(bitcoin_leg(3, true)),
            usdt: Some(usdt_leg(220, true, true, true)),
            paid_asset: Some("USDT"),
        },
    );
    run_stale_over_undetected(
        &f,
        active_b.invoice,
        active_b.deadline,
        dual_body.clone(),
        t1,
        t2,
    )
    .await;

    let facts_b = facts(&pool, &oid_b).await;
    let (pay_state_b, _, _, _, _) = payment_row(&pool, &oid_b).await;
    assert_eq!(
        pay_state_b, "awaiting_entitlement",
        "stale dual-rail response must not enter manual_review"
    );
    assert_eq!(facts_b.payment_finality, None);
    assert_eq!(facts_b.payment_asset, None);
    let second_rail_b: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT paykit_second_rail_at FROM orders WHERE id = $1::uuid")
            .bind(&oid_b)
            .fetch_one(&pool)
            .await
            .expect("second_rail_b");
    assert_eq!(second_rail_b, None);

    // Fresh Poll C on dual-rail order enters manual_review cleanly with final USDT.
    f.paykit.set_marketplace_status(active_b.invoice, dual_body);
    poll_now(&f.app, t3).await;
    let (pay_state_b2, _, _, _, _) = payment_row(&pool, &oid_b).await;
    assert_eq!(pay_state_b2, "manual_review");
    assert_eq!(
        facts(&pool, &oid_b).await.payment_finality.as_deref(),
        Some("final")
    );

    // Part C: Stale `Detected` poll (`mark_paykit_detected`) MUST NOT flip a
    // pending order to `detected` after a newer `Undetected` check completed.
    let active_c = active_order(&f).await;
    let oid_c = active_c.order.order_id.clone();
    let detected_body = status_body(
        active_c.invoice,
        active_c.deadline,
        StatusSpec {
            payment_state: "confirmed",
            bitcoin: None,
            usdt: Some(usdt_leg(0, true, true, false)),
            paid_asset: None,
        },
    );
    run_stale_over_undetected(
        &f,
        active_c.invoice,
        active_c.deadline,
        detected_body,
        t1,
        t2,
    )
    .await;
    let req_state_c: Option<String> =
        sqlx::query_scalar("SELECT paykit_request_state FROM orders WHERE id = $1::uuid")
            .bind(&oid_c)
            .fetch_one(&pool)
            .await
            .expect("req_state_c");
    assert_eq!(
        req_state_c.as_deref(),
        Some("pending"),
        "stale 0-conf detection must not advance pending to detected after newer undetected check"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_initial_seller_window_usdt_poll_is_fenced_after_newer_undetected_check(
    pool: PgPool,
) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();

    let t1 = at(1);
    let t2 = t1 + Duration::seconds(60);
    let t3 = t2 + Duration::seconds(60);

    // Poll A claims the seller-confirmed pending order at t1 and receives a
    // finalized USDT response (`apply_shared_manual_observation` -> `:3730`),
    // pausing at the HTTP barrier BEFORE acquiring DB locks.
    let finalized_body = usdt_status(
        active.invoice,
        active.deadline,
        usdt_leg(220, true, true, true),
    );
    f.paykit
        .set_marketplace_status(active.invoice, finalized_body.clone());
    let prior_calls = f
        .paykit
        .calls()
        .iter()
        .filter(|call| {
            call.path == "/marketplace/payment-requests/status"
                && call.body["invoice_id"] == json!(active.invoice)
        })
        .count();
    let gate_a = f.paykit.hold_marketplace_status(active.invoice);
    let state_a = f.app.state.clone();
    let worker_a = tokio::spawn(async move {
        let paykit = state_a
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref())
            .expect("paykit client");
        marketplace_service::workers::verify_due_paykit_payments(&state_a, paykit, t1).await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        f.paykit
            .wait_for_marketplace_status_requests(active.invoice, prior_calls + 1),
    )
    .await
    .expect("poll A paused at HTTP barrier");

    // Poll B claims at t2 > t1, receives `Undetected`, and completes.
    f.paykit.clear_marketplace_status_rendezvous();
    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, t2).await;

    // Release stale Poll A: MUST NOT enter `awaiting_seller_confirmation` or
    // record rail / terminal `payment_finality = 'final'`.
    gate_a.wait().await;
    worker_a
        .await
        .expect("poll A join")
        .expect("poll A returns Ok");

    let (req_state, asset, finality, obs): (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<Value>,
    ) = sqlx::query_as(
        "SELECT paykit_request_state, payment_asset, payment_finality, paykit_observation \
         FROM orders WHERE id = $1::uuid",
    )
    .bind(&oid)
    .fetch_one(&pool)
    .await
    .expect("read seller-window order after stale poll");
    assert_eq!(
        req_state.as_deref(),
        Some("pending"),
        "stale poll must not enter awaiting_seller_confirmation"
    );
    assert_eq!(asset, None);
    assert_eq!(finality, None);
    assert_eq!(obs, None);

    // Fresh Poll C at t3 > t2 enters `awaiting_seller_confirmation` cleanly
    // with `payment_asset = 'USDT'` and `payment_finality = 'final'`!
    f.paykit
        .set_marketplace_status(active.invoice, finalized_body);
    poll_now(&f.app, t3).await;
    let (req_state2, asset2, finality2): (Option<String>, Option<String>, Option<String>) =
        sqlx::query_as(
            "SELECT paykit_request_state, payment_asset, payment_finality \
             FROM orders WHERE id = $1::uuid",
        )
        .bind(&oid)
        .fetch_one(&pool)
        .await
        .expect("read seller-window order after fresh poll");
    assert_eq!(req_state2.as_deref(), Some("awaiting_seller_confirmation"));
    assert_eq!(asset2.as_deref(), Some("USDT"));
    assert_eq!(finality2.as_deref(), Some("final"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_first_paykit_response_cannot_settle_order_rebound_to_paypal(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();

    // First Paykit poll claims the invoice at t1 (both check timestamps start
    // NULL -> claim stamps `paykit_last_checked_at = t1`, completed stays NULL)
    // and receives a finalized USDT response, stalling at the HTTP barrier.
    let t1 = at(1);
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    let prior_calls = f
        .paykit
        .calls()
        .iter()
        .filter(|call| {
            call.path == "/marketplace/payment-requests/status"
                && call.body["invoice_id"] == json!(active.invoice)
        })
        .count();
    let gate_a = f.paykit.hold_marketplace_status(active.invoice);
    let state_a = f.app.state.clone();
    let worker_a = tokio::spawn(async move {
        let paykit = state_a
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref())
            .expect("paykit client");
        marketplace_service::workers::verify_due_paykit_payments(&state_a, paykit, t1).await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        f.paykit
            .wait_for_marketplace_status_requests(active.invoice, prior_calls + 1),
    )
    .await
    .expect("first paykit poll paused at HTTP barrier");

    // Buyer rebinds the order to PayPal while the first Paykit poll is stalled:
    // clear `payment_method` as a released/voided bind does, then run real
    // `bind_paypal_method` (which clears `paykit_last_checked_at` and Paykit
    // API fields, switches `payments.adapter = 'paypal'`, and leaves
    // `paykit_invoice_id` intact).
    sqlx::query("UPDATE orders SET payment_method = NULL WHERE id = $1::uuid")
        .bind(&oid)
        .execute(&pool)
        .await
        .expect("release payment_method for rebind");
    bind_paypal_method(&f.app, &f.seller, &f.buyer, &oid).await;

    let (pre_method, pre_adapter, pre_inv, pre_checked): (
        Option<String>,
        String,
        Option<Uuid>,
        Option<DateTime<Utc>>,
    ) = sqlx::query_as(
        "SELECT o.payment_method, p.adapter, o.paykit_invoice_id, o.paykit_last_checked_at \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
    )
    .bind(&oid)
    .fetch_one(&pool)
    .await
    .expect("rebound state");
    assert_eq!(pre_method.as_deref(), Some("paypal"));
    assert_eq!(pre_adapter, "paypal");
    assert_eq!(pre_inv, Some(active.invoice));
    assert_eq!(pre_checked, None);

    // Release the stale first Paykit response: MUST NOT settle or corrupt the
    // PayPal-bound order!
    gate_a.wait().await;
    worker_a
        .await
        .expect("worker A join")
        .expect("worker A returns Ok");

    type PostRebindRow = (
        String,
        Option<String>,
        String,
        String,
        Option<String>,
        Option<DateTime<Utc>>,
    );
    let (post_state, post_method, post_adapter, post_pay_state, post_finality, post_completed): PostRebindRow = sqlx::query_as(
        "SELECT o.state, o.payment_method, p.adapter, p.state, o.payment_finality, \
                o.paykit_last_check_completed_at \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
    )
    .bind(&oid)
    .fetch_one(&pool)
    .await
    .expect("post-stale-poll state");
    assert_eq!(
        post_state, "pending_payment",
        "stale first paykit poll must never confirm an order rebound to PayPal"
    );
    assert_eq!(post_method.as_deref(), Some("paypal"));
    assert_eq!(post_adapter, "paypal");
    assert_eq!(post_pay_state, "awaiting_entitlement");
    assert_eq!(post_finality, None);
    assert_eq!(post_completed, None);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn unknown_paykit_denomination_fails_closed_without_confirming_or_allowing_fulfillment(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();

    // Inject an open-text `paykit_asset` unknown to this build (`EUR`), then
    // observe an included but UNFINALIZED USDT payment (`finalized = false`).
    sqlx::query("UPDATE orders SET paykit_asset = 'EUR' WHERE id = $1::uuid")
        .bind(&oid)
        .execute(&pool)
        .await
        .expect("set unknown paykit_asset");
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;

    // Must fail closed: routed to `manual_review` (`upstream_inconsistent`),
    // NOT confirmed as `paid`, with `payment_asset = None` and `payment_finality = None`.
    let stored = facts(&pool, &oid).await;
    assert_eq!(
        stored.state, "pending_payment",
        "unknown paykit_asset must NEVER auto-confirm an unfinalized USDT order"
    );
    assert_eq!(stored.payment_asset, None);
    assert_eq!(stored.payment_finality, None);
    let (pay_state, _, _, _, reason) = payment_row(&pool, &oid).await;
    assert_eq!(
        (pay_state.as_str(), reason.as_deref()),
        ("manual_review", Some("upstream_inconsistent"))
    );

    // Seller attempting `bitcoin/resolve` as `paid` is also refused fail-closed!
    let (res_st, res_bd) = resolve_call(
        &f.app,
        &f.seller.token,
        &oid,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(
        res_st,
        StatusCode::CONFLICT,
        "unknown paykit_asset must refuse paid resolution: {res_bd}"
    );
    assert_eq!(facts(&pool, &oid).await.state, "pending_payment");

    // Defense-in-depth: even if `orders.state` were somehow `'paid'` while
    // carrying unknown `paykit_asset = 'EUR'` and `payment_finality IS NULL`,
    // `fulfillment.ship` (`guard_payment_final`) STILL refuses shipping!
    sqlx::query("UPDATE orders SET state = 'paid' WHERE id = $1::uuid")
        .bind(&oid)
        .execute(&pool)
        .await
        .expect("force paid state to test fulfillment guard");
    let rev = facts(&pool, &oid).await.revision;
    let (ship_st, ship_bd) = execute(&f.app, &f.seller.token, &ship(&oid, rev, 1)).await;
    assert_eq!(
        ship_st,
        StatusCode::CONFLICT,
        "guard_payment_final must refuse fulfillment on unknown denomination / USDT observation: {ship_bd}"
    );
    assert_eq!(ship_bd["error"]["reason"], json!("payment_not_final"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn unknown_dual_rail_paid_resolution_is_rejected_inside_locked_transaction_under_pretransaction_race(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();

    // Put the order into `manual_review` (`amount_mismatch`) with
    // `payment_asset = NULL` and `paykit_second_rail_at = NULL` so the HTTP
    // preflight check in `resolve_bitcoin_payment` PASSES!
    sqlx::query(
        "UPDATE payments SET state = 'manual_review', review_reason = 'amount_mismatch', \
         manual_review_entered_at = $2, updated_at = $2 WHERE order_id = $1::uuid",
    )
    .bind(&oid)
    .bind(at(1))
    .execute(&pool)
    .await
    .expect("mark manual_review");
    sqlx::query(
        "UPDATE orders SET paykit_request_state = 'confirmed', payment_asset = NULL, \
         paykit_second_rail_at = NULL, \
         paykit_observation = '{\"status\":\"confirmed\",\"amount_matched\":false}'::jsonb \
         WHERE id = $1::uuid",
    )
    .bind(&oid)
    .execute(&pool)
    .await
    .expect("prepare preflight-passing order");

    // Hold the `payments` row lock on a separate connection so the real HTTP
    // `POST /v1/orders/{id}/bitcoin/resolve` (`outcome: "paid"`) passes
    // preflight and blocks inside `apply_manual_review_resolution` right on
    // `SELECT ... FROM payments FOR UPDATE`.
    let mut holder_tx = pool.begin().await.expect("begin holder tx");
    let holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *holder_tx)
        .await
        .expect("holder pid");
    let _payment_id: Uuid =
        sqlx::query_scalar("SELECT id FROM payments WHERE order_id = $1::uuid FOR UPDATE")
            .bind(&oid)
            .fetch_one(&mut *holder_tx)
            .await
            .expect("lock payment row");

    let resolve_body = json!({ "outcome": "paid" });
    let ((status, body), ()) = tokio::join!(
        resolve_call(
            &f.app,
            &f.seller.token,
            &oid,
            Some(Uuid::new_v4()),
            &resolve_body,
        ),
        async {
            // Wait until the HTTP handler has passed preflight and is blocked on our
            // `payments FOR UPDATE` lock inside `apply_manual_review_resolution`.
            let _blocked_pid = wait_until_blocked_by(&pool, &[holder_pid], &[]).await;

            // Concurrent poll commits unknown dual-rail (`paykit_second_rail_at` set,
            // `payment_asset = NULL`) before releasing the lock!
            sqlx::query(
                "UPDATE orders SET paykit_second_rail_at = $2, payment_asset = NULL \
                 WHERE id = $1::uuid",
            )
            .bind(&oid)
            .bind(at(2))
            .execute(&mut *holder_tx)
            .await
            .expect("commit unknown dual-rail concurrently");
            holder_tx.commit().await.expect("commit holder tx");
        }
    );

    // The locked transaction MUST re-check and reject `paid` resolution!
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "in-tx unknown dual-rail guard must reject paid resolution under race: {body}"
    );
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(body["error"]["reason"], json!("refund_rail_unknown"));
    let (pay_state, _, _, _, _) = payment_row(&pool, &oid).await;
    assert_eq!(pay_state, "manual_review");
    assert_eq!(facts(&pool, &oid).await.state, "pending_payment");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn escalate_stale_usdt_finality_does_not_reopen_already_refunded_alternate_usdt_transfer(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{
        list_needs_review, resolve_needs_review, ReviewOutcome,
    };
    use marketplace_service::workers::escalate_stale_usdt_finality;

    let f = fixture(pool.clone(), Setup::both()).await;
    let usdt_leg_tx = |tx_hash: &str, confirmations: u32, finalized: bool| {
        let mut leg = usdt_leg(confirmations, true, true, finalized);
        leg["tx_hash"] = json!(tx_hash);
        leg
    };

    // === Order 1: Direct resolved `usdt_different_transfer` for included alternate B,
    //     then day-7 `escalate_stale_usdt_finality` runs ===
    let active1 = active_order(&f).await;
    let oid1 = active1.order.order_id.clone();
    let alt_b1 = "0x9001900190019001900190019001900190019001900190019001900190019001";
    let refund_b1 = "0x9002900290029002900290029002900290029002900290029002900290029002";

    f.paykit.set_marketplace_status(
        active1.invoice,
        usdt_status(
            active1.invoice,
            active1.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    f.paykit.set_marketplace_status(
        active1.invoice,
        usdt_status(
            active1.invoice,
            active1.deadline,
            usdt_leg_tx(alt_b1, 3, false),
        ),
    );
    poll_now(&f.app, at(2)).await;

    // Operator refunds included alternate B1 and resolves `usdt_different_transfer`.
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid1),
        active1.invoice,
        ReviewOutcome::Refunded,
        refund_b1,
        "ops-alice",
        at(3),
    )
    .await
    .expect("refund alternate B1"));

    // === Order 2: Resolved row that ALSO carries a nested `usdt_different_transfer`
    //     object containing already-refunded alternate B2 (exact `workers.rs:5460` shape) ===
    let active2 = active_order(&f).await;
    let oid2 = active2.order.order_id.clone();
    let alt_b2 = "0x9003900390039003900390039003900390039003900390039003900390039003";
    let refund_b2 = "0x9004900490049004900490049004900490049004900490049004900490049004";

    f.paykit.set_marketplace_status(
        active2.invoice,
        usdt_status(
            active2.invoice,
            active2.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    f.paykit.set_marketplace_status(
        active2.invoice,
        usdt_status(
            active2.invoice,
            active2.deadline,
            usdt_leg_tx(alt_b2, 3, true),
        ),
    );
    poll_now(&f.app, at(2)).await;
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid2),
        active2.invoice,
        ReviewOutcome::Refunded,
        refund_b2,
        "ops-alice",
        at(3),
    )
    .await
    .expect("refund alternate B2"));
    // Attach nested `usdt_different_transfer` containing already-refunded B2 onto
    // the resolved observation (as occurs after earlier second-rail/finality merges).
    sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET observation = jsonb_set( \
             observation, \
             '{usdt_different_transfer}', \
             jsonb_build_object( \
                 'status', 'usdt_different_transfer', \
                 'alternate_txid', $3, \
                 'alternate_confirmations', 3, \
                 'alternate_finalized', true, \
                 'alternate_included', true, \
                 'alternate_transfers', jsonb_build_array(jsonb_build_object( \
                     'txid', $3, \
                     'confirmations', 3, \
                     'finalized', true, \
                     'included', true, \
                     'status', 'finalized' \
                 )) \
             ), \
             true \
         ) \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid2))
    .bind(active2.invoice)
    .bind(alt_b2)
    .execute(&pool)
    .await
    .expect("attach nested already-refunded B2");

    // === Order 3: Nested `usdt_different_transfer` carrying `[already-refunded B3,
    //     genuinely unresolved included C3]` -> B3 MUST be stripped, C3 MUST stay open! ===
    let active3 = active_order(&f).await;
    let oid3 = active3.order.order_id.clone();
    let alt_b3 = "0x9005900590059005900590059005900590059005900590059005900590059005";
    let alt_c3 = "0x9006900690069006900690069006900690069006900690069006900690069006";
    let refund_b3 = "0x9007900790079007900790079007900790079007900790079007900790079007";
    let refund_c3 = "0x9008900890089008900890089008900890089008900890089008900890089008";

    f.paykit.set_marketplace_status(
        active3.invoice,
        usdt_status(
            active3.invoice,
            active3.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    f.paykit.set_marketplace_status(
        active3.invoice,
        usdt_status(
            active3.invoice,
            active3.deadline,
            usdt_leg_tx(alt_b3, 3, true),
        ),
    );
    poll_now(&f.app, at(2)).await;
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid3),
        active3.invoice,
        ReviewOutcome::Refunded,
        refund_b3,
        "ops-alice",
        at(3),
    )
    .await
    .expect("refund alternate B3"));
    sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET observation = jsonb_set( \
             observation, \
             '{usdt_different_transfer}', \
             jsonb_build_object( \
                 'status', 'usdt_different_transfer', \
                 'alternate_txid', $4, \
                 'alternate_confirmations', 2, \
                 'alternate_finalized', false, \
                 'alternate_included', true, \
                 'alternate_transfers', jsonb_build_array( \
                     jsonb_build_object( \
                         'txid', $3, 'confirmations', 3, 'finalized', true, \
                         'included', true, 'status', 'finalized' \
                     ), \
                     jsonb_build_object( \
                         'txid', $4, 'confirmations', 2, 'finalized', false, \
                         'included', true, 'status', 'included' \
                     ) \
                 ) \
             ), \
             true \
         ) \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid3))
    .bind(active3.invoice)
    .bind(alt_b3)
    .bind(alt_c3)
    .execute(&pool)
    .await
    .expect("attach mixed [resolved B3, unresolved C3]");

    // Run 7-day `escalate_stale_usdt_finality` sweep!
    let day8 = at(1) + Duration::days(8);
    let escalated = escalate_stale_usdt_finality(&pool, day8)
        .await
        .expect("run day-8 escalation");
    assert_eq!(escalated, 3);

    // Order 1 AND Order 2 MUST reopen as clean primary-finality
    // (`detected_unconfirmed` / `usdt_finality_pending`), MUST NOT list B1/B2
    // in `alternate_transfers`, MUST preserve `resolved_alternate_txids`, and
    // MUST permit `ReviewOutcome::Dismissed` cleanly (no duplicate refund)!
    for (oid, inv, expected_resolved) in [
        (&oid1, active1.invoice, alt_b1),
        (&oid2, active2.invoice, alt_b2),
    ] {
        let (st, reason, obs): (String, Option<String>, Value) = sqlx::query_as(
            "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
             WHERE order_id = $1 AND invoice_id = $2",
        )
        .bind(uuid(oid))
        .bind(inv)
        .fetch_one(&pool)
        .await
        .expect("read reopened finality row");
        assert_eq!(st, "needs_review");
        assert_eq!(
            reason.as_deref(),
            Some("detected_unconfirmed"),
            "already-refunded alternate must NOT reopen as upstream_inconsistent: {obs}"
        );
        assert_eq!(obs["status"], json!("usdt_finality_pending"));
        assert!(
            obs.get("alternate_transfers").is_none(),
            "reopened primary finality review must not list already-refunded alternate: {obs}"
        );
        assert!(
            obs["resolved_alternate_txids"]
                .as_array()
                .expect("resolved_alternate_txids preserved")
                .iter()
                .any(|v| v == &json!(expected_resolved)),
            "resolved_alternate_txids must retain {expected_resolved}: {obs}"
        );
        assert!(resolve_needs_review(
            &pool,
            uuid(oid),
            inv,
            ReviewOutcome::Dismissed,
            "primary finality handled separately without duplicate refund",
            "ops-bob",
            day8 + Duration::minutes(1),
        )
        .await
        .expect("primary finality review must permit Dismissed cleanly"));
    }

    // Order 3 MUST strip already-refunded B3 and retain ONLY genuinely unresolved C3!
    let (st3, reason3, obs3): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid3))
    .bind(active3.invoice)
    .fetch_one(&pool)
    .await
    .expect("read order3 row");
    assert_eq!(st3, "needs_review");
    assert_eq!(reason3.as_deref(), Some("upstream_inconsistent"));
    assert_eq!(obs3["status"], json!("usdt_different_transfer"));
    let remaining_alts = obs3["alternate_transfers"]
        .as_array()
        .expect("order3 alternate_transfers");
    assert_eq!(remaining_alts.len(), 1);
    assert_eq!(remaining_alts[0]["txid"], json!(alt_c3));
    assert!(obs3["resolved_alternate_txids"]
        .as_array()
        .expect("resolved_alternate_txids")
        .iter()
        .any(|v| v == &json!(alt_b3)));
    // Genuinely unresolved included C3 still refuses Dismissed and closes via Refunded.
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid3),
        active3.invoice,
        ReviewOutcome::Dismissed,
        "cannot dismiss unresolved included C3",
        "ops-bob",
        day8 + Duration::minutes(1),
    )
    .await
    .is_err());
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid3),
        active3.invoice,
        ReviewOutcome::Refunded,
        refund_c3,
        "ops-bob",
        day8 + Duration::minutes(2),
    )
    .await
    .expect("refund unresolved C3"));

    assert!(list_needs_review(&pool)
        .await
        .expect("queue")
        .into_iter()
        .all(|row| ![uuid(&oid1), uuid(&oid2), uuid(&oid3)].contains(&row.order_id)));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn empty_alternate_transfers_array_preserves_legacy_top_level_alternate_on_escalation_and_promotion(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{resolve_needs_review, ReviewOutcome};
    use marketplace_service::workers::escalate_stale_usdt_finality;

    let f = fixture(pool.clone(), Setup::both()).await;
    let alt_unresolved_esc = "0x3131313131313131313131313131313131313131313131313131313131313131";
    let alt_resolved_esc = "0x3232323232323232323232323232323232323232323232323232323232323232";
    let alt_unresolved_promo = "0x3333333333333333333333333333333333333333333333333333333333333333";
    let alt_resolved_promo = "0x3434343434343434343434343434343434343434343434343434343434343434";

    let legacy_empty_arr_nested = |alt_tx: &str| {
        json!({
            "status": "usdt_different_transfer",
            "original_txid": TX_HASH,
            "alternate_transfers": [],
            "alternate_txid": alt_tx,
            "alternate_amount_minor": TOTAL_USDT_UNITS,
            "alternate_included": true,
            "alternate_finalized": true,
            "alternate_status": "confirmed",
            "alternate_amount_matched": true,
            "alternate_confirmations": 120,
        })
    };

    let seed_attempt_row = |oid: String,
                            inv: Uuid,
                            state: &'static str,
                            reason: &'static str,
                            obs: Value,
                            resolved: bool| {
        let pool = pool.clone();
        async move {
            sqlx::query(
                "INSERT INTO paykit_superseded_attempts ( \
                     order_id, invoice_id, reference, paykit_api, stack_id, stack_endpoint, \
                     payment_reference, operation_id, payment_window_seconds, asset, \
                     total_sats, expires_at, prepare_expires_at, allocation_mode, \
                     address_fingerprint, released_at, state, review_reason, observation, \
                     closed_at, resolution_outcome, resolution_note, resolved_by, resolved_at \
                 ) SELECT \
                     id, paykit_invoice_id, paykit_request_reference, paykit_api, \
                     paykit_stack_id, paykit_stack_endpoint, paykit_payment_reference, \
                     paykit_operation_id, paykit_payment_window_seconds, paykit_asset, \
                     paykit_total_sats, paykit_expires_at, paykit_prepare_expires_at, \
                     paykit_allocation_mode, paykit_address_fingerprint, $3, $4, $5, $6, \
                     $3, CASE WHEN $7 THEN 'refunded' ELSE NULL END, \
                     CASE WHEN $7 THEN 'btc second rail refunded' ELSE NULL END, \
                     CASE WHEN $7 THEN 'ops-alice' ELSE NULL END, \
                     CASE WHEN $7 THEN $3 ELSE NULL END \
                   FROM orders WHERE id = $1 AND paykit_invoice_id = $2",
            )
            .bind(uuid(&oid))
            .bind(inv)
            .bind(at(2))
            .bind(state)
            .bind(reason)
            .bind(obs)
            .bind(resolved)
            .execute(&pool)
            .await
            .expect("seed paykit_superseded_attempts from order");
        }
    };

    // Order 1 (escalation, UNRESOLVED legacy top-level alternate B beside empty `alternate_transfers: []`):
    // `escalate_stale_usdt_finality` MUST reopen directly as `upstream_inconsistent` / `usdt_different_transfer`
    // preserving B (and refusing `Dismissed`!).
    let o1 = active_order(&f).await;
    let oid1 = o1.order.order_id.clone();
    f.paykit.set_marketplace_status(
        o1.invoice,
        usdt_status(o1.invoice, o1.deadline, usdt_leg(2, true, true, false)),
    );
    poll_now(&f.app, at(1)).await;
    seed_attempt_row(
        oid1.clone(),
        o1.invoice,
        "resolved",
        "payment_settled",
        json!({
            "status": "second_rail",
            "usdt_different_transfer": legacy_empty_arr_nested(alt_unresolved_esc),
        }),
        true,
    )
    .await;

    // Order 2 (escalation, ALREADY RESOLVED legacy top-level alternate B2 beside empty `alternate_transfers: []`):
    // `escalate_stale_usdt_finality` MUST reopen cleanly as primary-finality `detected_unconfirmed`.
    let o2 = active_order(&f).await;
    let oid2 = o2.order.order_id.clone();
    f.paykit.set_marketplace_status(
        o2.invoice,
        usdt_status(o2.invoice, o2.deadline, usdt_leg(2, true, true, false)),
    );
    poll_now(&f.app, at(1)).await;
    seed_attempt_row(
        oid2.clone(),
        o2.invoice,
        "resolved",
        "payment_settled",
        json!({
            "status": "second_rail",
            "resolved_alternate_txids": [alt_resolved_esc],
            "usdt_different_transfer": legacy_empty_arr_nested(alt_resolved_esc),
        }),
        true,
    )
    .await;

    let day8 = at(1) + Duration::days(8);
    assert_eq!(
        escalate_stale_usdt_finality(&pool, day8)
            .await
            .expect("escalate day8"),
        2
    );

    let (st1, reason1, obs1): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid1))
    .bind(o1.invoice)
    .fetch_one(&pool)
    .await
    .expect("read order1");
    assert_eq!(st1, "needs_review");
    assert_eq!(
        reason1.as_deref(),
        Some("upstream_inconsistent"),
        "unresolved legacy top-level alternate beside empty array must stay upstream_inconsistent: {obs1}"
    );
    assert_eq!(obs1["status"], json!("usdt_different_transfer"));
    assert_eq!(obs1["alternate_txid"], json!(alt_unresolved_esc));
    assert_eq!(
        obs1["alternate_transfers"].as_array().map(Vec::len),
        Some(1)
    );
    assert!(
        resolve_needs_review(
            &pool,
            uuid(&oid1),
            o1.invoice,
            ReviewOutcome::Dismissed,
            "must refuse dismissing unresolved confirmed legacy alternate",
            "ops-bob",
            day8 + Duration::minutes(1),
        )
        .await
        .is_err(),
        "unresolved confirmed legacy top-level alternate must refuse Dismissed"
    );

    let (st2, reason2, obs2): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid2))
    .bind(o2.invoice)
    .fetch_one(&pool)
    .await
    .expect("read order2");
    assert_eq!(st2, "needs_review");
    assert_eq!(reason2.as_deref(), Some("detected_unconfirmed"));
    assert_eq!(obs2["status"], json!("usdt_finality_pending"));

    // Order 3 (promotion, UNRESOLVED legacy top-level alternate B3 beside empty `alternate_transfers: []`):
    // Finality promotion (`close_usdt_finality_review_on_promotion`) MUST hand off to
    // `upstream_inconsistent` / `usdt_different_transfer` instead of auto-dismissing B3!
    let o3 = active_order(&f).await;
    let oid3 = o3.order.order_id.clone();
    f.paykit.set_marketplace_status(
        o3.invoice,
        usdt_status(o3.invoice, o3.deadline, usdt_leg(2, true, true, false)),
    );
    poll_now(&f.app, at(1)).await;
    seed_attempt_row(
        oid3.clone(),
        o3.invoice,
        "needs_review",
        "detected_unconfirmed",
        json!({
            "status": "usdt_finality_pending",
            "prior_usdt_different_transfer": legacy_empty_arr_nested(alt_unresolved_promo),
        }),
        false,
    )
    .await;

    // Order 4 (promotion, ALREADY RESOLVED legacy top-level alternate B4 beside empty `alternate_transfers: []`):
    // Finality promotion MUST auto-dismiss cleanly!
    let o4 = active_order(&f).await;
    let oid4 = o4.order.order_id.clone();
    f.paykit.set_marketplace_status(
        o4.invoice,
        usdt_status(o4.invoice, o4.deadline, usdt_leg(2, true, true, false)),
    );
    poll_now(&f.app, at(1)).await;
    seed_attempt_row(
        oid4.clone(),
        o4.invoice,
        "needs_review",
        "detected_unconfirmed",
        json!({
            "status": "usdt_finality_pending",
            "resolved_alternate_txids": [alt_resolved_promo],
            "prior_usdt_different_transfer": legacy_empty_arr_nested(alt_resolved_promo),
        }),
        false,
    )
    .await;

    // Promote both Order 3 and Order 4 via normal finalized poll of original TX_HASH!
    f.paykit.set_marketplace_status(
        o3.invoice,
        usdt_status(o3.invoice, o3.deadline, usdt_leg(200, true, true, true)),
    );
    f.paykit.set_marketplace_status(
        o4.invoice,
        usdt_status(o4.invoice, o4.deadline, usdt_leg(200, true, true, true)),
    );
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        facts(&pool, &oid3).await.payment_finality.as_deref(),
        Some("final")
    );
    assert_eq!(
        facts(&pool, &oid4).await.payment_finality.as_deref(),
        Some("final")
    );

    let (st3, reason3, obs3): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid3))
    .bind(o3.invoice)
    .fetch_one(&pool)
    .await
    .expect("read order3 after promotion");
    assert_eq!(
        st3, "needs_review",
        "promotion MUST NOT auto-dismiss unresolved legacy top-level alternate beside empty array: {obs3}"
    );
    assert_eq!(reason3.as_deref(), Some("upstream_inconsistent"));
    assert_eq!(obs3["status"], json!("usdt_different_transfer"));
    assert_eq!(obs3["alternate_txid"], json!(alt_unresolved_promo));
    assert_eq!(
        obs3["alternate_transfers"].as_array().map(Vec::len),
        Some(1)
    );

    let (st4, outcome4): (String, Option<String>) = sqlx::query_as(
        "SELECT state, resolution_outcome FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid4))
    .bind(o4.invoice)
    .fetch_one(&pool)
    .await
    .expect("read order4 after promotion");
    assert_eq!(st4, "resolved");
    assert_eq!(outcome4.as_deref(), Some("dismissed"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn late_replacement_usdt_transfer_is_withheld_and_routed_for_review_on_poll_and_live_recheck(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{
        resolve_needs_review_with_refund_tx, ReviewOutcome,
    };

    let f = fixture(pool.clone(), Setup::both()).await;

    // === Part A: Background poll (`apply_settled_status`) ===
    let o1 = active_order(&f).await;
    let oid1 = o1.order.order_id.clone();
    let t0 = f.app.clock.now();
    f.paykit.set_marketplace_status(
        o1.invoice,
        usdt_status(o1.invoice, o1.deadline, usdt_leg(2, true, true, false)),
    );
    poll_now(&f.app, t0).await;
    assert_eq!(
        facts(&pool, &oid1).await.payment_finality.as_deref(),
        Some("pending")
    );

    // Original transfer A reverts.
    let t1 = t0 + Duration::minutes(10);
    f.paykit
        .set_marketplace_status(o1.invoice, nothing_observed(o1.invoice, o1.deadline));
    poll_now(&f.app, t1).await;
    assert_eq!(
        facts(&pool, &oid1).await.payment_finality.as_deref(),
        Some("reverted")
    );

    // Paykit reports exact-amount finalized replacement B with `paid_on_time = false`
    // and `paid_asset = None`.
    let late_b1 = "0x4141414141414141414141414141414141414141414141414141414141414141";
    let t2 = t1 + Duration::minutes(10);
    f.paykit.set_marketplace_status(
        o1.invoice,
        status_body(
            o1.invoice,
            o1.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": late_b1,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 210,
                    "amount_matched": true,
                    "paid_on_time": false,
                    "finalized": true,
                })),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, t2).await;
    assert_eq!(
        facts(&pool, &oid1).await.payment_finality.as_deref(),
        Some("reverted"),
        "background poll MUST NOT auto-promote late replacement transfer (paid_on_time = false)"
    );
    let orig_obs1: Value =
        sqlx::query_scalar("SELECT paykit_observation FROM orders WHERE id = $1::uuid")
            .bind(&oid1)
            .fetch_one(&pool)
            .await
            .expect("read obs1");
    assert_eq!(orig_obs1["txid"], json!(TX_HASH));

    // Fulfillment stays blocked (`409 payment_not_final`).
    let rev1 = facts(&pool, &oid1).await.revision;
    let (ship_st1, ship_body1) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "fulfillment.ship",
            &oid1,
            rev1,
            json!({ "carrier": "DHL", "tracking_number": "TRK-LATE-REPL-1" }),
            9_401,
        ),
    )
    .await;
    assert_eq!(ship_st1, StatusCode::CONFLICT, "{ship_body1}");
    assert_eq!(ship_body1["error"]["reason"], json!("payment_not_final"));

    // Durable review row surfaced with `late_settlement: true`, `alternate_paid_on_time: false`,
    // idempotent across repeat polls, refuses `Dismissed`, closes cleanly via `Refunded`.
    let (st1, reason1, obs1): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid1))
    .bind(o1.invoice)
    .fetch_one(&pool)
    .await
    .expect("read late replacement review 1");
    assert_eq!(st1, "needs_review");
    assert_eq!(reason1.as_deref(), Some("upstream_inconsistent"));
    assert_eq!(obs1["status"], json!("usdt_different_transfer"));
    assert_eq!(obs1["late_settlement"], json!(true));
    assert_eq!(obs1["alternate_paid_on_time"], json!(false));
    assert_eq!(obs1["alternate_txid"], json!(late_b1));

    // Repeat poll is idempotent (no churn, finality stays reverted).
    let t3 = t2 + Duration::minutes(10);
    poll_now(&f.app, t3).await;
    let (st1_again, obs1_again): (String, Value) = sqlx::query_as(
        "SELECT state, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid1))
    .bind(o1.invoice)
    .fetch_one(&pool)
    .await
    .expect("read idempotent review 1");
    assert_eq!(st1_again, "needs_review");
    assert_eq!(obs1_again, obs1);

    assert!(resolve_needs_review_with_refund_tx(
        &pool,
        uuid(&oid1),
        o1.invoice,
        ReviewOutcome::Dismissed,
        "cannot dismiss finalized late replacement",
        None,
        "ops-alice",
        t3 + Duration::minutes(1),
    )
    .await
    .is_err());
    let refund_b1 = "0x9191919191919191919191919191919191919191919191919191919191919191";
    assert!(resolve_needs_review_with_refund_tx(
        &pool,
        uuid(&oid1),
        o1.invoice,
        ReviewOutcome::Refunded,
        "refunded late replacement transfer B1",
        Some(refund_b1),
        "ops-alice",
        t3 + Duration::minutes(2),
    )
    .await
    .expect("refund late replacement B1"));
    // Repeat poll after refunding B1 does not reopen B1.
    poll_now(&f.app, t3 + Duration::minutes(10)).await;
    let st1_post: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid1))
    .bind(o1.invoice)
    .fetch_one(&pool)
    .await
    .expect("post-refund state");
    assert_eq!(st1_post, "resolved");

    // === Part B: Live recheck (`recheck_stale_usdt_finality_once` via `fulfillment.ship`) ===
    let o2 = active_order(&f).await;
    let oid2 = o2.order.order_id.clone();
    let o3 = active_order(&f).await;
    let oid3 = o3.order.order_id.clone();
    for (o, _) in [(&o2, &oid2), (&o3, &oid3)] {
        f.paykit.set_marketplace_status(
            o.invoice,
            usdt_status(o.invoice, o.deadline, usdt_leg(2, true, true, false)),
        );
    }
    poll_now(&f.app, t0).await;
    for (o, _) in [(&o2, &oid2), (&o3, &oid3)] {
        f.paykit
            .set_marketplace_status(o.invoice, nothing_observed(o.invoice, o.deadline));
    }
    poll_now(&f.app, t1).await;
    assert_eq!(
        facts(&pool, &oid2).await.payment_finality.as_deref(),
        Some("reverted")
    );
    assert_eq!(
        facts(&pool, &oid3).await.payment_finality.as_deref(),
        Some("reverted")
    );

    let day8 = t1 + Duration::days(8);
    f.app.clock.set(day8);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1")
        .bind(day8 + Duration::hours(1))
        .execute(&pool)
        .await
        .expect("refresh sessions");

    // Order 2: live recheck observes finalized late replacement (`paid_on_time = false`):
    // MUST stay `reverted`, refuse `fulfillment.ship`, and surface review!
    let late_b2 = "0x4242424242424242424242424242424242424242424242424242424242424242";
    f.paykit.set_marketplace_status(
        o2.invoice,
        status_body(
            o2.invoice,
            o2.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": late_b2,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 220,
                    "amount_matched": true,
                    "paid_on_time": false,
                    "finalized": true,
                })),
                paid_asset: None,
            },
        ),
    );
    let rev2 = facts(&pool, &oid2).await.revision;
    let (ship_st2, ship_body2) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "fulfillment.ship",
            &oid2,
            rev2,
            json!({ "carrier": "DHL", "tracking_number": "TRK-LATE-REPL-2" }),
            9_402,
        ),
    )
    .await;
    assert_eq!(
        ship_st2,
        StatusCode::CONFLICT,
        "live recheck MUST NOT auto-promote late replacement: {ship_body2}"
    );
    assert_eq!(ship_body2["error"]["reason"], json!("payment_not_final"));
    assert_eq!(
        facts(&pool, &oid2).await.payment_finality.as_deref(),
        Some("reverted")
    );
    let (st2, reason2, obs2): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid2))
    .bind(o2.invoice)
    .fetch_one(&pool)
    .await
    .expect("read live-recheck late replacement review");
    assert_eq!(st2, "needs_review");
    assert_eq!(reason2.as_deref(), Some("upstream_inconsistent"));
    assert_eq!(obs2["status"], json!("usdt_different_transfer"));
    assert_eq!(obs2["late_settlement"], json!(true));
    assert_eq!(obs2["alternate_paid_on_time"], json!(false));
    assert_eq!(obs2["alternate_txid"], json!(late_b2));

    // Order 3: contrast: genuinely on-time (`paid_on_time = true`) exact-amount
    // finalized replacement STILL promotes cleanly to `final` on live recheck!
    let on_time_c3 = "0x4343434343434343434343434343434343434343434343434343434343434343";
    f.paykit.set_marketplace_status(
        o3.invoice,
        status_body(
            o3.invoice,
            o3.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": on_time_c3,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 220,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    let rev3 = facts(&pool, &oid3).await.revision;
    let (ship_st3, ship_body3) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "fulfillment.ship",
            &oid3,
            rev3,
            json!({ "carrier": "DHL", "tracking_number": "TRK-ONTIME-REPL-3" }),
            9_403,
        ),
    )
    .await;
    assert_eq!(
        ship_st3,
        StatusCode::OK,
        "on-time finalized replacement MUST still promote cleanly: {ship_body3}"
    );
    assert_eq!(
        facts(&pool, &oid3).await.payment_finality.as_deref(),
        Some("final")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn dismissed_zero_conf_alternate_reopens_as_mandatory_refund_when_later_confirmed(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{
        resolve_needs_review, resolve_needs_review_with_refund_tx, ReviewOutcome,
    };

    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();
    let t0 = f.app.clock.now();

    // 1. Settle paid USDT order on original transfer TX_HASH (`pending`).
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, t0).await;
    assert_eq!(
        facts(&pool, &oid).await.payment_finality.as_deref(),
        Some("pending")
    );

    // 2. Alternate transfer B appears with ZERO confirmations (`included = false`).
    let alt_b = "0x5151515151515151515151515151515151515151515151515151515151515151";
    let t1 = t0 + Duration::minutes(5);
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": alt_b,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 0,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": false,
                })),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, t1).await;

    let (st1, reason1, obs1): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("zero-conf alternate review created");
    assert_eq!(st1, "needs_review");
    assert_eq!(reason1.as_deref(), Some("upstream_inconsistent"));
    assert_eq!(obs1["status"], json!("usdt_different_transfer"));
    assert_eq!(obs1["alternate_included"], json!(false));

    // 3. Operator resolves the explicitly zero-conf alternate as `Dismissed`.
    let t2 = t1 + Duration::minutes(1);
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Dismissed,
        "mempool-only zero-conf alternate dismissed",
        "ops-alice",
        t2,
    )
    .await
    .expect("zero-conf alternate may be dismissed"));

    // 4. Repeat poll while B is STILL zero-conf stays suppressed (`resolved`, no spam).
    let t3 = t2 + Duration::minutes(5);
    poll_now(&f.app, t3).await;
    let st3: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("still resolved while zero-conf");
    assert_eq!(st3, "resolved");

    // 5. B now enters a block (`confirmations = 2, included = true`): MUST reopen as
    //    mandatory-refund `needs_review`!
    let t4 = t3 + Duration::minutes(5);
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": alt_b,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 2,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": false,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, t4).await;

    let (st4, reason4, obs4): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("confirmed B must reopen review");
    assert_eq!(
        st4, "needs_review",
        "dismissed zero-conf alternate MUST reopen once included in a block: {obs4}"
    );
    assert_eq!(reason4.as_deref(), Some("upstream_inconsistent"));
    assert_eq!(obs4["status"], json!("usdt_different_transfer"));
    assert_eq!(obs4["alternate_txid"], json!(alt_b));
    assert_eq!(obs4["alternate_included"], json!(true));
    assert_eq!(obs4["prior_resolution"]["outcome"], json!("dismissed"));

    // 6. Now that B is confirmed on chain, `Dismissed` MUST be refused!
    assert!(
        resolve_needs_review(
            &pool,
            uuid(&oid),
            active.invoice,
            ReviewOutcome::Dismissed,
            "cannot dismiss confirmed B",
            "ops-bob",
            t4 + Duration::minutes(1),
        )
        .await
        .is_err(),
        "confirmed reopened alternate MUST refuse Dismissed"
    );

    // 7. Only `Refunded` with a valid nonzero Arbitrum hash permanently resolves B.
    let refund_b = "0x9292929292929292929292929292929292929292929292929292929292929292";
    assert!(resolve_needs_review_with_refund_tx(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Refunded,
        "refunded confirmed alternate B",
        Some(refund_b),
        "ops-bob",
        t4 + Duration::minutes(2),
    )
    .await
    .expect("refund confirmed B"));

    // 8. Subsequent confirmed/finalized poll for B MUST stay permanently resolved.
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": alt_b,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 200,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, t4 + Duration::minutes(10)).await;
    let st_final: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("post-refund state");
    assert_eq!(st_final, "resolved");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn resolving_finality_review_with_nested_confirmed_alternate_hands_off_instead_of_discarding(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{
        resolve_needs_review, resolve_needs_review_with_refund_tx, ReviewOutcome,
    };
    use marketplace_service::workers::escalate_stale_usdt_finality;

    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();

    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;

    // Seed a mixed-version `detected_unconfirmed` / `usdt_finality_pending` review
    // carrying a confirmed unresolved alternate B under `prior_usdt_different_transfer`.
    let alt_b = "0x6161616161616161616161616161616161616161616161616161616161616161";
    let day8 = at(1) + Duration::days(8);
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts ( \
             order_id, invoice_id, reference, paykit_api, stack_id, stack_endpoint, \
             payment_reference, operation_id, payment_window_seconds, asset, \
             total_sats, expires_at, prepare_expires_at, allocation_mode, \
             address_fingerprint, released_at, state, review_reason, observation, closed_at \
         ) SELECT \
             id, paykit_invoice_id, paykit_request_reference, paykit_api, \
             paykit_stack_id, paykit_stack_endpoint, paykit_payment_reference, \
             paykit_operation_id, paykit_payment_window_seconds, paykit_asset, \
             paykit_total_sats, paykit_expires_at, paykit_prepare_expires_at, \
             paykit_allocation_mode, paykit_address_fingerprint, $3, 'needs_review', \
             'detected_unconfirmed', $4, $3 \
           FROM orders WHERE id = $1 AND paykit_invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .bind(day8)
    .bind(json!({
        "status": "usdt_finality_pending",
        "finality": "pending",
        "prior_usdt_different_transfer": {
            "status": "usdt_different_transfer",
            "original_txid": TX_HASH,
            "alternate_txid": alt_b,
            "alternate_included": true,
            "alternate_finalized": true,
            "alternate_status": "finalized",
            "alternate_amount_minor": TOTAL_USDT_UNITS,
            "alternate_amount_matched": true,
            "alternate_confirmations": 150,
            "alternate_transfers": [{
                "txid": alt_b,
                "amount_minor": TOTAL_USDT_UNITS,
                "finalized": true,
                "included": true,
                "status": "finalized",
                "amount_matched": true,
                "confirmations": 150,
            }],
        },
    }))
    .execute(&pool)
    .await
    .expect("seed finality review with nested confirmed alternate");

    // 1. Operator dismisses the primary finality review: MUST archive the finality
    //    dismissal in `paykit_attempt_resolutions` AND hand off the row IN PLACE to
    //    `needs_review` / `upstream_inconsistent` / `usdt_different_transfer` preserving B!
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Dismissed,
        "primary finality handled; keep alternate review",
        "ops-alice",
        day8 + Duration::minutes(1),
    )
    .await
    .expect("dismissing finality review hands off nested alternate"));

    let (st_ho, reason_ho, obs_ho): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("read handed-off row");
    assert_eq!(
        st_ho, "needs_review",
        "resolving finality review MUST NOT discard confirmed nested alternate B: {obs_ho}"
    );
    assert_eq!(reason_ho.as_deref(), Some("upstream_inconsistent"));
    assert_eq!(obs_ho["status"], json!("usdt_different_transfer"));
    assert_eq!(obs_ho["alternate_txid"], json!(alt_b));
    assert_eq!(obs_ho["prior_resolution"]["outcome"], json!("dismissed"));
    assert_eq!(
        obs_ho["prior_resolution"]["review_reason"],
        json!("detected_unconfirmed")
    );

    let archived_finality_dismissals: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2 \
           AND action = 'dismissed' AND review_reason = 'detected_unconfirmed' \
           AND observation_status = 'usdt_finality_pending'",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("archived finality dismissal count");
    assert_eq!(archived_finality_dismissals, 1);

    // 2. Handed-off row carrying confirmed B MUST refuse `Dismissed`!
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Dismissed,
        "cannot dismiss confirmed alternate B",
        "ops-bob",
        day8 + Duration::minutes(2),
    )
    .await
    .is_err());

    // 3. Refunding B closes the row cleanly, and subsequent `escalate_stale_usdt_finality`
    //    on the same episode does NOT spuriously re-escalate the already-dismissed finality row!
    let refund_b = "0x9393939393939393939393939393939393939393939393939393939393939393";
    assert!(resolve_needs_review_with_refund_tx(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Refunded,
        "refunded nested alternate B",
        Some(refund_b),
        "ops-bob",
        day8 + Duration::minutes(3),
    )
    .await
    .expect("refund handed-off alternate B"));

    let st_done: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("final state after refunding B");
    assert_eq!(st_done, "resolved");
    assert_eq!(
        escalate_stale_usdt_finality(&pool, day8 + Duration::minutes(10))
            .await
            .expect("repeat sweep same episode"),
        0,
        "same finality episode already dismissed prior to handoff must not spuriously re-escalate"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_settled_poll_and_live_recheck_do_not_write_second_rail_review(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;

    // === Part A: Stale `apply_settled_status` on a USDT-paid order ===
    let o_usdt = active_order(&f).await;
    let oid_usdt = o_usdt.order.order_id.clone();
    let t0 = f.app.clock.now();
    f.paykit.set_marketplace_status(
        o_usdt.invoice,
        usdt_status(
            o_usdt.invoice,
            o_usdt.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, t0).await;
    assert_eq!(
        facts(&pool, &oid_usdt).await.payment_finality.as_deref(),
        Some("pending")
    );

    // Worker A starts settled poll at t1 and pauses with a stale response
    // carrying confirmed second-rail Bitcoin.
    let t1 = t0 + Duration::seconds(60);
    f.paykit.set_marketplace_status(
        o_usdt.invoice,
        status_body(
            o_usdt.invoice,
            o_usdt.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: Some(usdt_leg(2, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    let prior_usdt_calls = f
        .paykit
        .calls()
        .iter()
        .filter(|c| {
            c.path == "/marketplace/payment-requests/status"
                && c.body["invoice_id"] == json!(o_usdt.invoice)
        })
        .count();
    let gate_usdt = f.paykit.hold_marketplace_status(o_usdt.invoice);
    let state_a = f.app.state.clone();
    let worker_a = tokio::spawn(async move {
        let paykit = state_a
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref())
            .expect("paykit client");
        marketplace_service::workers::verify_due_paykit_payments(&state_a, paykit, t1).await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        f.paykit
            .wait_for_marketplace_status_requests(o_usdt.invoice, prior_usdt_calls + 1),
    )
    .await
    .expect("worker A paused on USDT settled poll");

    // Worker B completes a newer poll at t2 > t1 observing NO second-rail Bitcoin.
    let t2 = t1 + Duration::seconds(60);
    f.paykit.clear_marketplace_status_rendezvous();
    f.paykit.set_marketplace_status(
        o_usdt.invoice,
        usdt_status(
            o_usdt.invoice,
            o_usdt.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, t2).await;

    // Release stale Worker A: MUST NOT set `paykit_second_rail_at` or write a
    // `payment_settled` review!
    gate_usdt.wait().await;
    worker_a.await.expect("worker A join").expect("worker A ok");

    let sr_usdt: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT paykit_second_rail_at FROM orders WHERE id = $1::uuid")
            .bind(&oid_usdt)
            .fetch_one(&pool)
            .await
            .expect("read usdt paykit_second_rail_at");
    assert!(
        sr_usdt.is_none(),
        "stale settled USDT poll MUST NOT set paykit_second_rail_at"
    );
    let sr_usdt_reviews: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND review_reason = 'payment_settled'",
    )
    .bind(uuid(&oid_usdt))
    .fetch_one(&pool)
    .await
    .expect("count usdt second-rail reviews");
    assert_eq!(sr_usdt_reviews, 0);

    // === Part B: Stale `apply_settled_status` on a BTC-paid order ===
    let o_btc = active_order(&f).await;
    let oid_btc = o_btc.order.order_id.clone();
    f.paykit.set_marketplace_status(
        o_btc.invoice,
        status_body(
            o_btc.invoice,
            o_btc.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_now(&f.app, t0).await;
    assert_eq!(
        facts(&pool, &oid_btc).await.payment_asset.as_deref(),
        Some("BTC")
    );

    // Worker C starts settled poll at t1 and pauses with a stale response
    // carrying an included second-rail USDT leg.
    f.paykit.set_marketplace_status(
        o_btc.invoice,
        status_body(
            o_btc.invoice,
            o_btc.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: Some(usdt_leg(2, true, true, false)),
                paid_asset: Some("BTC"),
            },
        ),
    );
    let prior_btc_calls = f
        .paykit
        .calls()
        .iter()
        .filter(|c| {
            c.path == "/marketplace/payment-requests/status"
                && c.body["invoice_id"] == json!(o_btc.invoice)
        })
        .count();
    let gate_btc = f.paykit.hold_marketplace_status(o_btc.invoice);
    let state_c = f.app.state.clone();
    let worker_c = tokio::spawn(async move {
        let paykit = state_c
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref())
            .expect("paykit client");
        marketplace_service::workers::verify_due_paykit_payments(&state_c, paykit, t1).await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        f.paykit
            .wait_for_marketplace_status_requests(o_btc.invoice, prior_btc_calls + 1),
    )
    .await
    .expect("worker C paused on BTC settled poll");

    // Worker D completes a newer poll at t2 > t1 with NO USDT second rail.
    f.paykit.clear_marketplace_status_rendezvous();
    f.paykit.set_marketplace_status(
        o_btc.invoice,
        status_body(
            o_btc.invoice,
            o_btc.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_now(&f.app, t2).await;

    gate_btc.wait().await;
    worker_c.await.expect("worker C join").expect("worker C ok");

    let sr_btc: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT paykit_second_rail_at FROM orders WHERE id = $1::uuid")
            .bind(&oid_btc)
            .fetch_one(&pool)
            .await
            .expect("read btc paykit_second_rail_at");
    assert!(
        sr_btc.is_none(),
        "stale settled BTC poll MUST NOT set paykit_second_rail_at"
    );
    let sr_btc_reviews: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND review_reason = 'payment_settled'",
    )
    .bind(uuid(&oid_btc))
    .fetch_one(&pool)
    .await
    .expect("count btc second-rail reviews");
    assert_eq!(sr_btc_reviews, 0);

    // === Part C: Stale `recheck_stale_usdt_finality_once` live recheck ===
    let o_live = active_order(&f).await;
    let oid_live = o_live.order.order_id.clone();
    f.paykit.set_marketplace_status(
        o_live.invoice,
        usdt_status(
            o_live.invoice,
            o_live.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, t0).await;

    let day8 = t0 + Duration::days(8);
    f.paykit.set_marketplace_status(
        o_live.invoice,
        status_body(
            o_live.invoice,
            o_live.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: Some(usdt_leg(200, true, true, true)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    let prior_live_calls = f
        .paykit
        .calls()
        .iter()
        .filter(|c| {
            c.path == "/marketplace/payment-requests/status"
                && c.body["invoice_id"] == json!(o_live.invoice)
        })
        .count();
    let gate_live = f.paykit.hold_marketplace_status(o_live.invoice);
    let state_live = f.app.state.clone();
    let live_order_uuid = uuid(&oid_live);
    let live_seller = f.seller.pubky.clone();
    let live_task = tokio::spawn(async move {
        marketplace_service::workers::recheck_stale_usdt_finality_once(
            &state_live,
            live_order_uuid,
            &live_seller,
            false,
            None,
            day8,
        )
        .await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        f.paykit
            .wait_for_marketplace_status_requests(o_live.invoice, prior_live_calls + 1),
    )
    .await
    .expect("live recheck paused at barrier");

    // While live recheck is in flight, a newer check completes and advances
    // `paykit_last_checked_at` and `paykit_last_check_completed_at`.
    let day8_later = day8 + Duration::seconds(10);
    f.paykit.clear_marketplace_status_rendezvous();
    sqlx::query(
        "UPDATE orders SET paykit_last_checked_at = $2, paykit_last_check_completed_at = $2 \
         WHERE id = $1::uuid",
    )
    .bind(&oid_live)
    .bind(day8_later)
    .execute(&pool)
    .await
    .expect("advance check timestamps while live recheck paused");

    gate_live.wait().await;
    let promoted = live_task
        .await
        .expect("live recheck join")
        .expect("live recheck ok");
    assert!(promoted.is_none(), "stale live recheck must not promote");
    let sr_live: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT paykit_second_rail_at FROM orders WHERE id = $1::uuid")
            .bind(&oid_live)
            .fetch_one(&pool)
            .await
            .expect("read live paykit_second_rail_at");
    assert!(
        sr_live.is_none(),
        "stale live recheck MUST NOT set paykit_second_rail_at"
    );
    let sr_live_reviews: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND review_reason = 'payment_settled'",
    )
    .bind(uuid(&oid_live))
    .fetch_one(&pool)
    .await
    .expect("count live second-rail reviews");
    assert_eq!(sr_live_reviews, 0);

    // === Part D: Contrast: fresh non-stale second-rail poll still records cleanly ===
    let t3 = t2 + Duration::seconds(60);
    f.paykit.set_marketplace_status(
        o_usdt.invoice,
        status_body(
            o_usdt.invoice,
            o_usdt.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: Some(usdt_leg(2, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, t3).await;
    let sr_usdt_fresh: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT paykit_second_rail_at FROM orders WHERE id = $1::uuid")
            .bind(&oid_usdt)
            .fetch_one(&pool)
            .await
            .expect("read fresh usdt paykit_second_rail_at");
    assert!(
        sr_usdt_fresh.is_some(),
        "fresh non-stale second-rail poll MUST still record paykit_second_rail_at"
    );
    let sr_usdt_fresh_reviews: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND review_reason = 'payment_settled'",
    )
    .bind(uuid(&oid_usdt))
    .fetch_one(&pool)
    .await
    .expect("count fresh usdt second-rail reviews");
    assert_eq!(sr_usdt_fresh_reviews, 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn legacy_cumulative_resolved_alternate_txids_does_not_suppress_dismissed_zero_conf_when_confirmed(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{
        resolve_needs_review, resolve_needs_review_with_refund_tx, ReviewOutcome,
    };

    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();
    let t0 = f.app.clock.now();

    // 1. Settle paid USDT order on original transfer TX_HASH (`pending`).
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, t0).await;

    // 2. Seed an exact legacy cumulative-history row:
    //    - Zero-conf alternate B was dismissed earlier (`prior_resolution.outcome = "dismissed"`),
    //    - Alternate D was genuinely refunded earlier (present in `resolved_alternate_txids`
    //      with NO conflicting dismissed record),
    //    - A third alternate C subsequently reopened the row under legacy logic copying
    //      BOTH B and D into cumulative `resolved_alternate_txids`, and C was later refunded.
    let alt_b = "0x7171717171717171717171717171717171717171717171717171717171717171";
    let alt_c = "0x7272727272727272727272727272727272727272727272727272727272727272";
    let alt_d = "0x7373737373737373737373737373737373737373737373737373737373737373";
    let refund_c = "0x9494949494949494949494949494949494949494949494949494949494949494";
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts ( \
             order_id, invoice_id, reference, paykit_api, stack_id, stack_endpoint, \
             payment_reference, operation_id, payment_window_seconds, asset, \
             total_sats, expires_at, prepare_expires_at, allocation_mode, \
             address_fingerprint, released_at, state, review_reason, observation, \
             closed_at, resolution_outcome, resolution_note, resolved_by, resolved_at \
         ) SELECT \
             id, paykit_invoice_id, paykit_request_reference, paykit_api, \
             paykit_stack_id, paykit_stack_endpoint, paykit_payment_reference, \
             paykit_operation_id, paykit_payment_window_seconds, paykit_asset, \
             paykit_total_sats, paykit_expires_at, paykit_prepare_expires_at, \
             paykit_allocation_mode, paykit_address_fingerprint, $3, 'resolved', \
             'upstream_inconsistent', $4, $3, 'refunded', $5, 'ops-alice', $3 \
           FROM orders WHERE id = $1 AND paykit_invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .bind(t0 + Duration::minutes(1))
    .bind(json!({
        "status": "usdt_different_transfer",
        "original_txid": TX_HASH,
        "alternate_txid": alt_c,
        "alternate_included": true,
        "alternate_finalized": true,
        "alternate_status": "finalized",
        "alternate_transfers": [{
            "txid": alt_c,
            "amount_minor": TOTAL_USDT_UNITS,
            "finalized": true,
            "included": true,
            "status": "finalized",
            "amount_matched": true,
            "confirmations": 150,
        }],
        "resolved_alternate_txids": [alt_b, alt_d],
        "prior_resolution": {
            "outcome": "dismissed",
            "status": "usdt_different_transfer",
            "review_reason": "upstream_inconsistent",
            "note": "mempool-only zero-conf B dismissed",
            "resolved_by": "ops-alice",
            "resolved_at": t0,
            "alternate_txid": alt_b,
            "alternate_txids": [alt_b],
        },
    }))
    .bind(refund_c)
    .execute(&pool)
    .await
    .expect("seed legacy cumulative resolved_alternate_txids row");

    // 3. While B remains zero-confirmation, polling stays suppressed (`resolved`).
    let t1 = t0 + Duration::minutes(5);
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": alt_b,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 0,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": false,
                })),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, t1).await;
    let st_zero: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("state while B zero-conf");
    assert_eq!(st_zero, "resolved");

    // 4. Genuinely refunded D (no conflicting dismissed record) stays permanently suppressed.
    let t2 = t1 + Duration::minutes(5);
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": alt_d,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 100,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, t2).await;
    let st_d: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("state for genuinely refunded D");
    assert_eq!(st_d, "resolved");

    // 5. Now B enters a block (`confirmations = 2, included = true`): despite B
    //    having been copied into legacy `resolved_alternate_txids`, its explicit
    //    `prior_resolution.outcome = "dismissed"` reconciles B out of the refunded
    //    set so `flag_different_usdt_transfer` MUST reopen a mandatory-refund review!
    let t3 = t2 + Duration::minutes(5);
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": alt_b,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 2,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": false,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, t3).await;

    let (st_b, reason_b, obs_b): (String, Option<String>, Value) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("read reopened row for confirmed B");
    assert_eq!(
        st_b, "needs_review",
        "legacy resolved_alternate_txids MUST NOT suppress dismissed B once B confirms: {obs_b}"
    );
    assert_eq!(reason_b.as_deref(), Some("upstream_inconsistent"));
    assert_eq!(obs_b["status"], json!("usdt_different_transfer"));
    assert_eq!(obs_b["alternate_txid"], json!(alt_b));
    let kept_resolved = obs_b["resolved_alternate_txids"]
        .as_array()
        .expect("resolved_alternate_txids preserved for C and D");
    assert!(
        kept_resolved.iter().any(|v| v == &json!(alt_d)),
        "genuinely refunded D must remain in resolved_alternate_txids: {obs_b}"
    );
    assert!(
        kept_resolved.iter().any(|v| v == &json!(alt_c)),
        "refunded C must remain in resolved_alternate_txids: {obs_b}"
    );
    assert!(
        !kept_resolved.iter().any(|v| v == &json!(alt_b)),
        "reopened dismissed B must NOT remain in resolved_alternate_txids: {obs_b}"
    );

    // 6. Confirmed B MUST refuse `Dismissed` and close permanently only on `Refunded`.
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Dismissed,
        "cannot dismiss confirmed B",
        "ops-bob",
        t3 + Duration::minutes(1),
    )
    .await
    .is_err());
    let refund_b = "0x9595959595959595959595959595959595959595959595959595959595959595";
    assert!(resolve_needs_review_with_refund_tx(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Refunded,
        "refunded confirmed B",
        Some(refund_b),
        "ops-bob",
        t3 + Duration::minutes(2),
    )
    .await
    .expect("refund confirmed B"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn multi_alternate_usdt_review_requires_per_transfer_refunds_and_keeps_unrefunded_transfers_open(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{
        resolve_needs_review, resolve_needs_review_for_alternates,
        resolve_needs_review_with_refund_tx, AlternateTransferRefund, ReviewOutcome,
    };

    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();
    let t0 = f.app.clock.now();

    // 1. Settle paid USDT order on original TX_HASH (`pending`), then observe two
    //    distinct confirmed alternate transfers B and C merged onto one review.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, t0).await;

    let alt_b = "0x8181818181818181818181818181818181818181818181818181818181818181";
    let alt_c = "0x8282828282828282828282828282828282828282828282828282828282828282";
    let refund_b = "0x9696969696969696969696969696969696969696969696969696969696969696";
    let refund_c = "0x9797979797979797979797979797979797979797979797979797979797979797";

    for (step, alt_tx) in [(1, alt_b), (2, alt_c)] {
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(json!({
                        "tx_hash": alt_tx,
                        "observed_amount": TOTAL_USDT_UNITS.to_string(),
                        "confirmations": 120,
                        "amount_matched": true,
                        "paid_on_time": true,
                        "finalized": true,
                    })),
                    paid_asset: Some("USDT"),
                },
            ),
        );
        poll_now(&f.app, t0 + Duration::minutes(step * 5)).await;
    }

    // 2. Ambiguous single-hash refund without per-transfer targeting MUST be refused!
    let ambiguous_err = resolve_needs_review_with_refund_tx(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Refunded,
        "refunded B only",
        Some(refund_b),
        "ops-alice",
        t0 + Duration::minutes(15),
    )
    .await
    .expect_err("single-hash refund on multi-alternate [B, C] row MUST be refused");
    assert!(
        ambiguous_err
            .to_string()
            .contains("2 unrefunded alternate transfers"),
        "unexpected ambiguous error: {ambiguous_err}"
    );

    // 3. Partial refund targeting ONLY B -> hash_B records audit row for B,
    //    strips B, and KEEPS the review open in `needs_review` with C intact!
    assert!(resolve_needs_review_for_alternates(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Refunded,
        "refunded B only",
        None,
        &[AlternateTransferRefund {
            alternate_txid: alt_b.to_string(),
            refund_tx_hash: refund_b.to_string(),
        }],
        "ops-alice",
        t0 + Duration::minutes(16),
    )
    .await
    .expect("partial refund of B succeeds"));

    let (st_partial, obs_partial): (String, Value) = sqlx::query_as(
        "SELECT state, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("read partial review state");
    assert_eq!(
        st_partial, "needs_review",
        "partial refund of B MUST keep review open for unrefunded C: {obs_partial}"
    );
    let remaining_alts = obs_partial["alternate_transfers"]
        .as_array()
        .expect("remaining alternate_transfers");
    assert_eq!(remaining_alts.len(), 1);
    assert_eq!(remaining_alts[0]["txid"], json!(alt_c));
    assert_eq!(obs_partial["alternate_txid"], json!(alt_c));
    assert_eq!(
        obs_partial["alternate_refunds"][alt_b]["refund_tx_hash"],
        json!(refund_b)
    );

    // Audit table recorded B's exact refund hash.
    let audit_b: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2 AND refund_tx_hash = $3",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .bind(refund_b)
    .fetch_one(&pool)
    .await
    .expect("audit B count");
    assert_eq!(audit_b, 1);

    // 4. Re-polling B stays suppressed; re-polling C keeps C open; dismissing C
    //    is refused; reusing B's refund hash for C is refused!
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": alt_b,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 150,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, t0 + Duration::minutes(20)).await;
    let obs_after_repoll_b: Value = sqlx::query_scalar(
        "SELECT observation FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("obs after repoll B");
    assert_eq!(
        obs_after_repoll_b["alternate_transfers"]
            .as_array()
            .expect("alts")
            .len(),
        1,
        "refunded B must not re-enter open alternate_transfers"
    );

    assert!(resolve_needs_review(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Dismissed,
        "cannot dismiss unrefunded confirmed C",
        "ops-bob",
        t0 + Duration::minutes(21),
    )
    .await
    .is_err());
    assert!(
        resolve_needs_review_with_refund_tx(
            &pool,
            uuid(&oid),
            active.invoice,
            ReviewOutcome::Refunded,
            "cannot reuse B's hash for C",
            Some(refund_b),
            "ops-bob",
            t0 + Duration::minutes(21),
        )
        .await
        .is_err(),
        "reusing hash_B for unrefunded C on the same review MUST be refused"
    );

    // 5. Now only 1 unrefunded alternate (C) remains: single-hash backward-compatible
    //    `resolve_needs_review_with_refund_tx` covers C and transitions row to `resolved`!
    assert!(resolve_needs_review_with_refund_tx(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Refunded,
        "refunded remaining alternate C",
        Some(refund_c),
        "ops-bob",
        t0 + Duration::minutes(22),
    )
    .await
    .expect("refund final remaining alternate C"));

    let (st_done, obs_done): (String, Value) = sqlx::query_as(
        "SELECT state, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("read resolved row");
    assert_eq!(st_done, "resolved");
    assert_eq!(
        obs_done["alternate_refunds"][alt_b]["refund_tx_hash"],
        json!(refund_b)
    );
    assert_eq!(
        obs_done["alternate_refunds"][alt_c]["refund_tx_hash"],
        json!(refund_c)
    );

    // Subsequent polls for BOTH B and C stay permanently resolved.
    for (idx, alt_tx) in [(1, alt_b), (2, alt_c)] {
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(json!({
                        "tx_hash": alt_tx,
                        "observed_amount": TOTAL_USDT_UNITS.to_string(),
                        "confirmations": 200,
                        "amount_matched": true,
                        "paid_on_time": true,
                        "finalized": true,
                    })),
                    paid_asset: Some("USDT"),
                },
            ),
        );
        poll_now(&f.app, t0 + Duration::minutes(25 + idx * 5)).await;
    }
    let st_final: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("final state after both refunded");
    assert_eq!(st_final, "resolved");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn legacy_multi_alternate_resolved_usdt_review_preserves_unrefunded_sibling_on_reopen(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{
        resolve_needs_review_for_alternates_outcome, resolve_needs_review_with_refund_tx,
        AlternateResolveOutcome, AlternateTransferRefund, ReviewOutcome,
    };

    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();
    let t0 = f.app.clock.now();

    // 1. Settle paid USDT order and merge two confirmed alternate transfers B and C.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, t0).await;

    let alt_b = "0xb1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1";
    let alt_c = "0xc2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2";
    let refund_b = "0xd1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1";
    let refund_c = "0xd2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2";

    for (step, alt_tx) in [(1, alt_b), (2, alt_c)] {
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(json!({
                        "tx_hash": alt_tx,
                        "observed_amount": TOTAL_USDT_UNITS.to_string(),
                        "confirmations": 150,
                        "amount_matched": true,
                        "paid_on_time": true,
                        "finalized": true,
                    })),
                    paid_asset: Some("USDT"),
                },
            ),
        );
        poll_now(&f.app, t0 + Duration::minutes(step * 5)).await;
    }

    // 2. Simulate a legacy resolved multi-alternate row (single refund note, NO
    //    explicit `refunded_alternate_txids` / `alternate_refunds` coverage).
    sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET state = 'resolved', \
             resolution_outcome = 'refunded', \
             resolution_note = $3, \
             resolved_by = 'ops-legacy', \
             resolved_at = $4, \
             observation = observation - 'refunded_alternate_txids' - 'alternate_refunds' - 'resolved_alternate_txids' \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .bind("0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")
    .bind(t0 + Duration::minutes(15))
    .execute(&pool)
    .await
    .expect("seed legacy multi-alternate resolved row");

    // 3. Re-observing ONLY B reopens the review -- MUST carry forward unrefunded
    //    sibling C into top-level `alternate_transfers` alongside B!
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(json!({
                    "tx_hash": alt_b,
                    "observed_amount": TOTAL_USDT_UNITS.to_string(),
                    "confirmations": 180,
                    "amount_matched": true,
                    "paid_on_time": true,
                    "finalized": true,
                })),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, t0 + Duration::minutes(20)).await;

    let (state_reopened, obs_reopened): (String, Value) = sqlx::query_as(
        "SELECT state, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("read reopened row");
    assert_eq!(state_reopened, "needs_review");
    let reopened_txids: Vec<String> = obs_reopened["alternate_transfers"]
        .as_array()
        .expect("alternate_transfers array")
        .iter()
        .filter_map(|e| e.get("txid").and_then(Value::as_str).map(str::to_lowercase))
        .collect();
    assert!(
        reopened_txids.contains(&alt_b.to_string()) && reopened_txids.contains(&alt_c.to_string()),
        "reopened legacy multi-alternate review MUST preserve both B and sibling C, got {reopened_txids:?}"
    );

    // 4. Untargeted single-hash resolve MUST fail because sibling C is preserved!
    assert!(
        resolve_needs_review_with_refund_tx(
            &pool,
            uuid(&oid),
            active.invoice,
            ReviewOutcome::Refunded,
            "single hash",
            Some(refund_b),
            "ops-alice",
            t0 + Duration::minutes(25),
        )
        .await
        .is_err(),
        "untargeted resolve MUST fail when unrefunded sibling C is preserved"
    );

    // 5. Refunding B keeps the row `needs_review` with sibling C still open.
    let partial = resolve_needs_review_for_alternates_outcome(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Refunded,
        "refunded B",
        None,
        &[AlternateTransferRefund {
            alternate_txid: alt_b.to_string(),
            refund_tx_hash: refund_b.to_string(),
        }],
        "ops-alice",
        t0 + Duration::minutes(25),
    )
    .await
    .expect("partial refund B");
    assert_eq!(
        partial,
        AlternateResolveOutcome::PartialRefund {
            remaining_alternate_txids: vec![alt_c.to_string()],
        }
    );

    // 6. Refunding C closes the review cleanly.
    let final_res = resolve_needs_review_for_alternates_outcome(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Refunded,
        "refunded C",
        None,
        &[AlternateTransferRefund {
            alternate_txid: alt_c.to_string(),
            refund_tx_hash: refund_c.to_string(),
        }],
        "ops-alice",
        t0 + Duration::minutes(30),
    )
    .await
    .expect("final refund C");
    assert_eq!(final_res, AlternateResolveOutcome::Resolved);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn paykit_attempts_admin_cli_reports_partial_refund_separately_from_final_resolution(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();
    let t0 = f.app.clock.now();

    // 1. Seed a multi-alternate `usdt_different_transfer` review with [alt_a, alt_b].
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, t0).await;

    let alt_a = "0xa1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1";
    let alt_b = "0xa2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2";
    let refund_a = "0xf1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1";
    let refund_b = "0xf2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2";

    for (step, alt_tx) in [(1, alt_a), (2, alt_b)] {
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(json!({
                        "tx_hash": alt_tx,
                        "observed_amount": TOTAL_USDT_UNITS.to_string(),
                        "confirmations": 150,
                        "amount_matched": true,
                        "paid_on_time": true,
                        "finalized": true,
                    })),
                    paid_asset: Some("USDT"),
                },
            ),
        );
        poll_now(&f.app, t0 + Duration::minutes(step * 5)).await;
    }

    // 2. Run the real `paykit-attempts-admin` CLI for partial refund of A:
    //    MUST NOT print `resolved`, and MUST print `partial_refund` + remaining B.
    let db_url = test_database_url(&pool);
    let partial_out = std::process::Command::new(env!("CARGO_BIN_EXE_paykit-attempts-admin"))
        .args([
            "resolve",
            &oid,
            &active.invoice.to_string(),
            "refunded",
            "--alternate-tx",
            alt_a,
            "--refund-tx",
            refund_a,
            "refunded alternate A only",
        ])
        .env("DATABASE_URL", &db_url)
        .env("PAYKIT_ADMIN_OPERATOR", "ops-cli")
        .output()
        .expect("run paykit-attempts-admin partial");
    assert!(
        partial_out.status.success(),
        "partial CLI failed: {}",
        String::from_utf8_lossy(&partial_out.stderr)
    );
    let partial_stdout = String::from_utf8(partial_out.stdout)
        .expect("utf-8 stdout")
        .trim()
        .to_string();
    assert_ne!(
        partial_stdout, "resolved",
        "partial alternate refund CLI MUST NOT print 'resolved'"
    );
    assert!(
        partial_stdout.starts_with("partial_refund") && partial_stdout.contains(alt_b),
        "partial alternate refund CLI must report partial_refund and remaining transfer B, got: {partial_stdout}"
    );
    let state_mid: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("read mid state");
    assert_eq!(state_mid, "needs_review");

    // 3. Run the real `paykit-attempts-admin` CLI for the final remaining transfer B:
    //    NOW prints `resolved` and transitions DB state to `resolved`.
    let final_out = std::process::Command::new(env!("CARGO_BIN_EXE_paykit-attempts-admin"))
        .args([
            "resolve",
            &oid,
            &active.invoice.to_string(),
            "refunded",
            "--alternate-tx",
            alt_b,
            "--refund-tx",
            refund_b,
            "refunded remaining alternate B",
        ])
        .env("DATABASE_URL", &db_url)
        .env("PAYKIT_ADMIN_OPERATOR", "ops-cli")
        .output()
        .expect("run paykit-attempts-admin final");
    assert!(
        final_out.status.success(),
        "final CLI failed: {}",
        String::from_utf8_lossy(&final_out.stderr)
    );
    let final_stdout = String::from_utf8(final_out.stdout)
        .expect("utf-8 stdout")
        .trim()
        .to_string();
    assert_eq!(final_stdout, "resolved");
    let state_done: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("read done state");
    assert_eq!(state_done, "resolved");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_refund_hash_uniqueness_enforced_per_obligation_across_second_rail_handoff_attempts_and_external_refund(
    pool: PgPool,
) {
    use marketplace_service::paykit_attempts::{
        resolve_needs_review, resolve_needs_review_for_alternates_outcome,
        resolve_needs_review_with_refund_tx, AlternateResolveOutcome, AlternateTransferRefund,
        ReviewOutcome,
    };

    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let oid = active.order.order_id.clone();
    let t0 = f.app.clock.now();

    // 1. Settle paid USDT order on original TX_HASH, then observe two confirmed
    //    alternate USDT transfers B and C.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, t0).await;

    let alt_b = "0xb7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7";
    let alt_c = "0xc7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7";
    let hash_h1 = "0x1717171717171717171717171717171717171717171717171717171717171717";
    let hash_h2 = "0x2727272727272727272727272727272727272727272727272727272727272727";
    let hash_h3 = "0x3737373737373737373737373737373737373737373737373737373737373737";
    let hash_h4 = "0x4747474747474747474747474747474747474747474747474747474747474747";

    for (step, alt_tx) in [(1, alt_b), (2, alt_c)] {
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(json!({
                        "tx_hash": alt_tx,
                        "observed_amount": TOTAL_USDT_UNITS.to_string(),
                        "confirmations": 150,
                        "amount_matched": true,
                        "paid_on_time": true,
                        "finalized": true,
                    })),
                    paid_asset: Some("USDT"),
                },
            ),
        );
        poll_now(&f.app, t0 + Duration::minutes(step * 5)).await;
    }

    // 2. Partially refund alternate B using hash H1 -> C remains open.
    let partial = resolve_needs_review_for_alternates_outcome(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Refunded,
        "refunded B only",
        None,
        &[AlternateTransferRefund {
            alternate_txid: alt_b.to_string(),
            refund_tx_hash: hash_h1.to_string(),
        }],
        "ops-alice",
        t0 + Duration::minutes(15),
    )
    .await
    .expect("partial refund B");
    assert_eq!(
        partial,
        AlternateResolveOutcome::PartialRefund {
            remaining_alternate_txids: vec![alt_c.to_string()],
        }
    );

    // 3. Confirmed Bitcoin second-rail money arrives (`flag_second_rail`):
    //    MUST preserve `alternate_refunds[B] == H1`!
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(json!({
                    "txid": "btc-second-rail-r7x",
                    "observed_sats": quoted_sats(),
                    "confirmations": 2,
                    "amount_matched": true,
                    "paid_on_time": true,
                })),
                usdt: Some(usdt_leg(180, true, true, true)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    poll_now(&f.app, t0 + Duration::minutes(20)).await;

    let (sr_reason, sr_obs): (Option<String>, Value) = sqlx::query_as(
        "SELECT review_reason, observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("read second-rail row");
    assert_eq!(sr_reason.as_deref(), Some("payment_settled"));
    assert_eq!(
        sr_obs["alternate_refunds"][alt_b]["refund_tx_hash"],
        json!(hash_h1),
        "flag_second_rail MUST preserve alternate_refunds[B] == H1"
    );

    // 4. Resolve Bitcoin second-rail -> hands off in place back to alternate C
    //    with `alternate_refunds[B] == H1` STILL preserved!
    let handoff = resolve_needs_review_for_alternates_outcome(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Refunded,
        "btc-refund-tx-second-rail",
        None,
        &[],
        "ops-alice",
        t0 + Duration::minutes(25),
    )
    .await
    .expect("resolve second-rail");
    assert_eq!(
        handoff,
        AlternateResolveOutcome::HandedOff {
            remaining_alternate_txids: vec![alt_c.to_string()],
        }
    );
    let handed_obs: Value = sqlx::query_scalar(
        "SELECT observation FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .fetch_one(&pool)
    .await
    .expect("read handed-off obs");
    assert_eq!(
        handed_obs["alternate_refunds"][alt_b]["refund_tx_hash"],
        json!(hash_h1),
        "second-rail handoff MUST preserve alternate_refunds[B] == H1"
    );

    // 5a. Attempting to refund C using B's hash H1 MUST be REJECTED!
    assert!(
        resolve_needs_review_with_refund_tx(
            &pool,
            uuid(&oid),
            active.invoice,
            ReviewOutcome::Refunded,
            "attempting to reuse H1 for C",
            Some(hash_h1),
            "ops-alice",
            t0 + Duration::minutes(30),
        )
        .await
        .is_err(),
        "reusing H1 for C after second-rail handoff MUST be rejected"
    );

    // 5b. Even if `alternate_refunds` were stripped from `observation`, DB +
    //     app per-obligation uniqueness (`paykit_attempt_resolutions`) MUST STILL
    //     reject reusing H1 for C!
    sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET observation = observation - 'alternate_refunds' \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(uuid(&oid))
    .bind(active.invoice)
    .execute(&pool)
    .await
    .expect("strip alternate_refunds to prove audit-backed uniqueness");
    assert!(
        resolve_needs_review_with_refund_tx(
            &pool,
            uuid(&oid),
            active.invoice,
            ReviewOutcome::Refunded,
            "attempting to reuse H1 for C without observation map",
            Some(hash_h1),
            "ops-alice",
            t0 + Duration::minutes(31),
        )
        .await
        .is_err(),
        "audit-backed per-obligation uniqueness MUST reject H1 for C even without alternate_refunds"
    );

    // 5c. Distinct hash H2 refunds C and resolves the review cleanly!
    let c_done = resolve_needs_review_for_alternates_outcome(
        &pool,
        uuid(&oid),
        active.invoice,
        ReviewOutcome::Refunded,
        "refunded C with distinct H2",
        None,
        &[AlternateTransferRefund {
            alternate_txid: alt_c.to_string(),
            refund_tx_hash: hash_h2.to_string(),
        }],
        "ops-alice",
        t0 + Duration::minutes(32),
    )
    .await
    .expect("distinct hash H2 resolves C");
    assert_eq!(c_done, AlternateResolveOutcome::Resolved);

    // 6. Reusing a refund hash across TWO distinct released attempts on the
    //    SAME order MUST be rejected (app + DB)!
    let inv_sup_1 = Uuid::new_v4();
    let inv_sup_2 = Uuid::new_v4();
    for (inv_sup, op) in [(inv_sup_1, "op-sup-1"), (inv_sup_2, "op-sup-2")] {
        sqlx::query(
            "INSERT INTO paykit_superseded_attempts \
             (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
              payment_window_seconds, asset, total_sats, released_at, state, closed_at, \
              observation, review_reason) \
             VALUES ($1, $2, 'upstream', $3, $4, 3600, 'USDT', NULL, $5, \
                     'needs_review', $5, '{\"status\":\"usdt_on_released_attempt\"}'::jsonb, \
                     'other_rail')",
        )
        .bind(uuid(&oid))
        .bind(inv_sup)
        .bind(Uuid::new_v4())
        .bind(op)
        .bind(t0 + Duration::minutes(35))
        .execute(&pool)
        .await
        .expect("seed released attempt");
    }
    assert!(resolve_needs_review(
        &pool,
        uuid(&oid),
        inv_sup_1,
        ReviewOutcome::Refunded,
        hash_h3,
        "ops-alice",
        t0 + Duration::minutes(36),
    )
    .await
    .expect("first released attempt refunded with H3"));
    assert!(
        resolve_needs_review(
            &pool,
            uuid(&oid),
            inv_sup_2,
            ReviewOutcome::Refunded,
            hash_h3,
            "ops-alice",
            t0 + Duration::minutes(37),
        )
        .await
        .is_err(),
        "reusing H3 across two distinct released attempts on the same order MUST fail"
    );

    // 7. Reusing a hash between `orders.external_refund` and a same-order
    //    `paykit_attempt_resolutions` obligation MUST be rejected in BOTH
    //    directions (app AND DB trigger)!
    let (dest_st, dest_bd) = confirm_refund_address(&f, &oid, 9_951).await;
    assert_eq!(dest_st, StatusCode::OK, "{dest_bd}");
    sqlx::query(
        "UPDATE orders SET state = 'cancelled', revision = revision + 1 WHERE id = $1::uuid",
    )
    .bind(&oid)
    .execute(&pool)
    .await
    .expect("cancel order for external refund");

    // Direction A: `paykit_attempt_resolutions` already holds H3 -> `refund.record_external`
    // on the SAME order with H3 MUST be rejected!
    let (dup_ext_st, dup_ext_bd) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            &oid,
            facts(&pool, &oid).await.revision,
            json!({ "amount_minor": TOTAL_CENTS, "transaction_id": hash_h3 }),
            9_952,
        ),
    )
    .await;
    assert_eq!(
        dup_ext_st,
        StatusCode::UNPROCESSABLE_ENTITY,
        "reusing same-order attempt resolution hash H3 on orders.external_refund must fail: {dup_ext_bd}"
    );
    assert_eq!(
        dup_ext_bd["error"]["reason"],
        json!("refund_transaction_already_recorded")
    );

    // Distinct hash H4 succeeds on `orders.external_refund`...
    let (ok_ext_st, ok_ext_bd) = execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            &oid,
            facts(&pool, &oid).await.revision,
            json!({ "amount_minor": TOTAL_CENTS, "transaction_id": hash_h4 }),
            9_953,
        ),
    )
    .await;
    assert_eq!(ok_ext_st, StatusCode::OK, "{ok_ext_bd}");

    // Direction B: `orders.external_refund` now holds H4 -> attempting to resolve
    // `inv_sup_2` on the SAME order with H4 MUST be rejected!
    assert!(
        resolve_needs_review(
            &pool,
            uuid(&oid),
            inv_sup_2,
            ReviewOutcome::Refunded,
            hash_h4,
            "ops-alice",
            t0 + Duration::minutes(40),
        )
        .await
        .is_err(),
        "reusing same-order orders.external_refund hash H4 on paykit_attempt_resolutions MUST fail"
    );
}
