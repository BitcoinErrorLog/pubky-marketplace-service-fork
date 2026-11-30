use std::net::SocketAddr;

use axum::http::HeaderValue;
use url::Url;

use crate::payment_attempt::{MarketplaceAssets, MarketplaceContract};
use crate::payments::{PaykitApi, ENV_PAYKIT_SERVER_API};
use crate::refusal_audit::AuditKeys;
use crate::region_policy::{RegionModes, RegionPolicy};
use crate::store_seller::StoreMode;

/// Default PayPal Website Payments Standard checkout (`_xclick`).
pub const DEFAULT_PAYPAL_CHECKOUT_URL: &str = "https://www.paypal.com/cgi-bin/webscr";

/// Default `DELIVERY_ASSUME_DAYS` when the env var is unset.
pub const DEFAULT_DELIVERY_ASSUME_DAYS: i64 = 14;
/// Default `AUTO_COMPLETE_DAYS` when the env var is unset.
pub const DEFAULT_AUTO_COMPLETE_DAYS: i64 = 14;
/// Default `DELIVERY_SWEEP_BATCH_SIZE`: rows claimed per inner pass
/// (same shape as the paykit/outbox worker batches).
pub const DEFAULT_DELIVERY_SWEEP_BATCH_SIZE: i64 = 100;
/// Default `REVIEW_BLIND_WINDOW_DAYS`: 0 leaves double-blind reviews off.
pub const DEFAULT_REVIEW_BLIND_WINDOW_DAYS: i64 = 0;
/// Largest `REVIEW_BLIND_WINDOW_DAYS` a deployment may set.
pub const MAX_REVIEW_BLIND_WINDOW_DAYS: i64 = 90;
/// Upper bound of `automation_rate_limits.tokens`. Env `rate × burst`
/// capacity must fit this CHECK or process start fails closed.
pub const AUTOMATION_RATE_LIMIT_MAX_TOKENS: i64 = 20_000;
/// Hard deployment-policy ceiling for accepted upstream preparation TTLs.
pub const MAX_PAYKIT_PREPARE_TTL_SECONDS: i64 = 86_400;

/// The default edge header carrying the client's country.
pub const DEFAULT_CLIENT_COUNTRY_HEADER: &str = "x-client-region";

#[derive(Clone)]
pub struct Config {
    pub bind_addr: SocketAddr,
    pub database_url: String,
    /// Optional separate least-privilege writer login; when set, this must not
    /// be the domain URL.
    pub refusal_audit_database_url: Option<String>,
    /// Optional separate retention login; it can execute only the bounded
    /// purge function.
    pub refusal_audit_retention_database_url: Option<String>,
    pub refusal_audit_keys: Option<AuditKeys>,
    /// Exact origins allowed by CORS. Empty means no browser origin is
    /// allowed (non-browser clients are unaffected).
    pub allowed_origins: Vec<HeaderValue>,
    /// Acceptance window (seconds) around server time for an AuthToken's
    /// signing timestamp. Tokens outside `now ± window` are rejected. The
    /// verifying library additionally rejects tokens more than 3 minutes
    /// from system time, so values above 180 only widen the future bound in
    /// deployments where the injected clock diverges from system time.
    pub auth_token_window_seconds: i64,
    pub session_ttl_seconds: i64,
    /// Per-seller sustained request limit for Wave 3a endpoint classes.
    pub automation_rate_limit_per_minute: i64,
    /// Token-bucket capacity multiplier for Wave 3a endpoints.
    pub automation_rate_limit_burst_multiplier: i64,
    /// Seller event cursor retention (`EVENT_RETENTION_DAYS`, default 30).
    pub event_retention_days: i64,
    /// Signed-webhook worker cadence (`WEBHOOK_WORKER_INTERVAL_SECONDS`,
    /// default 10).
    pub webhook_worker_interval_seconds: u64,
    /// Delivery lease duration (`WEBHOOK_LEASE_SECONDS`, default 30).
    pub webhook_lease_seconds: i64,
    /// Maximum delivery attempts before dead-lettering
    /// (`WEBHOOK_MAX_ATTEMPTS`, default 12).
    pub webhook_max_attempts: i32,
    /// Maximum delivery age in hours (`WEBHOOK_MAX_AGE_HOURS`, default 24).
    pub webhook_max_age_hours: i64,
    /// Maximum retained events enqueued for one endpoint in one worker pass.
    pub webhook_enqueue_batch_size: i64,
    /// Maximum endpoints whose enqueue cursor advances in one worker pass.
    pub webhook_enqueue_endpoints_per_pass: i64,
    /// Maximum non-terminal deliveries retained for one seller.
    pub webhook_max_pending_per_seller: i64,
    /// Maximum active endpoints one seller may fan out to.
    pub webhook_max_endpoints_per_seller: i64,
    /// Terminal delivery/dead-letter retention and bounded purge size.
    pub webhook_terminal_retention_days: i64,
    pub webhook_purge_batch_size: i64,
    /// Initial and maximum exponential retry delays.
    pub webhook_retry_base_seconds: i64,
    pub webhook_retry_max_seconds: i64,
    pub worker_interval_seconds: u64,
    pub worker_lease_seconds: i64,
    /// Wall-clock bound on one listing-deletion follower pass. Worker tasks
    /// run in sequence, so it caps how long a slow homeserver can delay the
    /// rest of the pass; it must leave the task lease half its length.
    pub listing_deletion_pass_budget_ms: u64,
    /// Marketplace payment window armed by `payment.register_locks`: the
    /// lock point acquires the order's inventory hold and this window bounds
    /// it — the correlation window IS the hold window. A payment still
    /// awaiting entitlement when it elapses moves to `expired`, the order is
    /// cancelled, and the hold restocks. Deliberately separate from upstream
    /// failure — Locks v1 leaves transport/status failures pending
    /// (ADR-0019 §7).
    pub locks_payment_window_seconds: i64,
    /// Unbound leftover cancel (`CHECKOUT_HOLD_WINDOW_SECONDS`, default
    /// 900, minimum 60). Ordinary `checkout.create` does not hold stock;
    /// this window cancels `pending_payment` rows with `stock_held=false`
    /// and no payment method. Bind / Locks / sandbox acquire the inventory
    /// hold at their own lock point.
    pub checkout_hold_window_seconds: i64,
    /// Hold window armed by a fiat payment-method bind
    /// (`FIAT_PAYMENT_WINDOW_SECONDS`, default 600, minimum 60). PayPal
    /// `_xclick` has no matching inventory TTL; this is the listing restock
    /// clock while the hosted checkout is open.
    pub fiat_payment_window_seconds: i64,
    /// Hold window armed by a bitcoin payment-method bind
    /// (`BITCOIN_PAYMENT_WINDOW_SECONDS`, default 1800, minimum 60). The
    /// same instant is Paykit `expires_at` — never longer than the invoice
    /// the buyer is shown. Honor a deployment value ≥ 60; do not cap below
    /// a live deployment override.
    pub bitcoin_payment_window_seconds: i64,
    /// Largest remaining upstream Paykit preparation TTL Marketplace accepts
    /// (`PAYKIT_MAX_PREPARE_TTL_SECONDS`, default 900, range 60..=86400).
    /// Align this with the producer's configured prepare TTL. Responses above
    /// it are rejected before inventory is committed.
    pub paykit_max_prepare_ttl_seconds: i64,
    /// Hold window armed by `payment.sandbox_advance`'s first transition
    /// out of `awaiting_entitlement`, the sandbox lock point
    /// (`SANDBOX_PAYMENT_WINDOW_SECONDS`, default 900, minimum 60).
    pub sandbox_payment_window_seconds: i64,
    /// Hold window armed at checkout for drop-bound orders, which keep
    /// lock-at-claim (`DROP_CLAIM_WINDOW_SECONDS`, default 600, minimum
    /// 60). A payment lock point re-arms the window to its own span.
    pub drop_claim_window_seconds: i64,
    /// Minimum seconds between lifecycle lookups for one pending
    /// correlation.
    pub locks_poll_seconds: i64,
    /// Minimum seconds between paykit-server status polls for one pending
    /// bitcoin order.
    pub paykit_poll_seconds: i64,
    /// Seconds a failed Paykit availability refresh may serve its last
    /// successful value (`PAYKIT_RAIL_STALE_SECONDS`, default 60).
    pub paykit_rail_stale_seconds: i64,
    /// Days after shipment when a `shipped` order is marked `delivered` on
    /// server time (`DELIVERY_ASSUME_DAYS`, default 14, minimum 1). There is
    /// no carrier tracking feed (ADR-0019); the assumption flags
    /// `delivery_assumed = true` on the order projection so the UI can say
    /// "marked delivered automatically after N days; tell us if it hasn't
    /// arrived".
    pub delivery_assume_days: i64,
    /// Days after delivery when a `delivered` order completes on server time
    /// (`AUTO_COMPLETE_DAYS`, default 14, minimum 1), unless a return or
    /// cancel request is open (those are their own order states, so an open
    /// request takes the order out of the sweep by construction).
    pub auto_complete_days: i64,
    /// Days after an order becomes reviewable during which seller-to-buyer
    /// reviews are double-blind (`REVIEW_BLIND_WINDOW_DAYS`, default 0 = off,
    /// at most 90). Inside the window each side's review stays withheld from
    /// the other and the reviewer's attestations are not served until both
    /// have reviewed or the window ends; past it a seller's review is refused.
    /// 0 leaves reviews exactly as they were.
    pub review_blind_window_days: i64,
    /// Rows claimed per inner delivery/auto-complete sweep pass
    /// (`DELIVERY_SWEEP_BATCH_SIZE`, default 100, minimum 1). The worker
    /// iterates until a pass claims fewer than this many rows or the
    /// per-lease batch cap is hit.
    pub delivery_sweep_batch_size: i64,
    /// The deployment's public web-app URL (`PUBLIC_APP_ORIGIN`: an origin,
    /// e.g. `https://shop.pubky.app`, plus the mount path when the Shop is
    /// served under one, e.g. `https://pubky.app/shop`), used as the buyer return destination on
    /// hosted checkouts that support one (PayPal `_xclick` `return`/
    /// `cancel_return`). Optional: unset omits the return parameters.
    pub public_app_origin: Option<String>,
    /// This service's own public origin (`PUBLIC_SERVICE_ORIGIN`, e.g.
    /// `https://api.example.com`), used to
    /// build gateway callback URLs (PayPal `notify_url` → `/v0/paypal/ipn`).
    /// Optional: unset omits the callback and PayPal payments stay
    /// participant-attested.
    pub public_service_origin: Option<String>,
    /// Whether `payment.sandbox_advance` is accepted at all
    /// (`SANDBOX_PAYMENTS_ENABLED`, default false). The sandbox adapter lets
    /// the buyer drive payment transitions by explicit command; on a
    /// deployment handling real orders that is a self-serve path to `paid`
    /// without money moving, so it must be opt-in per deployment. The
    /// client-side transport allowlist is a UX courtesy, not a boundary —
    /// this flag is the boundary. When on, `pickup_details.set` and the
    /// buyer pickup reveal are refused outright (local pickup design §A8):
    /// no real meeting point can be stored against — or revealed under —
    /// fake money.
    pub sandbox_payments_enabled: bool,
    /// Refuse a checkout or offer checkout that carries a plaintext
    /// delivery address (`REQUIRE_ENCRYPTED_DELIVERY_ADDRESS`, default
    /// false). Off until the Shop release that seals addresses is deployed;
    /// then on, so no client can send the service a readable address.
    pub require_encrypted_delivery_address: bool,
    /// Enforce the EU scope fence (`EU_FENCE_ENABLED`, default false; legal
    /// launch plan C2-C4). On, the service refuses a business or undeclared
    /// seller's sale to a buyer in the EU-27 or GB
    /// (`SELLER_UNAVAILABLE_IN_REGION`),
    /// refuses a sale by an EU-resident seller past 29 paid sales or EUR 2,000
    /// in a calendar year (`SELLER_ANNUAL_LIMIT_REACHED`), and requires
    /// `buyer_country` on `checkout.create`, `offer.create`, `offer.checkout`
    /// and `auction.place_bid`. Off, the service accepts and records
    /// `buyer_country` but refuses nothing on these grounds.
    pub eu_fence_enabled: bool,
    /// Refuse digital lines to buyers in the EU-27 or GB
    /// (`DIGITAL_REGION_BLOCK_ENABLED`, default false; legal launch plan
    /// C3b). Independent of `EU_FENCE_ENABLED`. On, `checkout.create` and
    /// `offer.checkout` with a digital line (any digital
    /// delivery kind, or a Locks listing) need `buyer_country` and are
    /// refused with `DIGITAL_UNAVAILABLE_IN_REGION` for those buyers.
    pub digital_region_block_enabled: bool,
    /// The per-region commerce modes (`REGION_MODES`; see
    /// [`crate::region_policy`]). `None` when unset: the two flags above keep
    /// their exact behaviour. When set it wins: every nuanced region runs C3,
    /// C4 and C3b whatever those flags say, and a blocked region has no
    /// buying, selling or paid unlocks.
    pub region_modes: Option<RegionModes>,
    /// The request header the trusted edge sets to the client's country from
    /// its IP (`CLIENT_COUNTRY_HEADER`, default `x-client-region`), read for the
    /// digital hold. On GCP the load balancer's custom request header
    /// `X-Client-Region:{client_region}`. Stored lowercase.
    pub client_country_header: String,
    /// Days a cancelled-after-payment order's pinned pickup snapshot is
    /// retained as the dispute exhibit when no refund evidence ever lands,
    /// before the ordinary terminal-order purge takes it
    /// (`PICKUP_DISPUTE_RETENTION_DAYS`, default 30, minimum 1; §A3).
    pub pickup_dispute_retention_days: i64,
    /// Largest digital deliverable file, in plaintext bytes
    /// (`DIGITAL_DELIVERY_MAX_BYTES`, default 52,428,800). Exposed as
    /// `/health.digital_delivery_max_bytes`.
    pub digital_delivery_max_bytes: i64,
    /// Days a buyer's sealed delivery email outlives the end of its order
    /// (`BUYER_EMAIL_RETENTION_DAYS`, default 30, minimum 1).
    pub buyer_email_retention_days: i64,
    /// Days a buyer's sealed delivery email outlives an unpaid checkout
    /// that was cancelled or expired (`BUYER_EMAIL_UNPAID_RETENTION_DAYS`,
    /// default 7, minimum 1).
    pub buyer_email_unpaid_retention_days: i64,
    /// Days a Locks checkout snapshot is retained after its payment went
    /// terminal before the worker's locks pass hard-deletes it
    /// (`LOCKS_SNAPSHOT_RETENTION_DAYS`, default 90, minimum 1). The purge
    /// is bounded (oldest first, 500 rows per pass) and runs under the
    /// locks-verification lease.
    pub locks_snapshot_retention_days: i64,
    /// FX feed provider (`FX_FEED_PROVIDER`, default `blocktank`). Marketplace
    /// mode stays pinned to `blocktank` at [`crate::fx::FX_URL`]; single-seller
    /// mode may select a built-in exchange ticker adapter (`kraken`,
    /// `coinbase`, `mempool`, `bitstamp`) or a custom Blocktank-format URL.
    pub fx_feed_provider: crate::fx::FxFeedProvider,
    /// FX feed endpoint URL (`FX_FEED_URL`, default [`crate::fx::FX_URL`]).
    /// Marketplace mode refuses custom URLs and stays pinned to Blocktank;
    /// single-seller mode (`STORE_MODE=single_seller` or `STORE_SELLER_PUBKY`
    /// set) honors operator-chosen URLs. Integration tests may still override
    /// this field in-process.
    pub fx_feed_url: String,
    /// Fiat currencies quoted by the resolved `(fx_feed_provider, fx_feed_url)`.
    pub fx_supported_fiat: &'static [marketplace_domain::currency::Currency],
    /// PayPal `_xclick` checkout base (`PAYPAL_CHECKOUT_URL`). Default is
    /// live `www.paypal.com`; `www.sandbox.paypal.com` is the only other
    /// allowed host.
    pub paypal_checkout_url: String,
    /// The USDT feature flag (`USDT_PAYMENTS_ENABLED`, default false).
    /// It gates new offers only: `/health.usdt_payments`, the `usdt` bind
    /// method and, in later slices, the seller toggle and readiness
    /// lookups. It never gates polling, settlement, review or refunds of an
    /// order that already carries USDT terms.
    pub usdt_payments_enabled: bool,
    /// The assets the deployed paykit-server's Marketplace prepare can carry
    /// (`PAYKIT_MARKETPLACE_ASSETS`, default `BTC`). `USDT` is allowed only
    /// with `PAYKIT_SERVER_API=upstream`, and is offered only when
    /// `paykit_marketplace_contract` is `multi_asset` too.
    pub paykit_marketplace_assets: MarketplaceAssets,
    /// Which request body the service sends to paykit-server's Marketplace
    /// prepare and activate (`PAYKIT_MARKETPLACE_CONTRACT`, default
    /// `legacy`). `multi_asset` needs `PAYKIT_SERVER_API=upstream` and is
    /// independent of USDT: it is set once the deployed paykit-server speaks
    /// the multi-asset contract, whether or not USDT is offered.
    pub paykit_marketplace_contract: MarketplaceContract,
    /// Who marks an order paid (`PAYMENT_CONFIRMATION`, default `seller`).
    /// Frozen on each order at its first payment start
    /// (`orders.payment_confirmation`), so changing it never moves an open
    /// order.
    pub payment_confirmation: PaymentConfirmation,
    /// Who releases a paid order's instant digital lines to the buyer
    /// (`DIGITAL_RELEASE`, default `seller`). Frozen on each such order when
    /// it is paid (`orders.digital_release`).
    pub digital_release: DigitalRelease,
    /// Deployment store mode (`STORE_MODE` / `STORE_SELLER_PUBKY`): marketplace
    /// or single-seller (pinned or first-boot claim, [`crate::store_seller`]).
    pub store_mode: StoreMode,
    /// SHA-256 of the normalized setup code, never its plaintext.
    pub store_claim_code: Option<crate::store_claim::ClaimCode>,
    pub store_claim_session_max_age_seconds: i64,
}

/// Who releases a paid order's instant digital lines (`DIGITAL_RELEASE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DigitalRelease {
    /// The lines are pinned at payment and wait for the seller's release
    /// (`fulfillment.release_digital`, or a confirmation that asks for it).
    #[default]
    Seller,
    /// The earlier behaviour: the payment confirmation releases them.
    Payment,
}

impl DigitalRelease {
    pub fn parse(raw: Option<&str>) -> anyhow::Result<Self> {
        match raw.map(str::trim) {
            None | Some("") | Some("seller") => Ok(Self::Seller),
            Some("payment") => Ok(Self::Payment),
            Some(_) => anyhow::bail!("DIGITAL_RELEASE must be seller or payment"),
        }
    }

    /// The value frozen in `orders.digital_release`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Seller => "seller",
            Self::Payment => "payment",
        }
    }
}

/// Who turns observed money into a paid order (`PAYMENT_CONFIRMATION`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PaymentConfirmation {
    /// The seller's attestation is the only way Bitcoin, USDT and PayPal
    /// money pays an order. Paykit's chain report and PayPal's notification
    /// are shown to the seller as hints.
    #[default]
    Seller,
    /// The earlier behaviour: a matching Paykit report or a verified PayPal
    /// notification pays the order, except for Bitcoin orders of sellers who
    /// opted in with `bitcoinConfirmation: "seller"`.
    Automatic,
}

impl PaymentConfirmation {
    pub fn parse(raw: Option<&str>) -> anyhow::Result<Self> {
        match raw.map(str::trim) {
            None | Some("") | Some("seller") => Ok(Self::Seller),
            Some("automatic") => Ok(Self::Automatic),
            Some(_) => anyhow::bail!("PAYMENT_CONFIRMATION must be seller or automatic"),
        }
    }

    /// The value frozen in `orders.payment_confirmation`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Seller => "seller",
            Self::Automatic => "automatic",
        }
    }
}

impl Config {
    /// The region policy these settings describe: `REGION_MODES` when set,
    /// else the two legacy flags with their separate toggles.
    pub fn region_policy(&self) -> RegionPolicy<'_> {
        match &self.region_modes {
            Some(modes) => RegionPolicy::explicit(modes),
            None => RegionPolicy::legacy(self.eu_fence_enabled, self.digital_region_block_enabled),
        }
    }

    pub fn fx_feed_pinned(&self) -> bool {
        self.fx_feed_provider == crate::fx::FxFeedProvider::Blocktank
            && self.fx_feed_url == crate::fx::FX_URL
    }

    pub fn from_env() -> anyhow::Result<Self> {
        Self::from_env_with_refusal_audit(true)
    }

    /// Parses configuration for `connector-worker`, which never runs refusal
    /// audit and does not require refusal-audit database logins, HMAC keys,
    /// or compliance-attestation env vars.
    pub fn from_env_for_connector_worker() -> anyhow::Result<Self> {
        Self::from_env_with_refusal_audit(false)
    }

    fn from_env_with_refusal_audit(load_refusal_audit: bool) -> anyhow::Result<Self> {
        let database_url = std::env::var("DATABASE_URL")
            .map_err(|_| anyhow::anyhow!("DATABASE_URL must be set"))?;
        let (refusal_audit_database_url, refusal_audit_retention_database_url, refusal_audit_keys) =
            if load_refusal_audit {
                let mut has_refusal_audit_setting = false;
                for name in [
                    "REFUSAL_AUDIT_DATABASE_URL",
                    "REFUSAL_AUDIT_RETENTION_DATABASE_URL",
                    "REFUSAL_AUDIT_HMAC_ROOT_B64",
                    "REFUSAL_AUDIT_HMAC_KEY_EPOCH",
                    "REFUSAL_AUDIT_HMAC_PREVIOUS_ROOT_B64",
                    "REFUSAL_AUDIT_HMAC_PREVIOUS_KEY_EPOCH",
                ] {
                    if optional_env(name)?.is_some() {
                        has_refusal_audit_setting = true;
                    }
                }
                let audit = if has_refusal_audit_setting {
                    let writer_url = required_postgres_url(
                        "REFUSAL_AUDIT_DATABASE_URL",
                        crate::refusal_audit::WRITER_LOGIN,
                    )?;
                    let retention_url = required_postgres_url(
                        "REFUSAL_AUDIT_RETENTION_DATABASE_URL",
                        crate::refusal_audit::RETENTION_LOGIN,
                    )?;
                    reject_audit_url_reuse(&database_url, &writer_url)?;
                    reject_audit_url_reuse(&database_url, &retention_url)?;
                    reject_audit_url_reuse(&writer_url, &retention_url)?;
                    let keys = refusal_audit_keys_from_env()?;
                    (Some(writer_url), Some(retention_url), Some(keys))
                } else {
                    (None, None, None)
                };
                // Compliance-attestation flags are optional; validate UTF-8 and
                // boolean syntax whenever present (including blank or
                // whitespace-only values) without blocking startup when unset
                // or false.
                for name in [
                    "REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED",
                    "REFUSAL_AUDIT_REPLICA_EXPIRY_ATTESTED",
                    "REFUSAL_AUDIT_RESIDUAL_RISK_ACCEPTED",
                ] {
                    if optional_env(name)?.is_some() {
                        let _ = env_bool(name, false)?;
                    }
                }
                audit
            } else {
                (None, None, None)
            };
        let bind_addr = std::env::var("BIND_ADDR")
            .unwrap_or_else(|_| "127.0.0.1:8080".to_string())
            .parse()?;
        let allowed_origins = std::env::var("ALLOWED_ORIGINS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|origin| !origin.is_empty())
            .map(|origin| {
                HeaderValue::from_str(origin)
                    .map_err(|_| anyhow::anyhow!("invalid origin in ALLOWED_ORIGINS"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let auth_token_window_seconds = env_i64("AUTH_TOKEN_WINDOW_SECONDS", 120)?;
        let session_ttl_seconds = env_i64("AUTH_SESSION_TTL_SECONDS", 86_400)?;
        let automation_rate_limit_per_minute =
            positive_i64("AUTOMATION_RATE_LIMIT_PER_MINUTE", 120)?;
        let automation_rate_limit_burst_multiplier =
            positive_i64("AUTOMATION_RATE_LIMIT_BURST_MULTIPLIER", 2)?;
        if automation_rate_limit_burst_multiplier > 10 {
            anyhow::bail!("AUTOMATION_RATE_LIMIT_BURST_MULTIPLIER must be at most 10");
        }
        automation_rate_capacity(
            automation_rate_limit_per_minute,
            automation_rate_limit_burst_multiplier,
        )?;
        let event_retention_days = env_days("EVENT_RETENTION_DAYS", 30)?;
        let webhook_worker_interval_seconds =
            positive_i64("WEBHOOK_WORKER_INTERVAL_SECONDS", 10)?.try_into()?;
        let webhook_lease_seconds = positive_i64("WEBHOOK_LEASE_SECONDS", 30)?;
        let webhook_max_attempts: i32 = positive_i64("WEBHOOK_MAX_ATTEMPTS", 12)?
            .try_into()
            .map_err(|_| anyhow::anyhow!("WEBHOOK_MAX_ATTEMPTS is too large"))?;
        let webhook_max_age_hours = positive_i64("WEBHOOK_MAX_AGE_HOURS", 24)?;
        let webhook_enqueue_batch_size = positive_i64("WEBHOOK_ENQUEUE_BATCH_SIZE", 100)?;
        let webhook_enqueue_endpoints_per_pass =
            positive_i64("WEBHOOK_ENQUEUE_ENDPOINTS_PER_PASS", 100)?;
        let webhook_max_pending_per_seller =
            positive_i64("WEBHOOK_MAX_PENDING_PER_SELLER", 10_000)?;
        let webhook_max_endpoints_per_seller =
            positive_i64("WEBHOOK_MAX_ENDPOINTS_PER_SELLER", 100)?;
        let webhook_terminal_retention_days = positive_i64("WEBHOOK_TERMINAL_RETENTION_DAYS", 30)?;
        let webhook_purge_batch_size = positive_i64("WEBHOOK_PURGE_BATCH_SIZE", 500)?;
        let webhook_retry_base_seconds = positive_i64("WEBHOOK_RETRY_BASE_SECONDS", 5)?;
        let webhook_retry_max_seconds = positive_i64("WEBHOOK_RETRY_MAX_SECONDS", 3_600)?;
        if webhook_retry_max_seconds < webhook_retry_base_seconds {
            anyhow::bail!("WEBHOOK_RETRY_MAX_SECONDS must be at least WEBHOOK_RETRY_BASE_SECONDS");
        }
        let worker_interval_seconds = env_i64("WORKER_INTERVAL_SECONDS", 10)?.try_into()?;
        let worker_lease_seconds = env_i64("WORKER_LEASE_SECONDS", 30)?;
        let listing_deletion_pass_budget_ms =
            positive_i64("LISTING_DELETION_PASS_BUDGET_MS", 10_000)?;
        if listing_deletion_pass_budget_ms.saturating_mul(2) > worker_lease_seconds * 1_000 {
            anyhow::bail!(
                "LISTING_DELETION_PASS_BUDGET_MS must be at most half of WORKER_LEASE_SECONDS"
            );
        }
        let listing_deletion_pass_budget_ms: u64 = listing_deletion_pass_budget_ms.try_into()?;
        let locks_payment_window_seconds = env_i64("LOCKS_PAYMENT_WINDOW_SECONDS", 3_600)?;
        if locks_payment_window_seconds < 60 {
            anyhow::bail!("LOCKS_PAYMENT_WINDOW_SECONDS must be at least 60");
        }
        let checkout_hold_window_seconds = env_i64("CHECKOUT_HOLD_WINDOW_SECONDS", 900)?;
        if checkout_hold_window_seconds < 60 {
            anyhow::bail!("CHECKOUT_HOLD_WINDOW_SECONDS must be at least 60");
        }
        let fiat_payment_window_seconds = env_i64("FIAT_PAYMENT_WINDOW_SECONDS", 600)?;
        if fiat_payment_window_seconds < 60 {
            anyhow::bail!("FIAT_PAYMENT_WINDOW_SECONDS must be at least 60");
        }
        let bitcoin_payment_window_seconds = env_i64("BITCOIN_PAYMENT_WINDOW_SECONDS", 1_800)?;
        if bitcoin_payment_window_seconds < 60 {
            anyhow::bail!("BITCOIN_PAYMENT_WINDOW_SECONDS must be at least 60");
        }
        let paykit_max_prepare_ttl_seconds = bounded_i64(
            "PAYKIT_MAX_PREPARE_TTL_SECONDS",
            900,
            60,
            MAX_PAYKIT_PREPARE_TTL_SECONDS,
        )?;
        let sandbox_payment_window_seconds = env_i64("SANDBOX_PAYMENT_WINDOW_SECONDS", 900)?;
        if sandbox_payment_window_seconds < 60 {
            anyhow::bail!("SANDBOX_PAYMENT_WINDOW_SECONDS must be at least 60");
        }
        let drop_claim_window_seconds = env_i64("DROP_CLAIM_WINDOW_SECONDS", 600)?;
        if drop_claim_window_seconds < 60 {
            anyhow::bail!("DROP_CLAIM_WINDOW_SECONDS must be at least 60");
        }
        let locks_poll_seconds = env_i64("LOCKS_POLL_SECONDS", 30)?;
        if locks_poll_seconds < 1 {
            anyhow::bail!("LOCKS_POLL_SECONDS must be at least 1");
        }
        let paykit_poll_seconds = env_i64("PAYKIT_POLL_SECONDS", 15)?;
        if paykit_poll_seconds < 1 {
            anyhow::bail!("PAYKIT_POLL_SECONDS must be at least 1");
        }
        let paykit_rail_stale_seconds = env_i64("PAYKIT_RAIL_STALE_SECONDS", 60)?;
        if paykit_rail_stale_seconds < paykit_poll_seconds {
            anyhow::bail!("PAYKIT_RAIL_STALE_SECONDS must be at least PAYKIT_POLL_SECONDS");
        }
        let delivery_assume_days = env_days("DELIVERY_ASSUME_DAYS", DEFAULT_DELIVERY_ASSUME_DAYS)?;
        let auto_complete_days = env_days("AUTO_COMPLETE_DAYS", DEFAULT_AUTO_COMPLETE_DAYS)?;
        let review_blind_window_days = parse_review_blind_window_days(
            std::env::var("REVIEW_BLIND_WINDOW_DAYS").ok().as_deref(),
        )?;
        let delivery_sweep_batch_size = env_days(
            "DELIVERY_SWEEP_BATCH_SIZE",
            DEFAULT_DELIVERY_SWEEP_BATCH_SIZE,
        )?;
        let sandbox_payments_enabled = env_bool("SANDBOX_PAYMENTS_ENABLED", false)?;
        let require_encrypted_delivery_address =
            env_bool("REQUIRE_ENCRYPTED_DELIVERY_ADDRESS", false)?;
        let eu_fence_enabled = env_bool("EU_FENCE_ENABLED", false)?;
        let digital_region_block_enabled = env_bool("DIGITAL_REGION_BLOCK_ENABLED", false)?;
        let region_modes = match std::env::var("REGION_MODES") {
            Ok(raw) => {
                let modes = RegionModes::parse(&raw)?;
                for flag in ["EU_FENCE_ENABLED", "DIGITAL_REGION_BLOCK_ENABLED"] {
                    if std::env::var_os(flag).is_some() {
                        tracing::warn!(
                            flag,
                            "{flag} is ignored because REGION_MODES is set; REGION_MODES decides \
                             every region's mode"
                        );
                    }
                }
                Some(modes)
            }
            Err(std::env::VarError::NotPresent) => None,
            Err(std::env::VarError::NotUnicode(_)) => {
                anyhow::bail!("REGION_MODES must be valid UTF-8")
            }
        };
        let client_country_header = std::env::var("CLIENT_COUNTRY_HEADER")
            .ok()
            .map(|value| value.trim().to_ascii_lowercase())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| DEFAULT_CLIENT_COUNTRY_HEADER.to_string());
        if axum::http::HeaderName::from_bytes(client_country_header.as_bytes()).is_err() {
            anyhow::bail!("CLIENT_COUNTRY_HEADER must be a valid HTTP header name");
        }
        let pickup_dispute_retention_days = env_days("PICKUP_DISPUTE_RETENTION_DAYS", 30)?;
        let buyer_email_retention_days = env_days("BUYER_EMAIL_RETENTION_DAYS", 30)?;
        let buyer_email_unpaid_retention_days = env_days("BUYER_EMAIL_UNPAID_RETENTION_DAYS", 7)?;
        let digital_delivery_max_bytes = parse_positive(
            "DIGITAL_DELIVERY_MAX_BYTES",
            std::env::var("DIGITAL_DELIVERY_MAX_BYTES").ok().as_deref(),
            DEFAULT_DIGITAL_DELIVERY_MAX_BYTES,
        )?;
        let locks_snapshot_retention_days = env_days("LOCKS_SNAPSHOT_RETENTION_DAYS", 90)?;
        let store_mode =
            crate::store_seller::store_mode_from_lookup(&|name| std::env::var(name).ok())?;
        let fx_feed =
            crate::fx::fx_feed_from_lookup(&|name| std::env::var(name).ok(), &store_mode)?;
        let fx_feed_provider = fx_feed.provider;
        let fx_supported_fiat = fx_feed.supported_currencies();
        let fx_feed_url = fx_feed.url;
        let public_app_origin = env_app_base("PUBLIC_APP_ORIGIN")?;
        let public_service_origin = env_origin("PUBLIC_SERVICE_ORIGIN")?;
        let paypal_checkout_url =
            parse_paypal_checkout_url(std::env::var("PAYPAL_CHECKOUT_URL").ok().as_deref())?;
        let usdt_payments_enabled = env_bool("USDT_PAYMENTS_ENABLED", false)?;
        // A malformed selector is the payments runtime's error to report;
        // here it only means "not upstream", so `USDT` is refused.
        let paykit_api = std::env::var(ENV_PAYKIT_SERVER_API)
            .ok()
            .and_then(|value| PaykitApi::parse(&value).ok())
            .unwrap_or_default();
        let paykit_marketplace_assets = MarketplaceAssets::parse(
            std::env::var("PAYKIT_MARKETPLACE_ASSETS").ok().as_deref(),
            paykit_api,
        )?;
        let paykit_marketplace_contract = MarketplaceContract::parse(
            std::env::var("PAYKIT_MARKETPLACE_CONTRACT").ok().as_deref(),
            paykit_api,
        )?;
        let payment_confirmation =
            PaymentConfirmation::parse(std::env::var("PAYMENT_CONFIRMATION").ok().as_deref())?;
        let digital_release =
            DigitalRelease::parse(std::env::var("DIGITAL_RELEASE").ok().as_deref())?;
        let store_claim_code = crate::store_claim::claim_code_from_lookup(&store_mode, &|name| {
            std::env::var(name).ok()
        })?;
        let store_claim_session_max_age_seconds = bounded_i64(
            crate::store_claim::ENV_CLAIM_SESSION_MAX_AGE_SECONDS,
            crate::store_claim::DEFAULT_CLAIM_SESSION_MAX_AGE_SECONDS,
            1,
            crate::store_claim::MAX_CLAIM_SESSION_MAX_AGE_SECONDS,
        )?;
        let fx_admission = crate::fx::FxFeedAdmission {
            provider: fx_feed_provider,
            supported_fiat: fx_supported_fiat,
        };
        crate::fx::ensure_multi_asset_fx_admission(paykit_marketplace_contract, fx_admission)?;
        let region_policy = match &region_modes {
            Some(modes) => RegionPolicy::explicit(modes),
            None => RegionPolicy::legacy(eu_fence_enabled, digital_region_block_enabled),
        };
        crate::fx::ensure_region_policy_fx_admission(region_policy, fx_admission)?;
        Ok(Self {
            bind_addr,
            database_url,
            refusal_audit_database_url,
            refusal_audit_retention_database_url,
            refusal_audit_keys,
            allowed_origins,
            auth_token_window_seconds,
            session_ttl_seconds,
            automation_rate_limit_per_minute,
            automation_rate_limit_burst_multiplier,
            event_retention_days,
            webhook_worker_interval_seconds,
            webhook_lease_seconds,
            webhook_max_attempts,
            webhook_max_age_hours,
            webhook_enqueue_batch_size,
            webhook_enqueue_endpoints_per_pass,
            webhook_max_pending_per_seller,
            webhook_max_endpoints_per_seller,
            webhook_terminal_retention_days,
            webhook_purge_batch_size,
            webhook_retry_base_seconds,
            webhook_retry_max_seconds,
            worker_interval_seconds,
            worker_lease_seconds,
            listing_deletion_pass_budget_ms,
            locks_payment_window_seconds,
            checkout_hold_window_seconds,
            fiat_payment_window_seconds,
            bitcoin_payment_window_seconds,
            paykit_max_prepare_ttl_seconds,
            sandbox_payment_window_seconds,
            drop_claim_window_seconds,
            locks_poll_seconds,
            paykit_poll_seconds,
            paykit_rail_stale_seconds,
            delivery_assume_days,
            auto_complete_days,
            review_blind_window_days,
            delivery_sweep_batch_size,
            public_app_origin,
            public_service_origin,
            sandbox_payments_enabled,
            require_encrypted_delivery_address,
            eu_fence_enabled,
            digital_region_block_enabled,
            region_modes,
            client_country_header,
            pickup_dispute_retention_days,
            digital_delivery_max_bytes,
            buyer_email_retention_days,
            buyer_email_unpaid_retention_days,
            locks_snapshot_retention_days,
            fx_feed_provider,
            fx_feed_url,
            fx_supported_fiat,
            paypal_checkout_url,
            usdt_payments_enabled,
            paykit_marketplace_assets,
            paykit_marketplace_contract,
            payment_confirmation,
            digital_release,
            store_mode,
            store_claim_code,
            store_claim_session_max_age_seconds,
        })
    }

    /// Configuration used by the integration test harness.
    pub fn for_tests() -> Self {
        Self {
            bind_addr: "127.0.0.1:0".parse().expect("valid test bind address"),
            database_url: String::new(),
            refusal_audit_database_url: None,
            refusal_audit_retention_database_url: None,
            refusal_audit_keys: None,
            allowed_origins: vec![HeaderValue::from_static("http://localhost:3000")],
            auth_token_window_seconds: 120,
            session_ttl_seconds: 86_400,
            automation_rate_limit_per_minute: 120,
            automation_rate_limit_burst_multiplier: 2,
            event_retention_days: 30,
            webhook_worker_interval_seconds: 3_600,
            webhook_lease_seconds: 30,
            webhook_max_attempts: 12,
            webhook_max_age_hours: 24,
            webhook_enqueue_batch_size: 100,
            webhook_enqueue_endpoints_per_pass: 100,
            webhook_max_pending_per_seller: 10_000,
            webhook_max_endpoints_per_seller: 100,
            webhook_terminal_retention_days: 30,
            webhook_purge_batch_size: 500,
            webhook_retry_base_seconds: 5,
            webhook_retry_max_seconds: 3_600,
            worker_interval_seconds: 3_600,
            worker_lease_seconds: 30,
            listing_deletion_pass_budget_ms: 10_000,
            locks_payment_window_seconds: 3_600,
            checkout_hold_window_seconds: 900,
            // Integration clocks keep the prior 1 h / 2 h rails so bind and
            // late-money tests stay independent of production 600 / 1800
            // defaults. Production `from_env` uses 600 / 1800.
            fiat_payment_window_seconds: 3_600,
            bitcoin_payment_window_seconds: 7_200,
            paykit_max_prepare_ttl_seconds: 900,
            sandbox_payment_window_seconds: 900,
            drop_claim_window_seconds: 600,
            locks_poll_seconds: 30,
            paykit_poll_seconds: 15,
            paykit_rail_stale_seconds: 60,
            delivery_assume_days: DEFAULT_DELIVERY_ASSUME_DAYS,
            auto_complete_days: DEFAULT_AUTO_COMPLETE_DAYS,
            review_blind_window_days: DEFAULT_REVIEW_BLIND_WINDOW_DAYS,
            delivery_sweep_batch_size: DEFAULT_DELIVERY_SWEEP_BATCH_SIZE,
            public_app_origin: Some("https://app.test".to_string()),
            public_service_origin: Some("https://svc.test".to_string()),
            sandbox_payments_enabled: true,
            require_encrypted_delivery_address: false,
            eu_fence_enabled: false,
            digital_region_block_enabled: false,
            region_modes: None,
            client_country_header: DEFAULT_CLIENT_COUNTRY_HEADER.to_string(),
            pickup_dispute_retention_days: 30,
            digital_delivery_max_bytes: DEFAULT_DIGITAL_DELIVERY_MAX_BYTES,
            buyer_email_retention_days: 30,
            buyer_email_unpaid_retention_days: 7,
            locks_snapshot_retention_days: 90,
            fx_feed_provider: crate::fx::FxFeedProvider::Blocktank,
            fx_feed_url: crate::fx::FX_URL.to_string(),
            fx_supported_fiat: &marketplace_domain::currency::Currency::FIAT,
            paypal_checkout_url: DEFAULT_PAYPAL_CHECKOUT_URL.to_string(),
            usdt_payments_enabled: false,
            paykit_marketplace_assets: MarketplaceAssets::BTC_ONLY,
            paykit_marketplace_contract: MarketplaceContract::Legacy,
            // The suites written against automatic settlement keep running
            // it; the seller-confirmed suites set `Seller` explicitly.
            payment_confirmation: PaymentConfirmation::Automatic,
            digital_release: DigitalRelease::Payment,
            store_mode: StoreMode::Marketplace,
            store_claim_code: None,
            store_claim_session_max_age_seconds:
                crate::store_claim::DEFAULT_CLAIM_SESSION_MAX_AGE_SECONDS,
        }
    }
}

impl std::fmt::Debug for Config {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Config")
            .field("bind_addr", &self.bind_addr)
            .field("database_url", &"<redacted>")
            .field("refusal_audit_database_url", &"<redacted>")
            .field("refusal_audit_retention_database_url", &"<redacted>")
            .field("refusal_audit_keys", &self.refusal_audit_keys)
            .finish_non_exhaustive()
    }
}

fn optional_env(name: &str) -> anyhow::Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => anyhow::bail!("{name} must be valid UTF-8"),
    }
}

fn required_env(name: &str) -> anyhow::Result<String> {
    optional_env(name)?.ok_or_else(|| anyhow::anyhow!("{name} must be set"))
}

fn required_postgres_url(name: &str, expected_login: &str) -> anyhow::Result<String> {
    let value = required_env(name)?;
    validate_postgres_url(name, &value, expected_login)?;
    Ok(value)
}

fn validate_postgres_url(name: &str, value: &str, expected_login: &str) -> anyhow::Result<()> {
    let url = Url::parse(value).map_err(|_| anyhow::anyhow!("{name} must be a PostgreSQL URL"))?;
    if !matches!(url.scheme(), "postgres" | "postgresql") {
        anyhow::bail!("{name} must be a PostgreSQL URL");
    }
    if url.username() != expected_login {
        anyhow::bail!("{name} must name its designated refusal-audit login");
    }
    Ok(())
}

fn reject_audit_url_reuse(first: &str, second: &str) -> anyhow::Result<()> {
    let first = Url::parse(first).map_err(|_| anyhow::anyhow!("database URL must be valid"))?;
    let second = Url::parse(second).map_err(|_| anyhow::anyhow!("database URL must be valid"))?;
    let normalized = |url: &Url| {
        (
            if url.scheme() == "postgresql" {
                "postgres"
            } else {
                url.scheme()
            }
            .to_string(),
            url.username().to_string(),
            url.password().map(str::to_string),
            url.host_str().unwrap_or("localhost").to_string(),
            url.port_or_known_default().unwrap_or(5432),
            url.path().trim_start_matches('/').to_string(),
            url.query().map(str::to_string),
        )
    };
    if normalized(&first) == normalized(&second)
        || (!first.username().is_empty()
            && !second.username().is_empty()
            && first.username() == second.username())
    {
        anyhow::bail!("refusal-audit database URLs must use distinct principals");
    }
    Ok(())
}

fn refusal_audit_keys_from_env() -> anyhow::Result<AuditKeys> {
    let active_root = required_env("REFUSAL_AUDIT_HMAC_ROOT_B64")?;
    let active_epoch = required_env("REFUSAL_AUDIT_HMAC_KEY_EPOCH")?;
    let previous_root = optional_env("REFUSAL_AUDIT_HMAC_PREVIOUS_ROOT_B64")?;
    let previous_epoch = optional_env("REFUSAL_AUDIT_HMAC_PREVIOUS_KEY_EPOCH")?;
    AuditKeys::parse(
        &active_root,
        &active_epoch,
        previous_root.as_deref(),
        previous_epoch.as_deref(),
    )
}

fn env_i64(name: &str, default: i64) -> anyhow::Result<i64> {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| anyhow::anyhow!("{name} must be an integer")),
        Err(_) => Ok(default),
    }
}

fn positive_i64(name: &str, default: i64) -> anyhow::Result<i64> {
    let value = env_i64(name, default)?;
    if value < 1 {
        anyhow::bail!("{name} must be at least 1");
    }
    Ok(value)
}

fn bounded_i64(name: &str, default: i64, min: i64, max: i64) -> anyhow::Result<i64> {
    let value = env_i64(name, default)?;
    if !(min..=max).contains(&value) {
        anyhow::bail!("{name} must be between {min} and {max}");
    }
    Ok(value)
}

fn automation_rate_capacity(rate: i64, burst: i64) -> anyhow::Result<i64> {
    let Some(capacity) = rate.checked_mul(burst) else {
        anyhow::bail!(
            "AUTOMATION_RATE_LIMIT_PER_MINUTE × AUTOMATION_RATE_LIMIT_BURST_MULTIPLIER must be at most {AUTOMATION_RATE_LIMIT_MAX_TOKENS}"
        );
    };
    if capacity > AUTOMATION_RATE_LIMIT_MAX_TOKENS {
        anyhow::bail!(
            "AUTOMATION_RATE_LIMIT_PER_MINUTE × AUTOMATION_RATE_LIMIT_BURST_MULTIPLIER must be at most {AUTOMATION_RATE_LIMIT_MAX_TOKENS}"
        );
    }
    Ok(capacity)
}

/// A positive whole-day count from the environment (minimum 1, so a
/// deployment cannot disable or zero out a server-time post-purchase
/// transition).
pub const DEFAULT_DIGITAL_DELIVERY_MAX_BYTES: i64 = 52_428_800;

fn parse_positive(name: &str, raw: Option<&str>, default: i64) -> anyhow::Result<i64> {
    match raw {
        None => Ok(default),
        Some(value) => {
            let parsed: i64 = value
                .trim()
                .parse()
                .map_err(|_| anyhow::anyhow!("{name} must be an integer"))?;
            if parsed < 1 {
                anyhow::bail!("{name} must be at least 1");
            }
            Ok(parsed)
        }
    }
}

fn env_days(name: &str, default: i64) -> anyhow::Result<i64> {
    parse_days(name, std::env::var(name).ok().as_deref(), default)
}

fn parse_days(name: &str, raw: Option<&str>, default: i64) -> anyhow::Result<i64> {
    match raw {
        None => Ok(default),
        Some(value) => {
            let days: i64 = value
                .parse()
                .map_err(|_| anyhow::anyhow!("{name} must be an integer"))?;
            if days < 1 {
                anyhow::bail!("{name} must be at least 1");
            }
            Ok(days)
        }
    }
}

/// `REVIEW_BLIND_WINDOW_DAYS`: 0 (the default) turns double-blind reviews
/// off; 1 to 90 is the window in days.
fn parse_review_blind_window_days(raw: Option<&str>) -> anyhow::Result<i64> {
    let Some(value) = raw else {
        return Ok(DEFAULT_REVIEW_BLIND_WINDOW_DAYS);
    };
    let days: i64 = value
        .parse()
        .map_err(|_| anyhow::anyhow!("REVIEW_BLIND_WINDOW_DAYS must be an integer"))?;
    if !(0..=MAX_REVIEW_BLIND_WINDOW_DAYS).contains(&days) {
        anyhow::bail!(
            "REVIEW_BLIND_WINDOW_DAYS must be between 0 and {MAX_REVIEW_BLIND_WINDOW_DAYS}"
        );
    }
    Ok(days)
}

/// An optional http(s) origin from the environment, normalized without a
/// trailing slash.
fn env_origin(name: &str) -> anyhow::Result<Option<String>> {
    match std::env::var(name) {
        Ok(raw) => {
            let trimmed = raw.trim().trim_end_matches('/').to_string();
            let parsed = url::Url::parse(&trimmed)
                .map_err(|_| anyhow::anyhow!("{name} must be a valid URL"))?;
            if parsed.scheme() != "https" && parsed.scheme() != "http" {
                anyhow::bail!("{name} must be an http(s) origin");
            }
            Ok(Some(trimmed))
        }
        Err(_) => Ok(None),
    }
}

/// The web app's public URL from the environment: an http(s) origin plus an
/// optional mount path, with no trailing slash. A Shop served under a path
/// of another origin (`https://pubky.app/shop`) needs the path, because
/// buyer return links are built as `{value}/marketplace/orders`. A query,
/// fragment or credentials would corrupt that join, so they are refused.
fn env_app_base(name: &str) -> anyhow::Result<Option<String>> {
    match std::env::var(name) {
        Ok(raw) => parse_app_base(name, &raw).map(Some),
        Err(_) => Ok(None),
    }
}

fn parse_app_base(name: &str, raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let parsed = Url::parse(trimmed).map_err(|_| anyhow::anyhow!("{name} must be a valid URL"))?;
    if parsed.scheme() != "https" && parsed.scheme() != "http" {
        anyhow::bail!("{name} must be an http(s) origin, optionally with a mount path");
    }
    if parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        anyhow::bail!("{name} must be an origin with an optional mount path only");
    }
    let raw_path = trimmed
        .split_once("://")
        .and_then(|(_, rest)| rest.split_once('/'))
        .map_or("", |(_, path)| path);
    if raw_path.split('/').any(|segment| {
        let segment = segment.to_ascii_lowercase();
        matches!(
            segment.as_str(),
            "." | ".." | "%2e" | "%2e%2e" | ".%2e" | "%2e."
        )
    }) {
        anyhow::bail!("{name} must not contain dot segments in its mount path");
    }
    Ok(trimmed.to_string())
}

fn env_bool(name: &str, default: bool) -> anyhow::Result<bool> {
    match std::env::var(name) {
        Ok(value) => match value.trim() {
            "true" | "1" => Ok(true),
            "false" | "0" => Ok(false),
            _ => Err(anyhow::anyhow!("{name} must be true, false, 1, or 0")),
        },
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(std::env::VarError::NotUnicode(_)) => anyhow::bail!("{name} must be valid UTF-8"),
    }
}

fn parse_paypal_checkout_url(raw: Option<&str>) -> anyhow::Result<String> {
    let value = raw
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(DEFAULT_PAYPAL_CHECKOUT_URL);
    let parsed = Url::parse(value)
        .map_err(|_| anyhow::anyhow!("PAYPAL_CHECKOUT_URL must be a valid URL"))?;
    if parsed.scheme() != "https" {
        anyhow::bail!("PAYPAL_CHECKOUT_URL must be https");
    }
    let host = parsed.host_str().unwrap_or_default();
    if !matches!(host, "www.paypal.com" | "www.sandbox.paypal.com") {
        anyhow::bail!("PAYPAL_CHECKOUT_URL host must be www.paypal.com or www.sandbox.paypal.com");
    }
    if parsed.path() != "/cgi-bin/webscr" {
        anyhow::bail!("PAYPAL_CHECKOUT_URL path must be /cgi-bin/webscr");
    }
    Ok(format!("https://{host}/cgi-bin/webscr"))
}

#[cfg(test)]
mod tests {
    use super::{
        automation_rate_capacity, parse_app_base, parse_days, parse_paypal_checkout_url,
        parse_review_blind_window_days, refusal_audit_keys_from_env, reject_audit_url_reuse,
        required_postgres_url, validate_postgres_url, Config, DigitalRelease, PaymentConfirmation,
        AUTOMATION_RATE_LIMIT_MAX_TOKENS, DEFAULT_AUTO_COMPLETE_DAYS, DEFAULT_DELIVERY_ASSUME_DAYS,
        DEFAULT_PAYPAL_CHECKOUT_URL,
    };
    use crate::payment_attempt::{MarketplaceAssets, MarketplaceContract};
    use crate::store_seller::StoreMode;

    /// Serializes the environment-mutating test (env is process-global).
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn app_base_accepts_an_origin_with_or_without_a_mount_path() {
        for (raw, expected) in [
            ("https://shop.pubky.app", "https://shop.pubky.app"),
            ("https://shop.pubky.app/", "https://shop.pubky.app"),
            ("https://pubky.app/shop", "https://pubky.app/shop"),
            (
                "  https://staging.pubky.app/shop/ ",
                "https://staging.pubky.app/shop",
            ),
            ("http://localhost:3000", "http://localhost:3000"),
        ] {
            assert_eq!(parse_app_base("PUBLIC_APP_ORIGIN", raw).unwrap(), expected);
        }
    }

    #[test]
    fn app_base_refuses_values_that_would_corrupt_the_return_link() {
        for raw in [
            "pubky.app/shop",
            "ftp://pubky.app/shop",
            "https://pubky.app/shop?x=1",
            "https://pubky.app/shop#top",
            "https://user:pw@pubky.app/shop",
            "https://user@pubky.app/shop",
            "https://pubky.app/shop/../admin",
            "https://pubky.app/./shop",
            "https://pubky.app/shop/%2e%2e/admin",
            "https://pubky.app/shop/.%2E/admin",
        ] {
            assert!(
                parse_app_base("PUBLIC_APP_ORIGIN", raw).is_err(),
                "{raw} should be refused"
            );
        }
    }

    #[test]
    fn from_env_pins_blocktank_in_marketplace_mode_and_refuses_custom_fx_feed() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let config = from_env_with(&[
            ("CHECKOUT_HOLD_WINDOW_SECONDS", None),
            ("FIAT_PAYMENT_WINDOW_SECONDS", None),
            ("BITCOIN_PAYMENT_WINDOW_SECONDS", None),
            ("PAYKIT_MAX_PREPARE_TTL_SECONDS", None),
        ])
        .expect("from_env succeeds with defaults in marketplace mode");
        assert_eq!(
            config.fx_feed_provider,
            crate::fx::FxFeedProvider::Blocktank
        );
        assert_eq!(config.fx_feed_url, crate::fx::FX_URL);
        assert!(config.fx_feed_pinned());
        assert_eq!(config.checkout_hold_window_seconds, 900);
        assert_eq!(config.fiat_payment_window_seconds, 600);
        assert_eq!(config.bitcoin_payment_window_seconds, 1_800);
        assert_eq!(config.paykit_max_prepare_ttl_seconds, 900);

        let pinned = from_env_with(&[
            ("FX_FEED_PROVIDER", Some("blocktank")),
            ("FX_FEED_URL", Some(crate::fx::FX_URL)),
        ])
        .expect("explicit pinned Blocktank URL is allowed in marketplace mode");
        assert!(pinned.fx_feed_pinned());

        let custom_url_err = from_env_with(&[("FX_FEED_URL", Some("https://attacker.example/fx"))])
            .expect_err("marketplace mode refuses custom FX_FEED_URL");
        assert!(
            custom_url_err
                .to_string()
                .contains("allowed only in single-seller mode"),
            "{custom_url_err}"
        );

        let provider_err = from_env_with(&[("FX_FEED_PROVIDER", Some("kraken"))])
            .expect_err("marketplace mode refuses non-blocktank FX_FEED_PROVIDER");
        assert!(
            provider_err
                .to_string()
                .contains("allowed only in single-seller mode"),
            "{provider_err}"
        );

        let explicit_marketplace_err = from_env_with(&[
            ("STORE_MODE", Some("marketplace")),
            ("FX_FEED_PROVIDER", Some("kraken")),
        ])
        .expect_err("explicit STORE_MODE=marketplace refuses custom FX provider");
        assert!(
            explicit_marketplace_err
                .to_string()
                .contains("allowed only in single-seller mode"),
            "{explicit_marketplace_err}"
        );
    }

    #[test]
    fn from_env_honors_custom_fx_feed_in_single_seller_claim_mode() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let claim_kraken = from_env_with(&[
            ("STORE_MODE", Some("single_seller")),
            (
                "FX_FEED_URL",
                Some("https://api.kraken.com/0/public/Trades?pair=XXBTZUSD&count=1"),
            ),
        ])
        .expect("STORE_MODE=single_seller claim mode accepts custom FX feed");
        assert_eq!(
            claim_kraken.store_mode,
            StoreMode::SingleSeller { pinned: None }
        );
        assert_eq!(
            claim_kraken.fx_feed_provider,
            crate::fx::FxFeedProvider::Kraken
        );
        assert_eq!(
            claim_kraken.fx_supported_fiat,
            &[marketplace_domain::currency::Currency::Usd]
        );
        assert!(!claim_kraken.fx_feed_pinned());

        let claim_custom = from_env_with(&[
            ("STORE_MODE", Some("single_seller")),
            ("FX_FEED_PROVIDER", Some("bitstamp")),
        ])
        .expect("STORE_MODE=single_seller claim mode accepts built-in FX provider");
        assert_eq!(
            claim_custom.fx_feed_provider,
            crate::fx::FxFeedProvider::Bitstamp
        );
        assert_eq!(claim_custom.fx_feed_url, crate::fx::BITSTAMP_FX_URL);
        assert!(!claim_custom.fx_feed_pinned());
    }

    #[test]
    fn from_env_honors_custom_fx_feed_and_public_ticker_adapters_in_single_seller_mode() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let seller = marketplace_domain::pubky::encode_pubky(&[5; 32]);

        let custom = from_env_with(&[
            ("STORE_SELLER_PUBKY", Some(seller.as_str())),
            ("FX_FEED_URL", Some("https://fx.solo.example/rates")),
        ])
        .expect("single-seller honors custom Blocktank-format URL");
        assert_eq!(
            custom.fx_feed_provider,
            crate::fx::FxFeedProvider::Blocktank
        );
        assert_eq!(custom.fx_feed_url, "https://fx.solo.example/rates");
        assert!(!custom.fx_feed_pinned());

        let kraken = from_env_with(&[
            ("STORE_SELLER_PUBKY", Some(seller.as_str())),
            ("FX_FEED_PROVIDER", Some("kraken")),
        ])
        .expect("single-seller honors built-in Kraken adapter");
        assert_eq!(kraken.fx_feed_provider, crate::fx::FxFeedProvider::Kraken);
        assert_eq!(kraken.fx_feed_url, crate::fx::KRAKEN_FX_URL);
        assert!(!kraken.fx_feed_pinned());

        let mempool = from_env_with(&[
            ("STORE_SELLER_PUBKY", Some(seller.as_str())),
            ("FX_FEED_URL", Some(crate::fx::MEMPOOL_FX_URL)),
        ])
        .expect("single-seller infers Mempool adapter from official URL");
        assert_eq!(mempool.fx_feed_provider, crate::fx::FxFeedProvider::Mempool);
        assert_eq!(mempool.fx_feed_url, crate::fx::MEMPOOL_FX_URL);
        assert!(!mempool.fx_feed_pinned());

        let self_hosted_coinbase = from_env_with(&[
            ("STORE_SELLER_PUBKY", Some(seller.as_str())),
            ("FX_FEED_PROVIDER", Some("coinbase")),
            ("FX_FEED_URL", Some("http://127.0.0.1:8999/exchange-rates")),
        ])
        .expect("single-seller honors explicit provider with custom URL");
        assert_eq!(
            self_hosted_coinbase.fx_feed_provider,
            crate::fx::FxFeedProvider::Coinbase
        );
        assert_eq!(
            self_hosted_coinbase.fx_feed_url,
            "http://127.0.0.1:8999/exchange-rates"
        );
        assert!(!self_hosted_coinbase.fx_feed_pinned());

        let custom_host_coinbase = from_env_with(&[
            ("STORE_SELLER_PUBKY", Some(seller.as_str())),
            ("FX_FEED_PROVIDER", Some("coinbase")),
            (
                "FX_FEED_URL",
                Some("https://fx.solo.example/v2/exchange-rates"),
            ),
        ])
        .expect("custom Coinbase-format host may omit query when it defaults to BTC");
        assert_eq!(
            custom_host_coinbase.fx_feed_provider,
            crate::fx::FxFeedProvider::Coinbase
        );

        let official_coinbase = from_env_with(&[
            ("STORE_SELLER_PUBKY", Some(seller.as_str())),
            (
                "FX_FEED_URL",
                Some("https://api.coinbase.com/v2/exchange-rates?currency=BTC"),
            ),
        ])
        .expect("official Coinbase URL with currency=BTC boots");
        assert_eq!(
            official_coinbase.fx_feed_provider,
            crate::fx::FxFeedProvider::Coinbase
        );

        for bad_coinbase in [
            "https://api.coinbase.com/v2/exchange-rates",
            "https://api.coinbase.com/v2/exchange-rates/",
            "https://api.coinbase.com/v2/exchange-rates?",
            "https://API.COINBASE.COM/v2/exchange-rates",
            "https://api.coinbase.com./v2/exchange-rates",
            "https://api.coinbase.com/v2/exchange-rates?currency=btc",
        ] {
            for provider in [None, Some("coinbase")] {
                let err = from_env_with(&[
                    ("STORE_SELLER_PUBKY", Some(seller.as_str())),
                    ("FX_FEED_PROVIDER", provider),
                    ("FX_FEED_URL", Some(bad_coinbase)),
                ])
                .expect_err("queryless or non-BTC official Coinbase URL must fail closed at boot");
                assert!(
                    err.to_string().contains("currency=BTC"),
                    "{bad_coinbase} (provider={provider:?}): {err}"
                );
            }
        }

        for bad_url in [
            "http://fx.solo.example/rates",
            "https://169.254.169.254/latest/meta-data/",
            "https://[::ffff:169.254.169.254]/fx",
            "https://[fe80::1]/fx",
        ] {
            assert!(
                from_env_with(&[
                    ("STORE_SELLER_PUBKY", Some(seller.as_str())),
                    ("FX_FEED_URL", Some(bad_url)),
                ])
                .is_err(),
                "{bad_url} must be refused at boot"
            );
        }
    }

    #[test]
    fn upstream_prepare_ttl_config_is_closed_and_bounded() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let previous = std::env::var("PAYKIT_MAX_PREPARE_TTL_SECONDS").ok();
        for (value, accepted) in [
            ("59", false),
            ("60", true),
            ("86400", true),
            ("86401", false),
        ] {
            std::env::set_var("PAYKIT_MAX_PREPARE_TTL_SECONDS", value);
            assert_eq!(
                super::bounded_i64(
                    "PAYKIT_MAX_PREPARE_TTL_SECONDS",
                    900,
                    60,
                    super::MAX_PAYKIT_PREPARE_TTL_SECONDS,
                )
                .is_ok(),
                accepted,
                "value {value}"
            );
        }
        match previous {
            Some(value) => std::env::set_var("PAYKIT_MAX_PREPARE_TTL_SECONDS", value),
            None => std::env::remove_var("PAYKIT_MAX_PREPARE_TTL_SECONDS"),
        }
    }

    #[test]
    fn automation_rate_capacity_matches_tokens_check() {
        assert_eq!(automation_rate_capacity(120, 2).expect("default"), 240);
        assert_eq!(
            automation_rate_capacity(2_000, 10).expect("exact CHECK bound"),
            AUTOMATION_RATE_LIMIT_MAX_TOKENS
        );
        let overflow = automation_rate_capacity(5_000, 10).expect_err("exceeds CHECK");
        assert!(
            overflow
                .to_string()
                .contains(&AUTOMATION_RATE_LIMIT_MAX_TOKENS.to_string()),
            "unexpected: {overflow}"
        );
    }

    #[test]
    fn from_env_rejects_rate_burst_that_exceeds_tokens_check() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let previous_database_url = std::env::var("DATABASE_URL").ok();
        let previous_writer_url = std::env::var("REFUSAL_AUDIT_DATABASE_URL").ok();
        let previous_retention_url = std::env::var("REFUSAL_AUDIT_RETENTION_DATABASE_URL").ok();
        let previous_root = std::env::var("REFUSAL_AUDIT_HMAC_ROOT_B64").ok();
        let previous_epoch = std::env::var("REFUSAL_AUDIT_HMAC_KEY_EPOCH").ok();
        let previous_backup = std::env::var("REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED").ok();
        let previous_replica = std::env::var("REFUSAL_AUDIT_REPLICA_EXPIRY_ATTESTED").ok();
        let previous_risk = std::env::var("REFUSAL_AUDIT_RESIDUAL_RISK_ACCEPTED").ok();
        let previous_rate = std::env::var("AUTOMATION_RATE_LIMIT_PER_MINUTE").ok();
        let previous_burst = std::env::var("AUTOMATION_RATE_LIMIT_BURST_MULTIPLIER").ok();
        std::env::set_var("DATABASE_URL", "postgres://example.invalid/test");
        std::env::set_var(
            "REFUSAL_AUDIT_DATABASE_URL",
            "postgres://marketplace_refusal_audit_writer_login@audit.example/refusal",
        );
        std::env::set_var(
            "REFUSAL_AUDIT_RETENTION_DATABASE_URL",
            "postgres://marketplace_refusal_audit_retention@audit.example/refusal",
        );
        std::env::set_var(
            "REFUSAL_AUDIT_HMAC_ROOT_B64",
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [7u8; 32]),
        );
        std::env::set_var("REFUSAL_AUDIT_HMAC_KEY_EPOCH", "1");
        std::env::set_var("REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED", "true");
        std::env::set_var("REFUSAL_AUDIT_REPLICA_EXPIRY_ATTESTED", "true");
        std::env::set_var("REFUSAL_AUDIT_RESIDUAL_RISK_ACCEPTED", "true");
        std::env::set_var("AUTOMATION_RATE_LIMIT_PER_MINUTE", "5000");
        std::env::set_var("AUTOMATION_RATE_LIMIT_BURST_MULTIPLIER", "10");
        let result = Config::from_env();
        match previous_database_url {
            Some(value) => std::env::set_var("DATABASE_URL", value),
            None => std::env::remove_var("DATABASE_URL"),
        }
        for (name, previous) in [
            ("REFUSAL_AUDIT_DATABASE_URL", previous_writer_url),
            (
                "REFUSAL_AUDIT_RETENTION_DATABASE_URL",
                previous_retention_url,
            ),
            ("REFUSAL_AUDIT_HMAC_ROOT_B64", previous_root),
            ("REFUSAL_AUDIT_HMAC_KEY_EPOCH", previous_epoch),
            ("REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED", previous_backup),
            ("REFUSAL_AUDIT_REPLICA_EXPIRY_ATTESTED", previous_replica),
            ("REFUSAL_AUDIT_RESIDUAL_RISK_ACCEPTED", previous_risk),
            ("AUTOMATION_RATE_LIMIT_PER_MINUTE", previous_rate),
            ("AUTOMATION_RATE_LIMIT_BURST_MULTIPLIER", previous_burst),
        ] {
            match previous {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
        let error = result.expect_err("rate × burst above CHECK must fail closed");
        assert!(
            error
                .to_string()
                .contains(&AUTOMATION_RATE_LIMIT_MAX_TOKENS.to_string()),
            "unexpected: {error}"
        );
    }

    /// Collects what `tracing` logs while it is alive in this thread.
    #[derive(Clone, Default)]
    struct LogBuffer(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log buffer").extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
        type Writer = LogBuffer;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    fn from_env_with_region_env(
        region_modes: Option<&str>,
        eu_fence: Option<&str>,
        digital: Option<&str>,
    ) -> (anyhow::Result<Config>, String) {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let logs = LogBuffer::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish();
        let result = tracing::subscriber::with_default(subscriber, || {
            from_env_with(&[
                ("REGION_MODES", region_modes),
                ("EU_FENCE_ENABLED", eu_fence),
                ("DIGITAL_REGION_BLOCK_ENABLED", digital),
            ])
        });
        let text = String::from_utf8(logs.0.lock().expect("log buffer").clone()).expect("utf8");
        (result, text)
    }

    #[test]
    fn region_modes_unset_keeps_the_legacy_flags_and_their_separate_toggles() {
        for (fence, digital, expect_fence, expect_digital) in [
            (None, None, false, false),
            (Some("true"), None, true, false),
            (None, Some("1"), false, true),
            (Some("1"), Some("true"), true, true),
        ] {
            let (config, logs) = from_env_with_region_env(None, fence, digital);
            let config = config.expect("from_env succeeds");
            assert!(config.region_modes.is_none());
            let policy = config.region_policy();
            assert_eq!(policy.fence_active(), expect_fence);
            assert_eq!(policy.digital_active(), expect_digital);
            assert!(!policy.commerce_active());
            assert!(!logs.contains("REGION_MODES"), "no warning: {logs}");
        }
    }

    #[test]
    fn region_modes_set_wins_and_warns_when_a_legacy_flag_is_also_set() {
        let (config, logs) = from_env_with_region_env(
            Some("EU=blocked,GB=blocked,US=blocked"),
            Some("false"),
            None,
        );
        let config = config.expect("from_env succeeds");
        let policy = config.region_policy();
        assert!(policy.commerce_active());
        assert!(policy.fence_active());
        assert!(!policy.digital_active());
        assert!(
            logs.contains("WARN") && logs.contains("EU_FENCE_ENABLED is ignored"),
            "warns about the ignored flag: {logs}"
        );
        assert!(!logs.contains("DIGITAL_REGION_BLOCK_ENABLED"), "{logs}");

        let (_, logs) = from_env_with_region_env(Some("none"), Some("true"), Some("true"));
        assert!(logs.contains("EU_FENCE_ENABLED is ignored"), "{logs}");
        assert!(
            logs.contains("DIGITAL_REGION_BLOCK_ENABLED is ignored"),
            "{logs}"
        );

        let (_, logs) = from_env_with_region_env(Some("none"), None, None);
        assert!(logs.is_empty(), "no legacy flag, no warning: {logs}");
    }

    #[test]
    fn region_modes_none_turns_every_path_off_whatever_the_legacy_flags_say() {
        let (config, _) = from_env_with_region_env(Some("none"), Some("true"), Some("true"));
        let config = config.expect("from_env succeeds");
        let policy = config.region_policy();
        assert!(!policy.fence_active());
        assert!(!policy.digital_active());
        assert!(!policy.commerce_active());
    }

    #[test]
    fn a_malformed_region_modes_stops_the_service_with_a_clear_error() {
        for raw in ["", "EU", "EU=closed", "EUR=blocked", "none,EU=blocked"] {
            let (config, _) = from_env_with_region_env(Some(raw), None, None);
            let error = config.expect_err(raw).to_string();
            assert!(error.contains("REGION_MODES"), "{raw:?}: {error}");
        }
    }

    #[test]
    fn delivery_day_counts_parse_with_defaults_and_bounds() {
        // Unset falls back to the default; a positive integer parses.
        assert_eq!(
            parse_days("DELIVERY_ASSUME_DAYS", None, DEFAULT_DELIVERY_ASSUME_DAYS).unwrap(),
            DEFAULT_DELIVERY_ASSUME_DAYS
        );
        assert_eq!(
            parse_days("AUTO_COMPLETE_DAYS", Some("30"), DEFAULT_AUTO_COMPLETE_DAYS).unwrap(),
            30
        );

        // Non-integer input is rejected.
        let error = parse_days(
            "DELIVERY_ASSUME_DAYS",
            Some("two"),
            DEFAULT_DELIVERY_ASSUME_DAYS,
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("must be an integer"),
            "unexpected: {error}"
        );

        // Zero and negative counts are rejected: a deployment cannot
        // disable the server-time transitions by configuration.
        for value in ["0", "-3"] {
            let error = parse_days(
                "AUTO_COMPLETE_DAYS",
                Some(value),
                DEFAULT_AUTO_COMPLETE_DAYS,
            )
            .unwrap_err();
            assert!(
                error.to_string().contains("must be at least 1"),
                "unexpected: {error}"
            );
        }
    }

    #[test]
    fn review_blind_window_days_defaults_off_and_is_bounded() {
        assert_eq!(parse_review_blind_window_days(None).unwrap(), 0);
        assert_eq!(parse_review_blind_window_days(Some("0")).unwrap(), 0);
        assert_eq!(parse_review_blind_window_days(Some("14")).unwrap(), 14);
        assert_eq!(parse_review_blind_window_days(Some("90")).unwrap(), 90);
        for value in ["-1", "91", "two", ""] {
            assert!(
                parse_review_blind_window_days(Some(value)).is_err(),
                "{value:?} must be refused"
            );
        }
    }

    #[test]
    fn refusal_audit_writer_url_is_mandatory_distinct_and_valid() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let expected = crate::refusal_audit::WRITER_LOGIN;
        let test_name = "REFUSAL_AUDIT_TEST_DATABASE_URL";
        std::env::remove_var(test_name);
        assert!(required_postgres_url(test_name, expected).is_err());
        std::env::set_var(
            test_name,
            "postgres://marketplace_refusal_audit_writer_login@audit.test/refusal",
        );
        assert!(required_postgres_url(test_name, expected).is_ok());
        std::env::remove_var(test_name);
        assert!(validate_postgres_url(
            "REFUSAL_AUDIT_DATABASE_URL",
            "postgres://marketplace_refusal_audit_writer_login@audit.test/refusal",
            expected,
        )
        .is_ok());
        for value in [
            "not a url",
            "https://marketplace_refusal_audit_writer_login@audit.test/refusal",
            "postgres://postgres@audit.test/refusal",
            "postgres://writer@audit.test/refusal",
        ] {
            assert!(
                validate_postgres_url("REFUSAL_AUDIT_DATABASE_URL", value, expected).is_err(),
                "{value} must be rejected"
            );
        }
        for (first, second) in [
            (
                "postgres://domain@db.test/service",
                "postgres://domain@db.test/service",
            ),
            (
                "postgresql://domain@db.test/service",
                "postgres://domain@db.test:5432/service",
            ),
            (
                "postgres://domain@db.test/service",
                "postgres://domain@alias.test/audit",
            ),
        ] {
            assert!(
                reject_audit_url_reuse(first, second).is_err(),
                "{first} and {second} must be rejected offline"
            );
        }
        assert!(reject_audit_url_reuse(
            "postgres://domain@db.test/service",
            "postgres://marketplace_refusal_audit_writer_login@db.test/service"
        )
        .is_ok());
    }

    #[test]
    fn refusal_audit_hmac_config_is_mandatory_and_strict() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        const NAMES: [&str; 4] = [
            "REFUSAL_AUDIT_HMAC_ROOT_B64",
            "REFUSAL_AUDIT_HMAC_KEY_EPOCH",
            "REFUSAL_AUDIT_HMAC_PREVIOUS_ROOT_B64",
            "REFUSAL_AUDIT_HMAC_PREVIOUS_KEY_EPOCH",
        ];
        let previous = NAMES.map(|name| std::env::var(name).ok());
        let root = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [7_u8; 32]);
        let other = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [8_u8; 32]);
        for name in NAMES {
            std::env::remove_var(name);
        }
        assert!(refusal_audit_keys_from_env().is_err());
        std::env::set_var(NAMES[0], &root);
        assert!(refusal_audit_keys_from_env().is_err());
        std::env::set_var(NAMES[1], "01");
        assert!(refusal_audit_keys_from_env().is_err());
        std::env::set_var(NAMES[1], "2");
        std::env::set_var(NAMES[2], &other);
        assert!(refusal_audit_keys_from_env().is_err());
        std::env::set_var(NAMES[3], "1");
        let keys = refusal_audit_keys_from_env().expect("valid two-epoch configuration");
        assert_eq!(keys.active_epoch, 2);
        assert_eq!(keys.previous_epoch(), Some(1));
        for (name, value) in NAMES.into_iter().zip(previous) {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
    }

    /// Sets environment variables for one test and restores them on drop,
    /// including when an assertion panics.
    struct EnvGuard(Vec<(&'static str, Option<String>)>);

    impl EnvGuard {
        fn set(vars: &[(&'static str, Option<&str>)]) -> Self {
            let previous = vars
                .iter()
                .map(|(name, _)| (*name, std::env::var(name).ok()))
                .collect();
            for (name, value) in vars {
                match value {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
            Self(previous)
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (name, value) in self.0.drain(..) {
                match value {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }
    }

    /// `Config::from_env` with the required settings, plus `extra`.
    fn from_env_with(extra: &[(&'static str, Option<&str>)]) -> anyhow::Result<Config> {
        let root = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [7u8; 32]);
        let mut vars: Vec<(&'static str, Option<&str>)> = vec![
            ("DATABASE_URL", Some("postgres://example.invalid/test")),
            (
                "REFUSAL_AUDIT_DATABASE_URL",
                Some("postgres://marketplace_refusal_audit_writer_login@audit.example/refusal"),
            ),
            (
                "REFUSAL_AUDIT_RETENTION_DATABASE_URL",
                Some("postgres://marketplace_refusal_audit_retention@audit.example/refusal"),
            ),
            ("REFUSAL_AUDIT_HMAC_ROOT_B64", Some(root.as_str())),
            ("REFUSAL_AUDIT_HMAC_KEY_EPOCH", Some("1")),
            ("REFUSAL_AUDIT_HMAC_PREVIOUS_ROOT_B64", None),
            ("REFUSAL_AUDIT_HMAC_PREVIOUS_KEY_EPOCH", None),
            ("REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED", Some("true")),
            ("REFUSAL_AUDIT_REPLICA_EXPIRY_ATTESTED", Some("true")),
            ("REFUSAL_AUDIT_RESIDUAL_RISK_ACCEPTED", Some("true")),
            ("USDT_PAYMENTS_ENABLED", None),
            ("PAYKIT_MARKETPLACE_ASSETS", None),
            ("PAYKIT_MARKETPLACE_CONTRACT", None),
            ("PAYKIT_SERVER_API", None),
            ("PAYMENT_CONFIRMATION", None),
            ("DIGITAL_RELEASE", None),
            ("STORE_MODE", None),
            ("STORE_SELLER_PUBKY", None),
            ("STORE_CLAIM_TOKEN", None),
            ("STORE_CLAIM_SESSION_MAX_AGE_SECONDS", None),
            ("EU_FENCE_ENABLED", None),
            ("DIGITAL_REGION_BLOCK_ENABLED", None),
            ("REGION_MODES", None),
            ("FX_FEED_PROVIDER", None),
            ("FX_FEED_URL", None),
        ];
        vars.extend_from_slice(extra);
        let _guard = EnvGuard::set(&vars);
        Config::from_env()
    }

    #[test]
    fn the_store_seller_selects_single_seller_mode_and_must_be_a_pubky() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let config = from_env_with(&[]).expect("defaults parse");
        assert_eq!(config.store_mode, StoreMode::Marketplace);
        assert_eq!(Config::for_tests().store_mode, StoreMode::Marketplace);
        let seller = marketplace_domain::pubky::encode_pubky(&[3; 32]);
        let config = from_env_with(&[("STORE_SELLER_PUBKY", Some(seller.as_str()))])
            .expect("a pubky parses");
        assert_eq!(
            config.store_mode,
            StoreMode::SingleSeller {
                pinned: Some(seller)
            }
        );
        for value in ["seller", "   "] {
            let error =
                from_env_with(&[("STORE_SELLER_PUBKY", Some(value))]).expect_err("not a pubky");
            assert!(
                error.to_string().starts_with("STORE_SELLER_PUBKY must be"),
                "{value:?}: {error}"
            );
        }
    }

    #[test]
    fn usdt_is_off_and_bitcoin_only_unless_configured() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let config = from_env_with(&[]).expect("defaults parse");
        assert!(!config.usdt_payments_enabled);
        assert_eq!(
            config.paykit_marketplace_assets,
            MarketplaceAssets::BTC_ONLY
        );
        let test_config = Config::for_tests();
        assert!(!test_config.usdt_payments_enabled);
        assert_eq!(
            test_config.paykit_marketplace_assets,
            MarketplaceAssets::BTC_ONLY
        );
    }

    #[test]
    fn the_usdt_flag_is_a_strict_boolean() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        for (value, expected) in [("true", true), ("1", true), ("false", false), ("0", false)] {
            let config = from_env_with(&[("USDT_PAYMENTS_ENABLED", Some(value))])
                .unwrap_or_else(|error| panic!("{value}: {error}"));
            assert_eq!(config.usdt_payments_enabled, expected, "{value}");
        }
        for value in ["yes", "TRUE", "on", "2", ""] {
            let refused =
                from_env_with(&[("USDT_PAYMENTS_ENABLED", Some(value))]).expect_err(value);
            assert!(
                refused.to_string().contains("USDT_PAYMENTS_ENABLED"),
                "{value:?}: {refused}"
            );
        }
    }

    #[test]
    fn payment_confirmation_defaults_to_the_seller() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let config = from_env_with(&[]).expect("defaults parse");
        assert_eq!(config.payment_confirmation, PaymentConfirmation::Seller);
        for (value, expected) in [
            ("seller", PaymentConfirmation::Seller),
            ("", PaymentConfirmation::Seller),
            ("automatic", PaymentConfirmation::Automatic),
        ] {
            let config = from_env_with(&[("PAYMENT_CONFIRMATION", Some(value))])
                .unwrap_or_else(|error| panic!("{value}: {error}"));
            assert_eq!(config.payment_confirmation, expected, "{value:?}");
        }
        for value in ["Seller", "auto", "service", "true"] {
            let refused = from_env_with(&[("PAYMENT_CONFIRMATION", Some(value))]).expect_err(value);
            assert!(
                refused.to_string().contains("PAYMENT_CONFIRMATION"),
                "{value:?}: {refused}"
            );
        }
    }

    #[test]
    fn digital_release_defaults_to_the_seller() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let config = from_env_with(&[]).expect("defaults parse");
        assert_eq!(config.digital_release, DigitalRelease::Seller);
        for (value, expected) in [
            ("seller", DigitalRelease::Seller),
            ("", DigitalRelease::Seller),
            ("payment", DigitalRelease::Payment),
        ] {
            let config = from_env_with(&[("DIGITAL_RELEASE", Some(value))])
                .unwrap_or_else(|error| panic!("{value}: {error}"));
            assert_eq!(config.digital_release, expected, "{value:?}");
        }
        for value in ["Seller", "automatic", "true"] {
            let refused = from_env_with(&[("DIGITAL_RELEASE", Some(value))]).expect_err(value);
            assert!(
                refused.to_string().contains("DIGITAL_RELEASE"),
                "{value:?}: {refused}"
            );
        }
    }

    #[test]
    fn the_flag_alone_does_not_advertise_usdt_to_the_paykit_contract() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let config = from_env_with(&[("USDT_PAYMENTS_ENABLED", Some("true"))]).expect("parses");
        assert!(config.usdt_payments_enabled);
        assert!(!config.paykit_marketplace_assets.includes_usdt());
    }

    #[test]
    fn marketplace_assets_follow_the_paykit_api_selector() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let config = from_env_with(&[
            ("PAYKIT_SERVER_API", Some("upstream")),
            ("PAYKIT_MARKETPLACE_ASSETS", Some("BTC,USDT")),
        ])
        .expect("upstream lists USDT");
        assert!(config.paykit_marketplace_assets.includes_usdt());
        for api in [None, Some("fork"), Some("not-an-api")] {
            let refused = from_env_with(&[
                ("PAYKIT_SERVER_API", api),
                ("PAYKIT_MARKETPLACE_ASSETS", Some("BTC,USDT")),
            ])
            .expect_err("USDT needs upstream");
            assert!(
                refused.to_string().contains("PAYKIT_MARKETPLACE_ASSETS"),
                "{api:?}: {refused}"
            );
        }
        let refused = from_env_with(&[
            ("PAYKIT_SERVER_API", Some("upstream")),
            ("PAYKIT_MARKETPLACE_ASSETS", Some("USDT")),
        ])
        .expect_err("BTC is required");
        assert!(
            refused.to_string().contains("must include BTC"),
            "{refused}"
        );
    }

    #[test]
    fn the_marketplace_contract_is_its_own_setting_and_defaults_to_legacy() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let config = from_env_with(&[]).expect("defaults parse");
        assert_eq!(
            config.paykit_marketplace_contract,
            MarketplaceContract::Legacy
        );
        let config = from_env_with(&[
            ("PAYKIT_SERVER_API", Some("upstream")),
            ("PAYKIT_MARKETPLACE_CONTRACT", Some("multi_asset")),
        ])
        .expect("upstream takes the multi-asset contract with USDT off");
        assert_eq!(
            config.paykit_marketplace_contract,
            MarketplaceContract::MultiAsset
        );
        assert!(!config.usdt_payments_enabled);
        assert!(!config.paykit_marketplace_assets.includes_usdt());
        for api in [None, Some("fork"), Some("not-an-api")] {
            let refused = from_env_with(&[
                ("PAYKIT_SERVER_API", api),
                ("PAYKIT_MARKETPLACE_CONTRACT", Some("multi_asset")),
            ])
            .expect_err("the multi-asset contract needs upstream");
            assert!(
                refused.to_string().contains("PAYKIT_MARKETPLACE_CONTRACT"),
                "{api:?}: {refused}"
            );
        }
        assert!(from_env_with(&[("PAYKIT_MARKETPLACE_CONTRACT", Some("both"))]).is_err());
    }

    #[test]
    fn multi_asset_contract_requires_usd_in_the_fx_feed() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let seller = marketplace_domain::pubky::encode_pubky(&[4; 32]);
        for (fx_url, message) in [
            (
                "https://api.kraken.com/0/public/Trades?pair=XXBTZEUR&count=1",
                crate::fx::MULTI_ASSET_REQUIRES_USD_FX,
            ),
            (
                "https://www.bitstamp.net/api/v2/ticker/btceur/",
                crate::fx::MULTI_ASSET_REQUIRES_USD_FX,
            ),
        ] {
            let refused = from_env_with(&[
                ("STORE_SELLER_PUBKY", Some(seller.as_str())),
                ("PAYKIT_SERVER_API", Some("upstream")),
                ("PAYKIT_MARKETPLACE_CONTRACT", Some("multi_asset")),
                ("FX_FEED_URL", Some(fx_url)),
            ])
            .expect_err("non-USD single-pair feeds cannot run multi_asset");
            assert!(refused.to_string().contains(message), "{fx_url}: {refused}");
        }
        let accepted = from_env_with(&[
            ("STORE_SELLER_PUBKY", Some(seller.as_str())),
            ("PAYKIT_SERVER_API", Some("upstream")),
            ("PAYKIT_MARKETPLACE_CONTRACT", Some("multi_asset")),
            (
                "FX_FEED_URL",
                Some("https://api.kraken.com/0/public/Trades?pair=XXBTZUSD&count=1"),
            ),
        ])
        .expect("USD single-pair is valid with multi_asset");
        assert!(accepted
            .fx_supported_fiat
            .contains(&marketplace_domain::currency::Currency::Usd));
    }

    #[test]
    fn regional_c4_eu_limits_require_eur_in_the_fx_feed_at_boot() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let seller = marketplace_domain::pubky::encode_pubky(&[6; 32]);
        let non_eur_urls = [
            "https://api.kraken.com/0/public/Trades?pair=XXBTZUSD&count=1",
            "https://www.bitstamp.net/api/v2/ticker/btcusd/",
            "https://www.bitstamp.net/api/v2/ticker/btcgbp/",
        ];

        // Legacy EU_FENCE_ENABLED=true and any REGION_MODES with a nuanced EU-27 country
        // refuse non-EUR single-pair feeds in both pinned and claim single-seller modes.
        for store_vars in [
            vec![("STORE_SELLER_PUBKY", Some(seller.as_str()))],
            vec![("STORE_MODE", Some("single_seller"))],
        ] {
            for (region_vars, label) in [
                (vec![("EU_FENCE_ENABLED", Some("true"))], "legacy eu_fence"),
                (
                    vec![("REGION_MODES", Some("EU=nuanced,GB=nuanced"))],
                    "eu+gb nuanced",
                ),
                (
                    vec![("REGION_MODES", Some("EU=nuanced,GB=nuanced,US=blocked"))],
                    "eu+gb nuanced us blocked",
                ),
                (
                    vec![("REGION_MODES", Some("EU=blocked,DE=nuanced"))],
                    "single eu country nuanced",
                ),
                (vec![("REGION_MODES", Some("FR=nuanced"))], "fr nuanced"),
            ] {
                for fx_url in non_eur_urls {
                    let mut vars = store_vars.clone();
                    vars.extend_from_slice(&region_vars);
                    vars.push(("FX_FEED_URL", Some(fx_url)));
                    let err = from_env_with(&vars).expect_err("must reject non-EUR feed");
                    assert!(
                        err.to_string()
                            .contains(crate::fx::EU_LIMITS_REQUIRE_EUR_FX),
                        "{label} / {fx_url}: {err}"
                    );
                }
            }
        }

        // Open-only, blocked-only, digital-only, GB-only-nuanced, and REGION_MODES
        // overrides of EU_FENCE_ENABLED=true all admit USD-only feeds (including multi_asset).
        for (region_vars, label) in [
            (vec![], "all off"),
            (
                vec![("DIGITAL_REGION_BLOCK_ENABLED", Some("true"))],
                "digital only",
            ),
            (vec![("REGION_MODES", Some("none"))], "region_modes none"),
            (
                vec![
                    ("EU_FENCE_ENABLED", Some("true")),
                    ("REGION_MODES", Some("none")),
                ],
                "none overrides legacy eu_fence",
            ),
            (
                vec![
                    ("EU_FENCE_ENABLED", Some("true")),
                    ("REGION_MODES", Some("EU=blocked,GB=blocked,US=blocked")),
                ],
                "blocked launch overrides legacy eu_fence",
            ),
            (
                vec![("REGION_MODES", Some("EU=blocked,GB=nuanced,US=blocked"))],
                "gb nuanced only",
            ),
            (
                vec![("REGION_MODES", Some("US=blocked"))],
                "us blocked only",
            ),
            (
                vec![("REGION_MODES", Some("EU=nuanced,EU=blocked"))],
                "eu overridden to blocked",
            ),
            (
                vec![("REGION_MODES", Some("DE=nuanced,DE=open"))],
                "de overridden to open",
            ),
        ] {
            for fx_url in [
                "https://api.kraken.com/0/public/Trades?pair=XXBTZUSD&count=1",
                "https://www.bitstamp.net/api/v2/ticker/btcusd/",
            ] {
                let mut vars = vec![
                    ("STORE_MODE", Some("single_seller")),
                    ("PAYKIT_SERVER_API", Some("upstream")),
                    ("PAYKIT_MARKETPLACE_CONTRACT", Some("multi_asset")),
                    ("FX_FEED_URL", Some(fx_url)),
                ];
                vars.extend_from_slice(&region_vars);
                let cfg = from_env_with(&vars)
                    .unwrap_or_else(|err| panic!("{label} / {fx_url} must boot: {err}"));
                assert_eq!(
                    cfg.fx_supported_fiat,
                    &[marketplace_domain::currency::Currency::Usd]
                );
            }
        }

        // EUR-only feeds remain valid with nuanced EU under legacy contract,
        // and multi-currency feeds (including Bitstamp all-pairs) stay valid
        // with nuanced EU + multi_asset.
        let eur_legacy = from_env_with(&[
            ("STORE_MODE", Some("single_seller")),
            ("REGION_MODES", Some("EU=nuanced,GB=nuanced")),
            (
                "FX_FEED_URL",
                Some("https://api.kraken.com/0/public/Trades?pair=XXBTZEUR&count=1"),
            ),
        ])
        .expect("EUR-only legacy boots with EU=nuanced");
        assert_eq!(
            eur_legacy.fx_supported_fiat,
            &[marketplace_domain::currency::Currency::Eur]
        );

        let eur_multi_err = from_env_with(&[
            ("STORE_MODE", Some("single_seller")),
            ("REGION_MODES", Some("EU=nuanced,GB=nuanced")),
            ("PAYKIT_SERVER_API", Some("upstream")),
            ("PAYKIT_MARKETPLACE_CONTRACT", Some("multi_asset")),
            (
                "FX_FEED_URL",
                Some("https://www.bitstamp.net/api/v2/ticker/btceur/"),
            ),
        ])
        .expect_err("EUR-only cannot run multi_asset");
        assert!(eur_multi_err
            .to_string()
            .contains(crate::fx::MULTI_ASSET_REQUIRES_USD_FX));

        let bitstamp_all = from_env_with(&[
            ("STORE_MODE", Some("single_seller")),
            ("REGION_MODES", Some("EU=nuanced,GB=nuanced,US=blocked")),
            ("PAYKIT_SERVER_API", Some("upstream")),
            ("PAYKIT_MARKETPLACE_CONTRACT", Some("multi_asset")),
            ("FX_FEED_PROVIDER", Some("bitstamp")),
        ])
        .expect("Bitstamp all-pairs (USD/EUR/GBP) boots with EU=nuanced + multi_asset");
        assert!(bitstamp_all
            .fx_supported_fiat
            .contains(&marketplace_domain::currency::Currency::Usd));
        assert!(bitstamp_all
            .fx_supported_fiat
            .contains(&marketplace_domain::currency::Currency::Eur));
    }

    #[test]
    fn a_malformed_api_selector_is_not_this_modules_error() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let config = from_env_with(&[("PAYKIT_SERVER_API", Some("not-an-api"))])
            .expect("the payments runtime owns that error");
        assert_eq!(
            config.paykit_marketplace_assets,
            MarketplaceAssets::BTC_ONLY
        );
    }

    #[test]
    fn paypal_checkout_url_defaults_to_live_and_allows_sandbox_host() {
        assert_eq!(
            parse_paypal_checkout_url(None).expect("default"),
            DEFAULT_PAYPAL_CHECKOUT_URL
        );
        assert_eq!(
            parse_paypal_checkout_url(Some("https://www.sandbox.paypal.com/cgi-bin/webscr"))
                .expect("sandbox"),
            "https://www.sandbox.paypal.com/cgi-bin/webscr"
        );
        for value in [
            "http://www.paypal.com/cgi-bin/webscr",
            "https://paypal.com/cgi-bin/webscr",
            "https://www.paypal.com/other",
            "https://evil.example/cgi-bin/webscr",
        ] {
            assert!(
                parse_paypal_checkout_url(Some(value)).is_err(),
                "{value} must be rejected"
            );
        }
    }

    #[test]
    fn refusal_audit_logins_and_attestations_are_optional_at_boot() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        // Minimal standard deployment: DATABASE_URL only, zero refusal-audit
        // logins, zero HMAC keys, zero compliance-attestation env vars.
        let minimal = from_env_with(&[
            ("REFUSAL_AUDIT_DATABASE_URL", None),
            ("REFUSAL_AUDIT_RETENTION_DATABASE_URL", None),
            ("REFUSAL_AUDIT_HMAC_ROOT_B64", None),
            ("REFUSAL_AUDIT_HMAC_KEY_EPOCH", None),
            ("REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED", None),
            ("REFUSAL_AUDIT_REPLICA_EXPIRY_ATTESTED", None),
            ("REFUSAL_AUDIT_RESIDUAL_RISK_ACCEPTED", None),
        ])
        .expect("from_env succeeds without refusal-audit env vars");
        assert!(minimal.refusal_audit_database_url.is_none());
        assert!(minimal.refusal_audit_retention_database_url.is_none());
        assert!(minimal.refusal_audit_keys.is_none());

        // Configured refusal-audit works without compliance-attestation flags.
        let without_attestations = from_env_with(&[
            ("REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED", None),
            ("REFUSAL_AUDIT_REPLICA_EXPIRY_ATTESTED", None),
            ("REFUSAL_AUDIT_RESIDUAL_RISK_ACCEPTED", None),
        ])
        .expect("refusal-audit config does not require attestation booleans");
        assert!(without_attestations.refusal_audit_database_url.is_some());
        assert!(without_attestations
            .refusal_audit_retention_database_url
            .is_some());
        assert!(without_attestations.refusal_audit_keys.is_some());

        // False compliance-attestation flags do not block startup either.
        let false_attestations = from_env_with(&[
            ("REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED", Some("false")),
            ("REFUSAL_AUDIT_REPLICA_EXPIRY_ATTESTED", Some("false")),
            ("REFUSAL_AUDIT_RESIDUAL_RISK_ACCEPTED", Some("false")),
        ])
        .expect("false attestation booleans do not refuse boot");
        assert!(false_attestations.refusal_audit_keys.is_some());

        // Partial refusal-audit credentials still fail closed.
        assert!(
            from_env_with(&[("REFUSAL_AUDIT_RETENTION_DATABASE_URL", None)]).is_err(),
            "writer URL without retention URL fails closed"
        );
        assert!(
            from_env_with(&[("REFUSAL_AUDIT_HMAC_ROOT_B64", None)]).is_err(),
            "audit URLs without HMAC root fail closed"
        );
        assert!(
            from_env_with(&[("REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED", Some("notabool"))]).is_err(),
            "malformed optional attestation boolean fails closed"
        );
    }

    #[test]
    fn blank_or_whitespace_refusal_audit_and_attestation_env_vars_fail_closed() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        const REFUSAL_AUDIT_VARS: [&str; 6] = [
            "REFUSAL_AUDIT_DATABASE_URL",
            "REFUSAL_AUDIT_RETENTION_DATABASE_URL",
            "REFUSAL_AUDIT_HMAC_ROOT_B64",
            "REFUSAL_AUDIT_HMAC_KEY_EPOCH",
            "REFUSAL_AUDIT_HMAC_PREVIOUS_ROOT_B64",
            "REFUSAL_AUDIT_HMAC_PREVIOUS_KEY_EPOCH",
        ];
        const ATTESTATION_VARS: [&str; 3] = [
            "REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED",
            "REFUSAL_AUDIT_REPLICA_EXPIRY_ATTESTED",
            "REFUSAL_AUDIT_RESIDUAL_RISK_ACCEPTED",
        ];
        let all_unset = [
            ("REFUSAL_AUDIT_DATABASE_URL", None),
            ("REFUSAL_AUDIT_RETENTION_DATABASE_URL", None),
            ("REFUSAL_AUDIT_HMAC_ROOT_B64", None),
            ("REFUSAL_AUDIT_HMAC_KEY_EPOCH", None),
            ("REFUSAL_AUDIT_HMAC_PREVIOUS_ROOT_B64", None),
            ("REFUSAL_AUDIT_HMAC_PREVIOUS_KEY_EPOCH", None),
            ("REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED", None),
            ("REFUSAL_AUDIT_REPLICA_EXPIRY_ATTESTED", None),
            ("REFUSAL_AUDIT_RESIDUAL_RISK_ACCEPTED", None),
        ];

        // Baseline: all nine vars truly unset succeeds with auditing disabled.
        let unset = from_env_with(&all_unset).expect("truly unset optional vars succeed");
        assert!(unset.refusal_audit_database_url.is_none());
        assert!(unset.refusal_audit_retention_database_url.is_none());
        assert!(unset.refusal_audit_keys.is_none());

        // Any lone blank or whitespace-only refusal-audit setting must fail
        // closed under all-or-nothing validation instead of silently disabling
        // auditing.
        for name in REFUSAL_AUDIT_VARS {
            for blank in ["", "   ", "\t"] {
                let mut overrides = all_unset.to_vec();
                overrides.push((name, Some(blank)));
                assert!(
                    from_env_with(&overrides).is_err(),
                    "lone {name}={blank:?} must fail closed"
                );
            }
        }

        // With valid active refusal-audit credentials, blank or whitespace-only
        // rotation vars (alone or paired) must fail closed rather than being
        // treated as unset.
        for blank in ["", "   "] {
            assert!(
                from_env_with(&[("REFUSAL_AUDIT_HMAC_PREVIOUS_ROOT_B64", Some(blank))]).is_err(),
                "blank REFUSAL_AUDIT_HMAC_PREVIOUS_ROOT_B64={blank:?} must fail closed"
            );
            assert!(
                from_env_with(&[("REFUSAL_AUDIT_HMAC_PREVIOUS_KEY_EPOCH", Some(blank))]).is_err(),
                "blank REFUSAL_AUDIT_HMAC_PREVIOUS_KEY_EPOCH={blank:?} must fail closed"
            );
            assert!(
                from_env_with(&[
                    ("REFUSAL_AUDIT_HMAC_PREVIOUS_ROOT_B64", Some(blank)),
                    ("REFUSAL_AUDIT_HMAC_PREVIOUS_KEY_EPOCH", Some(blank)),
                ])
                .is_err(),
                "paired blank REFUSAL_AUDIT_HMAC_PREVIOUS_*={blank:?} must fail closed"
            );
        }

        // Any present blank or whitespace-only compliance-attestation boolean
        // must fail closed whether refusal auditing is disabled or enabled.
        for name in ATTESTATION_VARS {
            for blank in ["", "   ", "\t"] {
                let mut disabled_overrides = all_unset.to_vec();
                disabled_overrides.push((name, Some(blank)));
                let err_disabled = from_env_with(&disabled_overrides)
                    .expect_err("blank attestation with auditing disabled must fail closed");
                assert!(
                    err_disabled
                        .to_string()
                        .contains("must be true, false, 1, or 0"),
                    "{name}={blank:?}: {err_disabled}"
                );

                let err_enabled = from_env_with(&[(name, Some(blank))])
                    .expect_err("blank attestation with auditing enabled must fail closed");
                assert!(
                    err_enabled
                        .to_string()
                        .contains("must be true, false, 1, or 0"),
                    "{name}={blank:?}: {err_enabled}"
                );
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_refusal_audit_env_fails_closed() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let _guard = ENV_LOCK.lock().expect("env lock");
        let bad = OsStr::from_bytes(b"\xff\xfe");
        for name in [
            "REFUSAL_AUDIT_DATABASE_URL",
            "REFUSAL_AUDIT_HMAC_PREVIOUS_ROOT_B64",
            "REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED",
        ] {
            let previous = std::env::var_os(name);
            let _env = EnvGuard::set(&[
                ("DATABASE_URL", Some("postgres://example.invalid/test")),
                ("REFUSAL_AUDIT_DATABASE_URL", None),
                ("REFUSAL_AUDIT_RETENTION_DATABASE_URL", None),
                ("REFUSAL_AUDIT_HMAC_ROOT_B64", None),
                ("REFUSAL_AUDIT_HMAC_KEY_EPOCH", None),
                ("REFUSAL_AUDIT_HMAC_PREVIOUS_ROOT_B64", None),
                ("REFUSAL_AUDIT_HMAC_PREVIOUS_KEY_EPOCH", None),
                ("REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED", None),
                ("REFUSAL_AUDIT_REPLICA_EXPIRY_ATTESTED", None),
                ("REFUSAL_AUDIT_RESIDUAL_RISK_ACCEPTED", None),
                ("FX_FEED_PROVIDER", None),
                ("FX_FEED_URL", None),
                ("STORE_MODE", None),
                ("STORE_SELLER_PUBKY", None),
                ("STORE_CLAIM_TOKEN", None),
                ("EU_FENCE_ENABLED", None),
                ("REGION_MODES", None),
            ]);
            std::env::set_var(name, bad);
            let result = Config::from_env();
            match previous {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
            let error = result.expect_err("non-UTF-8 refusal-audit env must fail closed");
            assert!(
                error.to_string().contains("must be valid UTF-8"),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn for_tests_defaults_paypal_checkout_to_live() {
        let config = Config::for_tests();
        assert_eq!(config.paypal_checkout_url, DEFAULT_PAYPAL_CHECKOUT_URL);
        assert!(config.refusal_audit_database_url.is_none());
        assert!(config.refusal_audit_retention_database_url.is_none());
        assert!(config.refusal_audit_keys.is_none());
    }

    #[test]
    fn connector_worker_config_ignores_refusal_audit_env_vars() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        // Even with partial or invalid refusal-audit settings in the environment,
        // `connector-worker` boots without requiring refusal-audit credentials.
        let _env = EnvGuard::set(&[
            ("DATABASE_URL", Some("postgres://example.invalid/test")),
            (
                "REFUSAL_AUDIT_DATABASE_URL",
                Some("postgres://partial@audit.invalid/db"),
            ),
            ("REFUSAL_AUDIT_RETENTION_DATABASE_URL", None),
            ("REFUSAL_AUDIT_HMAC_ROOT_B64", None),
            ("REFUSAL_AUDIT_HMAC_KEY_EPOCH", None),
            ("REFUSAL_AUDIT_BACKUP_EXPIRY_ATTESTED", Some("false")),
            ("FX_FEED_PROVIDER", None),
            ("FX_FEED_URL", None),
            ("STORE_SELLER_PUBKY", None),
        ]);
        let config =
            Config::from_env_for_connector_worker().expect("connector worker ignores audit env");
        assert!(config.refusal_audit_database_url.is_none());
        assert!(config.refusal_audit_retention_database_url.is_none());
        assert!(config.refusal_audit_keys.is_none());
    }
}
