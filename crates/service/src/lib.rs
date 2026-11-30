//! Pubky Marketplace Transaction Service.
//!
//! Server-authoritative service for marketplace inventory, reservations,
//! checkout/orders, and payments per ADR-0019, implemented in Rust per
//! ADR-0022 with PostgreSQL as the persistence boundary.

#[cfg(any(test, feature = "test-faults"))]
mod test_migrator;
#[cfg(any(test, feature = "test-faults"))]
pub use test_migrator::TEST_MIGRATOR;

pub mod address_search;
pub mod attestor;
pub mod attestor_publish;
pub mod attestor_records;
pub mod auth;
pub mod automation;
pub mod bitcoin_review;
pub mod capabilities;
pub mod clock;
pub mod command_flight;
pub mod commerce_region;
pub mod config;
pub mod connectors;
pub mod content_lock;
pub mod contracts;
pub mod digital;
pub mod digital_region;
pub mod executor;
pub mod expiry;
pub mod fx;
pub mod grant;
pub mod grant_exchange;
pub mod grant_session;
pub mod handlers;
pub mod homeserver;
pub mod homeserver_transport;
pub mod http;
pub mod inventory;
pub mod listing_availability;
pub mod listing_deletion;
pub mod listing_lifecycle;
pub mod listing_moderation;
pub mod locks;
pub(crate) mod logging;
pub mod migrations;
pub mod model;
pub mod moderation_decisions;
pub mod paykit_attempts;
pub mod payment_attempt;
pub mod payment_availability;
pub mod payment_methods;
pub mod payments;
pub mod pickup;
pub mod priv_keys;
pub mod queries;
pub mod refund_chain;
pub mod refund_destination;
pub mod refusal_audit;
pub mod refusal_audit_admin;
pub mod region_fence;
pub mod region_policy;
pub mod reserve_secrecy;
pub mod resolve_delivery;
pub mod result;
pub mod return_policy;
pub mod review_release;
pub mod rotating_keys;
pub mod seal;
pub mod seller_terms;
pub mod shipping;
pub mod store_binding_admin;
pub mod store_claim;
pub mod store_seller;
pub mod variant_stock;
pub mod workers;

use std::sync::Arc;

use sqlx::PgPool;

use crate::attestor::Attestor;
use crate::clock::Clock;
use crate::config::Config;
use crate::digital::DigitalKeys;
use crate::homeserver::HomeserverListingClient;
use crate::listing_moderation::ListingModerationGate;
use crate::locks::LocksRuntime;
use crate::payment_availability::{BitcoinSetupReadyCache, PaymentAvailabilityCache};
use crate::payments::PaymentsRuntime;
use crate::pickup::PickupKeys;
use crate::priv_keys::PrivKeys;
use crate::refusal_audit::RefusalAuditRuntime;

/// The sealing keys a payment confirmation pins order terms under: the
/// pickup snapshot and the digital delivery pin.
#[derive(Clone, Copy, Default)]
pub struct ConfirmKeys<'a> {
    pub pickup: Option<&'a PickupKeys>,
    pub digital: Option<&'a DigitalKeys>,
    /// The region modes C3 and C4 read, when the fence is on: confirmation
    /// re-checks the seller's annual limit
    /// ([`region_fence::recheck_at_payment`]).
    pub fence: Option<&'a region_policy::RegionModes>,
    /// Who releases instant digital lines on the orders this confirmation
    /// pays (`DIGITAL_RELEASE`).
    pub digital_release: config::DigitalRelease,
    /// Authoritative clock sampled after blocking locks in confirmation and
    /// payment-start fences.
    pub clock: Option<&'a dyn Clock>,
}

impl std::fmt::Debug for ConfirmKeys<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfirmKeys")
            .field("pickup", &self.pickup.is_some())
            .field("digital", &self.digital.is_some())
            .field("fence", &self.fence)
            .field("digital_release", &self.digital_release)
            .field("clock", &self.clock.is_some())
            .finish()
    }
}

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub clock: Arc<dyn Clock>,
    pub config: Arc<Config>,
    /// Exhaustive runtime store state. No Option means serve everyone.
    pub store: Arc<store_seller::StoreBinding>,
    pub store_limiters: Arc<store_claim::StoreLimiters>,
    /// Locks verification keys and lifecycle client. `None` on sandbox-only
    /// deployments: `payment.register_locks` is refused and the lifecycle
    /// poller is not scheduled (fail closed; see [`locks::runtime_from_env`]).
    pub locks: Option<Arc<LocksRuntime>>,
    /// The attestor signing identity (ADR 0024). `None` when the deployment
    /// carries no attestor key: reviews still work but no purchase
    /// attestations are issued, no annotations are recorded, and the weekly
    /// stat job does not run (fail closed;
    /// see [`attestor::Attestor::from_env`]).
    pub attestor: Option<Arc<Attestor>>,
    /// Writes the attestor's profile and annotations to its own homeserver
    /// (`ATTESTOR_PUBLISH_ENABLED`). `None` when publishing is off: the worker
    /// task does not run and no network call is made (see
    /// [`attestor_publish::AttestorPublisher::from_env`]).
    pub attestor_publisher: Option<Arc<attestor_publish::AttestorPublisher>>,
    /// Reads a recorded USDT refund's transaction on Arbitrum One
    /// (`ARBITRUM_RPC_URL`); `None` records it unchecked.
    pub refund_chain: Option<Arc<dyn refund_chain::RefundChain>>,
    /// The homeserver listing-record fetch backing `listing.sync`. Required
    /// in production (`HOMESERVER_URL`, or `HOMESERVER_RESOLUTION=pkarr`);
    /// `None` only in tests that do not exercise sync, where the command is
    /// refused (fail closed).
    pub homeserver: Option<Arc<dyn HomeserverListingClient>>,
    /// Single flight for commands that read the homeserver before their
    /// executor transaction (`listing.register` with a public record).
    pub command_flights: command_flight::CommandFlights,
    /// Single flight per order for payment-method binds so external FX HTTP
    /// fetches stay outside PostgreSQL transactions while concurrent binds
    /// for the same order serialize cleanly.
    pub bind_flights: command_flight::CommandFlights,
    /// Seller payment-method rails: seller-secret sealing, PayPal IPN
    /// verification and the signed Paykit client. `None` when
    /// `STRIPE_KEY_ENCRYPTION_KEY` (the seller-secret key) is unset: the
    /// whole `/v0` payment-methods surface is refused (fail closed; see
    /// [`payments::payments_runtime_from_env`]).
    pub payments: Option<Arc<PaymentsRuntime>>,
    /// Cached Paykit rail and seller claim availability.
    pub payment_availability: PaymentAvailabilityCache,
    /// The last `ready` per seller for the seller's own `bitcoin_setup`,
    /// served only when the paykit-server ask fails.
    pub bitcoin_setup_ready: BitcoinSetupReadyCache,
    /// The pickup-details sealing keys (local pickup design §A1). `None`
    /// when `PICKUP_DETAILS_ENCRYPTION_KEY` is unset: pickup is OFF —
    /// `pickup_details.set` is refused, no details are ever stored
    /// plaintext, and `pickup_available` reports false (all-or-none gating;
    /// see [`pickup::pickup_keys_from_env`]).
    pub pickup: Option<Arc<PickupKeys>>,
    /// The digital delivery sealing keys (digital delivery design §4.1).
    /// `None` when `DIGITAL_DELIVERY_ENCRYPTION_KEY` is unset: digital
    /// delivery is off, `digital_delivery.set` and digital checkout lines
    /// are refused, and `digital_delivery_available` reports false.
    pub digital: Option<Arc<DigitalKeys>>,
    /// The sealing keys for per-user `/priv` data keys. `None` when
    /// `PRIV_DATA_KEY_ENCRYPTION_KEY` is unset: `GET /v1/me/priv-keys`
    /// answers `priv_keys_unavailable` and `priv_keys_available` reports
    /// false.
    pub priv_keys: Option<Arc<PrivKeys>>,
    /// Per-endpoint cache of pinned-stack readiness identities for the
    /// resolve delivery arm (§B.8.8: 15 s TTL, per endpoint).
    pub resolve_pin_cache: resolve_delivery::ResolvePinCache,
    /// Optional refusal-audit writer runtime. Installed when the deployment
    /// configures the refusal-audit database logins and HMAC keys; `None`
    /// otherwise.
    pub refusal_audit: Option<Arc<RefusalAuditRuntime>>,
    /// The retention connection is distinct from both domain and writer
    /// pools; its login is limited to the purge function.
    pub refusal_audit_retention_pool: Option<PgPool>,
    /// Durable Pubky grant-flow runtime. `None` keeps the rollout surface
    /// disabled; no legacy or in-memory fallback is used.
    pub grant: Option<Arc<grant::GrantRuntime>>,
    /// Marketplace sessions minted from the Shop's sign-in grant. `None`
    /// (the default) answers `grant_session_unavailable`.
    pub grant_session: Option<Arc<grant_session::GrantSessionConfig>>,
    /// The address autocomplete proxy (`POST /v0/address/suggest`). `None`
    /// when `ADDRESS_SEARCH_DISABLED` is set or in tests that do not use it:
    /// the route then answers `address_search_unavailable`.
    pub address_search: Option<Arc<address_search::AddressSearchRuntime>>,
    /// The index moderation gate checked before a checkout, a bid or an offer
    /// on a listing. Required in production (`NEXUS_URL`); `None` only in
    /// tests that do not exercise it, where no check is made.
    pub listing_moderation: Option<Arc<ListingModerationGate>>,
    /// Per-client limiter for the public listing availability read
    /// (`GET /v0/listings/{seller}/{listing_id}/availability`). Always
    /// installed; `new` uses the defaults and no trusted client header.
    pub listing_availability: Arc<listing_availability::AvailabilityLimiter>,
    /// Store connectors (Shopify, WooCommerce). `None` unless
    /// `CONNECTORS_ENABLED` is true: the `/v1/connectors` routes then answer
    /// `connectors_disabled` and the health body does not mention them.
    pub connectors: Option<Arc<connectors::ConnectorRuntime>>,
}

impl AppState {
    /// The public capability flag (§A7): pickup is available only when the
    /// sealing key is configured AND sandbox payments are disabled on this
    /// deployment.
    pub fn pickup_available(&self) -> bool {
        self.pickup.is_some() && !self.config.sandbox_payments_enabled
    }

    /// Digital delivery is available whenever its key is configured.
    /// Sandbox confirmations never release a deliverable (the pin records
    /// the confirming adapter and the buyer read refuses it), so the flag
    /// does not depend on the sandbox setting.
    pub fn digital_delivery_available(&self) -> bool {
        self.digital.is_some()
    }

    pub fn confirm_keys(&self) -> ConfirmKeys<'_> {
        ConfirmKeys {
            pickup: self.pickup.as_deref(),
            digital: self.digital.as_deref(),
            fence: self.config.region_policy().fence_modes(),
            digital_release: self.config.digital_release,
            clock: Some(self.clock.as_ref()),
        }
    }
}

impl AppState {
    pub fn new(pool: PgPool, clock: Arc<dyn Clock>, config: Config) -> Self {
        let store = Arc::new(store_seller::StoreBinding::from_mode(
            &config.store_mode,
            config.store_claim_code.clone(),
        ));
        Self {
            pool,
            clock,
            config: Arc::new(config),
            store,
            store_limiters: Arc::new(store_claim::StoreLimiters::default()),
            locks: None,
            attestor: None,
            attestor_publisher: None,
            refund_chain: None,
            homeserver: None,
            command_flights: command_flight::CommandFlights::default(),
            bind_flights: command_flight::CommandFlights::default(),
            payments: None,
            payment_availability: PaymentAvailabilityCache::default(),
            bitcoin_setup_ready: BitcoinSetupReadyCache::default(),
            pickup: None,
            digital: None,
            priv_keys: None,
            resolve_pin_cache: resolve_delivery::ResolvePinCache::default(),
            refusal_audit: None,
            refusal_audit_retention_pool: None,
            grant: None,
            grant_session: None,
            address_search: None,
            listing_moderation: None,
            listing_availability: Arc::new(listing_availability::AvailabilityLimiter::default()),
            connectors: None,
        }
    }

    pub fn with_store(mut self, store: Arc<store_seller::StoreBinding>) -> Self {
        self.store = store;
        self
    }

    pub fn with_store_limiters(mut self, limiters: Arc<store_claim::StoreLimiters>) -> Self {
        self.store_limiters = limiters;
        self
    }

    pub fn with_locks(mut self, locks: Option<Arc<LocksRuntime>>) -> Self {
        self.locks = locks;
        self
    }

    pub fn with_attestor(mut self, attestor: Option<Arc<Attestor>>) -> Self {
        self.attestor = attestor;
        self
    }

    pub fn with_attestor_publisher(
        mut self,
        publisher: Option<Arc<attestor_publish::AttestorPublisher>>,
    ) -> Self {
        self.attestor_publisher = publisher;
        self
    }

    pub fn with_refund_chain(
        mut self,
        refund_chain: Option<Arc<dyn refund_chain::RefundChain>>,
    ) -> Self {
        self.refund_chain = refund_chain;
        self
    }

    pub fn with_homeserver(mut self, homeserver: Option<Arc<dyn HomeserverListingClient>>) -> Self {
        self.homeserver = homeserver;
        self
    }

    pub fn with_payments(mut self, payments: Option<Arc<PaymentsRuntime>>) -> Self {
        self.payments = payments;
        self
    }

    pub fn with_pickup(mut self, pickup: Option<Arc<PickupKeys>>) -> Self {
        self.pickup = pickup;
        self
    }

    pub fn with_digital(mut self, digital: Option<Arc<DigitalKeys>>) -> Self {
        self.digital = digital;
        self
    }

    pub fn with_priv_keys(mut self, priv_keys: Option<Arc<PrivKeys>>) -> Self {
        self.priv_keys = priv_keys;
        self
    }

    pub fn with_refusal_audit(mut self, refusal_audit: Arc<RefusalAuditRuntime>) -> Self {
        self.refusal_audit = Some(refusal_audit);
        self
    }

    pub fn with_refusal_audit_retention_pool(mut self, pool: PgPool) -> Self {
        self.refusal_audit_retention_pool = Some(pool);
        self
    }

    pub fn with_address_search(
        mut self,
        address_search: Option<Arc<address_search::AddressSearchRuntime>>,
    ) -> Self {
        self.address_search = address_search;
        self
    }

    pub fn with_listing_moderation(
        mut self,
        listing_moderation: Option<Arc<ListingModerationGate>>,
    ) -> Self {
        self.listing_moderation = listing_moderation;
        self
    }

    pub fn with_listing_availability(
        mut self,
        listing_availability: Arc<listing_availability::AvailabilityLimiter>,
    ) -> Self {
        self.listing_availability = listing_availability;
        self
    }

    pub fn with_connectors(
        mut self,
        connectors: Option<Arc<connectors::ConnectorRuntime>>,
    ) -> Self {
        self.connectors = connectors;
        self
    }

    pub fn with_grant(mut self, grant: Option<Arc<grant::GrantRuntime>>) -> Self {
        self.grant = grant;
        self
    }

    pub fn with_grant_session(
        mut self,
        grant_session: Option<Arc<grant_session::GrantSessionConfig>>,
    ) -> Self {
        self.grant_session = grant_session;
        self
    }
}

/// Drives up to `max_concurrency` futures simultaneously without requiring
/// `'static` lifetimes or external concurrency crates.
pub(crate) async fn run_bounded<I, Fut, T>(
    items: impl IntoIterator<Item = I>,
    max_concurrency: usize,
    mut make_future: impl FnMut(I) -> Fut,
) -> Vec<T>
where
    Fut: std::future::Future<Output = T>,
{
    let limit = max_concurrency.max(1);
    let mut pending = items.into_iter();
    let mut active: Vec<std::pin::Pin<Box<Fut>>> = Vec::with_capacity(limit);
    let mut results = Vec::new();
    for item in pending.by_ref().take(limit) {
        active.push(Box::pin(make_future(item)));
    }
    while !active.is_empty() {
        let (index, output) = std::future::poll_fn(|cx| {
            for (idx, fut) in active.iter_mut().enumerate() {
                if let std::task::Poll::Ready(out) = fut.as_mut().poll(cx) {
                    return std::task::Poll::Ready((idx, out));
                }
            }
            std::task::Poll::Pending
        })
        .await;
        active.swap_remove(index);
        results.push(output);
        if let Some(next) = pending.next() {
            active.push(Box::pin(make_future(next)));
        }
    }
    results
}

#[cfg(test)]
mod future_size_tests {
    use super::*;
    use std::future::Future;

    fn assert_future_bounded<F: Future>(
        name: &str,
        max_bytes: usize,
        _builder: impl FnOnce() -> F,
    ) {
        let size = std::mem::size_of::<F>();
        println!("{name:46} = {size:7} bytes (limit {max_bytes})");
        assert!(
            size <= max_bytes,
            "future {name} grew to {size} bytes (limit {max_bytes}); box inner awaits"
        );
    }

    #[test]
    #[allow(unreachable_code)]
    fn handler_and_worker_futures_stay_stack_bounded() {
        // Keep debug-mode Future state machines compact so Axum routes,
        // workers, and deep test drivers stay well inside the default 2 MiB
        // thread stack.
        assert_future_bounded("workers::verify_due_paykit_payments", 8_192, || {
            workers::verify_due_paykit_payments(unreachable!(), unreachable!(), unreachable!())
        });
        assert_future_bounded("workers::verify_due_locks_lifecycles", 4_096, || {
            workers::verify_due_locks_lifecycles(unreachable!(), unreachable!(), unreachable!())
        });
        assert_future_bounded("workers::run_once", 16_384, || {
            workers::run_once(unreachable!(), unreachable!(), unreachable!())
        });
        assert_future_bounded("payment_methods::paypal_ipn", 2_048, || {
            payment_methods::paypal_ipn(axum::extract::State(unreachable!()), String::new())
        });
        assert_future_bounded("payment_methods::confirm_fiat_received", 2_048, || {
            payment_methods::confirm_fiat_received(
                axum::extract::State(unreachable!()),
                axum::Extension(unreachable!()),
                axum::extract::Path(unreachable!()),
                axum::body::Bytes::new(),
            )
        });
        assert_future_bounded("payment_methods::bind_payment_method", 2_048, || {
            payment_methods::bind_payment_method(
                axum::extract::State(unreachable!()),
                axum::Extension(unreachable!()),
                axum::extract::Path(unreachable!()),
                axum::http::HeaderMap::new(),
                axum::Json(unreachable!()),
            )
        });
        assert_future_bounded("bitcoin_review::resolve_bitcoin_payment", 2_048, || {
            bitcoin_review::resolve_bitcoin_payment(
                axum::extract::State(unreachable!()),
                axum::Extension(unreachable!()),
                axum::extract::Path(unreachable!()),
                axum::http::HeaderMap::new(),
                axum::Json(unreachable!()),
            )
        });
        assert_future_bounded("bitcoin_review::confirm_bitcoin_payment", 2_048, || {
            bitcoin_review::confirm_bitcoin_payment(
                axum::extract::State(unreachable!()),
                axum::Extension(unreachable!()),
                axum::extract::Path(unreachable!()),
                None,
            )
        });
        assert_future_bounded("bitcoin_review::apply_late_money", 4_096, || {
            bitcoin_review::apply_late_money(
                unreachable!(),
                unreachable!(),
                unreachable!(),
                unreachable!(),
                false,
                false,
                unreachable!(),
                "a",
                unreachable!(),
            )
        });
        assert_future_bounded("executor::execute", 8_192, || {
            executor::execute(unreachable!(), "a", unreachable!())
        });
    }
}
