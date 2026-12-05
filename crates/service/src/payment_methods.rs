//! Seller payment-method configuration and per-order method binding
//! (`/v0/sellers/*/payment-config`, `/v0/orders/{id}/payment-method`,
//! `/v0/orders/{id}/fiat/*`).
//!
//! The one Paykit method is `paykit`: its request carries every asset the
//! seller accepts (Bitcoin and USDT) and the order settles on the rail the
//! buyer actually paid. `bitcoin` is the legacy Bitcoin-only Paykit bind and
//! `usdt` the legacy USDT bind, which stays refused.
//!
//! Money-state rules:
//! - Binding is one-shot per order: re-binding the SAME method is an
//!   idempotent no-op; a different method is refused once one is bound
//!   (switching rails after a payment request or checkout URL exists could
//!   double-collect).
//! - The PayPal leg is gateway-notified when it can be: PayPal's IPN
//!   callback (postback-verified, matched against the seller's configured
//!   email and the exact order total) pays the order automatically. The
//!   buyer-reports/seller-confirms pair remains as the fallback when no IPN
//!   arrives. The projection exposes the provenance as `fiat_verification:
//!   'gateway-notified' | 'seller-attested'` (historical Stripe-bound orders
//!   keep reading `'processor'`).
//! - PayPal `Refunded`/`Reversed`/`Canceled_Reversal` IPNs are recorded on
//!   the order whose gateway-verified payment id is their `parent_txn_id`,
//!   or held in `gateway_refund_inbox` (`paypal_refund`,
//!   docs/paypal-refund-ipn.md).
//! - Payment confirmation reuses the sandbox/Locks confirmation path
//!   (`confirm_order`): receipt exactly once, inventory reserved → sold,
//!   payment CAS `awaiting_entitlement → confirmed`. A confirmation the
//!   order can no longer accept routes the payment to `manual_review`,
//!   mirroring the Locks worker — real money is never silently dropped.

use axum::extract::{FromRequest, Path, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use chrono::{DateTime, Utc};
use marketplace_domain::commands::{DeliveryAddress, DeliveryEnvelope};
use marketplace_domain::{ids, Currency, ErrorCode};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::{Postgres, Transaction};
use std::str::FromStr;
use uuid::Uuid;

use crate::auth::Actor;
use crate::bitcoin_review::{apply_late_money, ResolutionFailure};
use crate::clock::format_timestamp;
use crate::executor::insert_event;
use crate::handlers::{
    fetch_order_for_update, fetch_order_reviews, insert_notification_intent,
    order_json_with_reviews,
};
use crate::model::{OrderRow, PaymentRow};
use crate::payment_attempt::{
    AcceptedAsset, MarketplaceAssets, OfferedAssets, PaymentAsset, PaymentOption,
};
use crate::payments::{
    attempt_reference, upstream_attempt_reference, upstream_operation_id, validate_paypal_email,
    MarketplaceRequestTerms, PaykitApi, PaykitAssetsPrepared, PaykitClient, PaykitLifecycleTarget,
    PaykitPrepared, PaykitRequestError, PaymentsRuntime, SetupAsset, SetupStatus,
};
use crate::queries::PAYMENT_COLUMNS;
use crate::AppState;

mod paypal_refund;

const CONFIG_COLUMNS: &str =
    "seller_pubky, bitcoin_enabled, paypal_merchant_email, created_at, updated_at";

/// Bounded Marketplace/Paykit clock and expiry-sweep margin used only for
/// upstream two-phase binds. See `docs/paykit-upstream-inventory-hold.md`.
pub const UPSTREAM_HOLD_CLOCK_SKEW_SECONDS: i64 = 60;

/// The shortest upstream payment window an auction winner is offered. A
/// winner whose reservation leaves less is refused the bitcoin bind.
pub const AUCTION_MIN_PAYMENT_WINDOW_SECONDS: i64 = 300;

/// Time an auction winner's upstream activation has to land after the bind,
/// taken off the capped payment window on top of the skew margins, so one
/// failed activate and its outbox lease retry still fit before the guard
/// refuses (`UPSTREAM_HOLD_CLOCK_SKEW_SECONDS` covers clocks, not retries).
pub const AUCTION_ACTIVATION_SLACK_SECONDS: i64 = 180;

/// Where an upstream auction bind may end inside the winner's reservation.
/// This is the one place the arithmetic lives: the bind caps the payment
/// window and the order's shown deadline with it, and the activation guard
/// in `workers` checks the persisted window against the same bound.
pub struct UpstreamAuctionWindow {
    /// The longest payment window the winner can be given.
    pub max_payment_window_seconds: i64,
    /// The latest the order's hold, and the "Pay by" time shown for it, may be.
    pub hold_deadline: DateTime<Utc>,
}

/// The window an upstream bitcoin bind may open at `now` for a winner whose
/// reservation ends at `reservation_expires_at`: the payment window ends one
/// skew margin before the shown hold (itself one margin before the
/// reservation), leaving [`AUCTION_ACTIVATION_SLACK_SECONDS`] for the
/// activation to land. `None` when less than
/// [`AUCTION_MIN_PAYMENT_WINDOW_SECONDS`] is left.
pub fn upstream_auction_window(
    reservation_expires_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Option<UpstreamAuctionWindow> {
    let remaining = (reservation_expires_at - now).num_seconds()
        - 2 * UPSTREAM_HOLD_CLOCK_SKEW_SECONDS
        - AUCTION_ACTIVATION_SLACK_SECONDS;
    (remaining >= AUCTION_MIN_PAYMENT_WINDOW_SECONDS).then(|| UpstreamAuctionWindow {
        max_payment_window_seconds: remaining,
        hold_deadline: reservation_expires_at
            - chrono::Duration::seconds(UPSTREAM_HOLD_CLOCK_SKEW_SECONDS),
    })
}

/// Whether an upstream payment window of `payment_window_seconds`, started at
/// `activation_at`, still ends inside the shown hold with Paykit's activation
/// clock allowed one skew margin ahead.
pub fn upstream_auction_window_fits(
    reservation_expires_at: DateTime<Utc>,
    activation_at: DateTime<Utc>,
    payment_window_seconds: i64,
) -> bool {
    activation_at
        + chrono::Duration::seconds(payment_window_seconds + 2 * UPSTREAM_HOLD_CLOCK_SKEW_SECONDS)
        <= reservation_expires_at
}

#[derive(Clone)]
struct PreparedBind {
    invoice_id: Uuid,
    target: PaykitLifecycleTarget,
}

#[derive(Debug, sqlx::FromRow)]
struct SellerPaymentConfigRow {
    #[allow(dead_code)]
    seller_pubky: String,
    bitcoin_enabled: bool,
    paypal_merchant_email: Option<String>,
    #[allow(dead_code)]
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

/// Machine-readable failure: the standard command error envelope plus a
/// `reason` sub-code the client can branch on (e.g. `invalid_paypal_email`).
fn method_error(code: ErrorCode, reason: &str, message: &str) -> Response {
    (
        StatusCode::from_u16(code.http_status()).expect("error codes map to valid statuses"),
        Json(json!({
            "ok": false,
            "error": { "code": code, "message": message, "reason": reason },
        })),
    )
        .into_response()
}

fn internal(context: &str, error: &dyn std::fmt::Display) -> Response {
    tracing::error!(error = %error, "{context} failed");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({
            "ok": false,
            "error": { "code": "INTERNAL", "message": "The request could not be processed." },
        })),
    )
        .into_response()
}

/// The payment-methods surface is enabled only when the deployment carries
/// the payments runtime (`STRIPE_KEY_ENCRYPTION_KEY`, the seller-secret key);
/// fail closed otherwise.
fn payments_runtime(state: &AppState) -> Result<std::sync::Arc<PaymentsRuntime>, Box<Response>> {
    state.payments.clone().ok_or_else(|| {
        Box::new(method_error(
            ErrorCode::UpstreamUnavailable,
            "payments_disabled",
            "Payment methods are not enabled on this deployment.",
        ))
    })
}

async fn load_config<'e, E>(
    executor: E,
    seller_pubky: &str,
) -> Result<Option<SellerPaymentConfigRow>, sqlx::Error>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    sqlx::query_as(&format!(
        "SELECT {CONFIG_COLUMNS} FROM seller_payment_configs WHERE seller_pubky = $1"
    ))
    .bind(seller_pubky)
    .fetch_optional(executor)
    .await
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutPaymentConfigBody {
    bitcoin_enabled: bool,
    /// Retired Stripe field, still parsed so a client that has not dropped it
    /// keeps saving: only absent or null is accepted.
    #[serde(default)]
    stripe_payment_link: Option<String>,
    /// Retired Stripe field: only absent, null or the empty string (the old
    /// "clear it" value) is accepted.
    #[serde(default)]
    stripe_restricted_key: Option<String>,
    /// Absent or null clears the stored email.
    #[serde(default)]
    paypal_merchant_email: Option<String>,
}

/// The body of a `PUT` while `USDT_PAYMENTS_ENABLED` is on: the rails of
/// [`PutPaymentConfigBody`] plus the seller's Shop-level USDT consent. With
/// the flag off the closed [`PutPaymentConfigBody`] applies, which refuses
/// `usdt_enabled` as the unknown field it is, byte for byte as before.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutPaymentConfigUsdtBody {
    bitcoin_enabled: bool,
    /// Retired Stripe field, parsed as in [`PutPaymentConfigBody`].
    #[serde(default)]
    stripe_payment_link: Option<String>,
    /// Retired Stripe field, parsed as in [`PutPaymentConfigBody`].
    #[serde(default)]
    stripe_restricted_key: Option<String>,
    #[serde(default)]
    paypal_merchant_email: Option<String>,
    /// Absent PRESERVES the stored consent, so a client that predates USDT
    /// can never switch it off by omission; present replaces it.
    #[serde(default)]
    usdt_enabled: Option<bool>,
}

/// The seller's own view.
fn config_view(
    bitcoin_enabled: bool,
    paypal_merchant_email: &Option<String>,
    updated_at: DateTime<Utc>,
    paykit: &OwnPaykitView,
) -> Value {
    let mut view = json!({
        "bitcoin_enabled": bitcoin_enabled,
        "bitcoin_setup": paykit.bitcoin_setup.as_str(),
        "paypal_merchant_email": paypal_merchant_email,
        "updated_at": format_timestamp(updated_at),
    });
    // Only on the upstream API, the one with a reconnect flow: the fork's
    // body is unchanged.
    if let Some(action) = paykit.bitcoin_action {
        view["bitcoin_setup_action"] = json!(action.map(SetupAction::as_str));
    }
    let usdt = paykit.usdt.as_ref();
    // Only while the USDT flag is on, so every other body is byte-identical
    // to a build without USDT.
    if let Some(usdt) = usdt {
        view["usdt_enabled"] = json!(usdt.enabled);
        view["usdt_setup"] = json!(usdt.setup.as_str());
        view["usdt_setup_action"] = json!(usdt.action.map(SetupAction::as_str));
    }
    view
}

/// `bitcoin_setup`: whether the seller's Paykit setup can receive Bitcoin,
/// whether or not the seller switched Bitcoin on, so the Shop can confirm a
/// Bitkit setup before the rail is enabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BitcoinSetup {
    Ready,
    SetupRequired,
    /// Paykit cannot say, or this deployment has no Paykit. Never a reason to
    /// start an authorization flow.
    Unavailable,
}

impl BitcoinSetup {
    fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::SetupRequired => "setup_required",
            Self::Unavailable => "unavailable",
        }
    }
}

/// How long a seller's last `ready` answer stands in for a failed ask.
const BITCOIN_SETUP_READY_GRACE_SECONDS: i64 = 60;

/// Asks paykit-server on every call whether the seller can receive Bitcoin:
/// the signed `POST /setup/status {asset: "BTC"}` upstream, the claimed
/// watch-only account on the fork (both through
/// [`PaykitClient::seller_ready`], the same question `bitcoin_available`
/// caches). A failed ask (each logged by the client with its reason) is
/// `ready` when paykit-server answered `ready` for this seller within
/// [`BITCOIN_SETUP_READY_GRACE_SECONDS`], and `unavailable` otherwise.
/// `setup_required` is always passed through and forgets the last `ready`;
/// `unavailable` is never remembered. A deployment without Paykit is
/// `unavailable`.
async fn lookup_bitcoin_setup(state: &AppState, seller_pubky: &str) -> BitcoinSetup {
    let Some(paykit) = own_paykit(state) else {
        return BitcoinSetup::Unavailable;
    };
    let ready = &state.bitcoin_setup_ready;
    match paykit.seller_ready(seller_pubky).await {
        Ok(true) => {
            ready.remember_ready(
                seller_pubky,
                state.clock.now(),
                BITCOIN_SETUP_READY_GRACE_SECONDS,
            );
            BitcoinSetup::Ready
        }
        Ok(false) => {
            ready.forget(seller_pubky);
            BitcoinSetup::SetupRequired
        }
        Err(_) => match ready.ready_age_seconds(
            seller_pubky,
            state.clock.now(),
            BITCOIN_SETUP_READY_GRACE_SECONDS,
        ) {
            Some(age_seconds) => {
                tracing::info!(
                    seller = %crate::logging::actor_prefix(seller_pubky),
                    age_seconds,
                    "bitcoin_setup answered from the last ready; paykit lookup failed"
                );
                BitcoinSetup::Ready
            }
            None => BitcoinSetup::Unavailable,
        },
    }
}

fn own_paykit(state: &AppState) -> Option<&PaykitClient> {
    state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
}

/// What the seller's own config says about USDT while the flag is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UsdtOwnView {
    /// The seller's Shop-level consent, as stored.
    enabled: bool,
    setup: UsdtSetup,
    action: Option<SetupAction>,
}

/// `usdt_setup`: whether the seller's Paykit setup can receive USDT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UsdtSetup {
    Ready,
    SetupRequired,
    /// Paykit cannot say, or this deployment cannot ask (fork Paykit, no
    /// Paykit). Never a reason to start an authorization flow.
    Unavailable,
}

impl UsdtSetup {
    fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::SetupRequired => "setup_required",
            Self::Unavailable => "unavailable",
        }
    }
}

/// `bitcoin_setup_action` and `usdt_setup_action`: which Paykit flow gets the
/// seller set up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SetupAction {
    /// paykit-server does not hold the seller: `/setup` asks for the Bitcoin
    /// account and the optional USDT address together.
    Setup,
    /// paykit-server holds the seller: `/setup/reconnect` re-approves them,
    /// adds a USDT address, or finishes a reconnect that stopped after the
    /// credentials were stored. `/setup` refuses a held seller.
    Reconnect,
}

impl SetupAction {
    fn as_str(self) -> &'static str {
        match self {
            Self::Setup => "setup",
            Self::Reconnect => "reconnect",
        }
    }
}

/// What paykit-server answered for the seller's USDT readiness: `usdt` is the
/// status for `accepted_asset: "USDT"`; `authority` is the status without an
/// asset, asked only when USDT is not ready.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UsdtStatuses {
    usdt: Option<SetupStatus>,
    authority: Option<SetupStatus>,
}

/// Maps the two signed `/setup/status` answers to what the seller must do.
/// `holds` is whether paykit-server holds the seller (see
/// [`paykit_holds_seller`]).
///
/// - USDT `ready`: ready, no action.
/// - USDT `setup_required` and authority `ready`: the account exists and
///   only lacks the USDT address, so `reconnect`.
/// - USDT `setup_required` and authority `setup_required`: paykit-server
///   holds no usable authority. `setup_required` is also what it says for a
///   held seller whose reconnect stopped after the credentials were stored,
///   and `/setup` refuses that seller, so `reconnect` when it holds the
///   seller and `setup` when it does not.
/// - Anything `unavailable` (or unanswered): `unavailable` with no action.
///   rc10 says callers "must not convert `unavailable` into a new
///   authorization flow".
fn usdt_setup_from_statuses(
    statuses: UsdtStatuses,
    holds: bool,
) -> (UsdtSetup, Option<SetupAction>) {
    match (statuses.usdt, statuses.authority) {
        (Some(SetupStatus::Ready), _) => (UsdtSetup::Ready, None),
        (Some(SetupStatus::SetupRequired), Some(SetupStatus::SetupRequired)) => {
            (UsdtSetup::SetupRequired, Some(setup_action_for(holds)))
        }
        (Some(SetupStatus::SetupRequired), Some(SetupStatus::Ready)) => {
            (UsdtSetup::SetupRequired, Some(SetupAction::Reconnect))
        }
        _ => (UsdtSetup::Unavailable, None),
    }
}

fn setup_action_for(holds: bool) -> SetupAction {
    if holds {
        SetupAction::Reconnect
    } else {
        SetupAction::Setup
    }
}

/// Asks paykit-server, uncached, what USDT setup the seller needs. Only the
/// upstream API answers per asset; the fork, or no Paykit at all, is
/// unanswered. The authority lookup runs only when USDT is not ready.
async fn lookup_usdt_statuses(paykit: Option<&PaykitClient>, seller_pubky: &str) -> UsdtStatuses {
    let Some(paykit) = paykit.filter(|paykit| paykit.api() == PaykitApi::Upstream) else {
        return UsdtStatuses {
            usdt: None,
            authority: None,
        };
    };
    let usdt = paykit
        .upstream_setup_status(seller_pubky, Some(SetupAsset::Usdt))
        .await
        .ok();
    let authority = if usdt == Some(SetupStatus::SetupRequired) {
        paykit.upstream_setup_status(seller_pubky, None).await.ok()
    } else {
        None
    };
    UsdtStatuses { usdt, authority }
}

async fn usdt_option_enabled<'e, E>(executor: E, seller_pubky: &str) -> Result<bool, sqlx::Error>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let enabled: Option<bool> = sqlx::query_scalar(
        "SELECT enabled FROM seller_accepted_payment_options \
         WHERE seller_pubky = $1 AND option_id = $2",
    )
    .bind(seller_pubky)
    .bind(PaymentOption::PaykitUsdtArbitrumOne.id())
    .fetch_optional(executor)
    .await?;
    Ok(enabled.unwrap_or(false))
}

/// The seller's Paykit-derived own view: what both setup cards render.
struct OwnPaykitView {
    bitcoin_setup: BitcoinSetup,
    /// `bitcoin_setup_action`: `None` leaves the key out (no upstream
    /// Paykit, so no reconnect flow), `Some(None)` is a `null` (nothing to
    /// do), `Some(Some(_))` names the flow for a `setup_required` seller.
    bitcoin_action: Option<Option<SetupAction>>,
    usdt: Option<UsdtOwnView>,
}

/// Reads both Paykit questions for the seller's own config and resolves the
/// flow each card offers. `holds` is read only when a card needs it.
async fn own_paykit_view(
    state: &AppState,
    seller_pubky: &str,
) -> Result<OwnPaykitView, sqlx::Error> {
    let usdt_flag = state.config.usdt_payments_enabled;
    let (bitcoin_setup, usdt) = tokio::join!(lookup_bitcoin_setup(state, seller_pubky), async {
        if usdt_flag {
            let enabled = usdt_option_enabled(&state.pool, seller_pubky).await?;
            let statuses = lookup_usdt_statuses(own_paykit(state), seller_pubky).await;
            Ok::<_, sqlx::Error>(Some((enabled, statuses)))
        } else {
            Ok(None)
        }
    });
    let usdt = usdt?;
    let upstream = own_paykit(state).is_some_and(|paykit| paykit.api() == PaykitApi::Upstream);
    let ready_seen = upstream
        && (bitcoin_setup == BitcoinSetup::Ready
            || usdt.is_some_and(|(_, statuses)| {
                statuses.usdt == Some(SetupStatus::Ready)
                    || statuses.authority == Some(SetupStatus::Ready)
            }));
    let needs_flow = upstream
        && (bitcoin_setup == BitcoinSetup::SetupRequired
            || usdt.is_some_and(|(_, statuses)| {
                statuses.usdt == Some(SetupStatus::SetupRequired)
                    && statuses.authority == Some(SetupStatus::SetupRequired)
            }));
    let holds = if ready_seen {
        record_paykit_known_seller(&state.pool, seller_pubky, state.clock.now()).await?;
        true
    } else if needs_flow {
        paykit_holds_seller(&state.pool, seller_pubky).await?
    } else {
        false
    };
    let bitcoin_action = upstream
        .then(|| (bitcoin_setup == BitcoinSetup::SetupRequired).then(|| setup_action_for(holds)));
    let usdt = usdt.map(|(enabled, statuses)| {
        let (setup, action) = usdt_setup_from_statuses(statuses, holds);
        UsdtOwnView {
            enabled,
            setup,
            action,
        }
    });
    Ok(OwnPaykitView {
        bitcoin_setup,
        bitcoin_action,
        usdt,
    })
}

/// Remembers that paykit-server answered `ready` for the seller. Only the
/// first answer is stored: the table says "paykit-server holds this seller",
/// which stays true because paykit-server never deletes a Creator.
async fn record_paykit_known_seller(
    pool: &sqlx::PgPool,
    seller_pubky: &str,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO paykit_known_sellers (seller_pubky, first_ready_at) VALUES ($1, $2) \
         ON CONFLICT (seller_pubky) DO NOTHING",
    )
    .bind(seller_pubky)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

/// Whether the service has ever read the seller as `ready`, so paykit-server
/// holds them. A held seller can only be reconnected: paykit-server refuses
/// its initial `/setup` for a Creator it holds, including one whose reconnect
/// stopped after the credentials were stored, and `setup_required` does not
/// tell that Creator from one it has never seen.
async fn paykit_holds_seller(pool: &sqlx::PgPool, seller_pubky: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM paykit_known_sellers WHERE seller_pubky = $1)")
        .bind(seller_pubky)
        .fetch_one(pool)
        .await
}

async fn upsert_config<'e, E>(
    executor: E,
    seller_pubky: &str,
    body: &PutPaymentConfigBody,
    now: DateTime<Utc>,
) -> Result<SellerPaymentConfigRow, sqlx::Error>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    sqlx::query_as(&format!(
        "INSERT INTO seller_payment_configs \
         (seller_pubky, bitcoin_enabled, paypal_merchant_email, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $4) \
         ON CONFLICT (seller_pubky) DO UPDATE SET \
         bitcoin_enabled = EXCLUDED.bitcoin_enabled, \
         stripe_payment_link = NULL, \
         stripe_restricted_key_ciphertext = NULL, \
         paypal_merchant_email = EXCLUDED.paypal_merchant_email, \
         updated_at = EXCLUDED.updated_at \
         RETURNING {CONFIG_COLUMNS}"
    ))
    .bind(seller_pubky)
    .bind(body.bitcoin_enabled)
    .bind(&body.paypal_merchant_email)
    .bind(now)
    .fetch_one(executor)
    .await
}

async fn upsert_usdt_option<'e, E>(
    executor: E,
    seller_pubky: &str,
    enabled: bool,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    sqlx::query(
        "INSERT INTO seller_accepted_payment_options \
         (seller_pubky, option_id, enabled, updated_at) VALUES ($1, $2, $3, $4) \
         ON CONFLICT (seller_pubky, option_id) DO UPDATE SET \
         enabled = EXCLUDED.enabled, updated_at = EXCLUDED.updated_at",
    )
    .bind(seller_pubky)
    .bind(PaymentOption::PaykitUsdtArbitrumOne.id())
    .bind(enabled)
    .bind(now)
    .execute(executor)
    .await?;
    Ok(())
}

/// `PUT /v0/sellers/me/payment-config` (seller session): full replace of the
/// seller's rail configuration. Any Stripe values stored before the rail was
/// removed are cleared by the save.
///
/// While `USDT_PAYMENTS_ENABLED` is on the body may also carry
/// `usdt_enabled`, the seller's Shop-level consent to accept USDT. It is
/// stored in `seller_accepted_payment_options` in the same transaction as the
/// rails; absent, the stored consent is kept. The answer then carries the
/// same `usdt_*` fields as the `GET`. Consent is not gated on readiness: a
/// seller who is not ready is simply never offered USDT
/// (`usdt_available` needs both).
pub async fn put_payment_config(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    request: Request,
) -> Response {
    let edge = crate::digital_region::EdgeContext::from_headers(
        request.headers(),
        &state.config.client_country_header,
    );
    let usdt_flag = state.config.usdt_payments_enabled;
    let (body, usdt_consent) = if usdt_flag {
        match Json::<PutPaymentConfigUsdtBody>::from_request(request, &state).await {
            Ok(Json(body)) => (
                PutPaymentConfigBody {
                    bitcoin_enabled: body.bitcoin_enabled,
                    stripe_payment_link: body.stripe_payment_link,
                    stripe_restricted_key: body.stripe_restricted_key,
                    paypal_merchant_email: body.paypal_merchant_email,
                },
                body.usdt_enabled,
            ),
            Err(rejection) => return rejection.into_response(),
        }
    } else {
        match Json::<PutPaymentConfigBody>::from_request(request, &state).await {
            Ok(Json(body)) => (body, None),
            Err(rejection) => return rejection.into_response(),
        }
    };
    if let Err(response) = payments_runtime(&state) {
        return *response;
    }
    if let Err(failure) = crate::commerce_region::gate_payment_setup(&state, &actor.0, &edge).await
    {
        return method_error(
            failure.code(),
            failure.reason().unwrap_or("region_blocked"),
            failure.message(),
        );
    }
    if body.stripe_payment_link.is_some()
        || body
            .stripe_restricted_key
            .as_deref()
            .is_some_and(|key| !key.is_empty())
    {
        return method_error(
            ErrorCode::InvalidCommand,
            "stripe_removed",
            "Stripe payments are no longer supported.",
        );
    }
    if let Some(email) = &body.paypal_merchant_email {
        if let Err(message) = validate_paypal_email(email) {
            return method_error(ErrorCode::InvalidCommand, "invalid_paypal_email", message);
        }
    }
    let now = state.clock.now();
    let stored = match usdt_consent {
        None => upsert_config(&state.pool, &actor.0, &body, now).await,
        Some(enabled) => store_config_with_usdt(&state, &actor.0, &body, enabled, now).await,
    };
    let row = match stored {
        Ok(row) => row,
        Err(error) => return internal("payment config upsert", &error),
    };
    let paykit = match own_paykit_view(&state, &actor.0).await {
        Ok(view) => view,
        Err(error) => return internal("payment config upsert", &error),
    };
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "payment_config": config_view(
                row.bitcoin_enabled,
                &row.paypal_merchant_email,
                row.updated_at,
                &paykit,
            ),
        })),
    )
        .into_response()
}

async fn store_config_with_usdt(
    state: &AppState,
    seller_pubky: &str,
    body: &PutPaymentConfigBody,
    usdt_enabled: bool,
    now: DateTime<Utc>,
) -> Result<SellerPaymentConfigRow, sqlx::Error> {
    let mut tx = state.pool.begin().await?;
    let row = upsert_config(&mut *tx, seller_pubky, body, now).await?;
    upsert_usdt_option(&mut *tx, seller_pubky, usdt_enabled, now).await?;
    tx.commit().await?;
    Ok(row)
}

/// `GET /v0/sellers/me/payment-config` (seller session): the seller's own
/// stored configuration, exactly as the PUT returns it, so the settings page
/// can load state on mount. `bitcoin_enabled` is the stored row, not
/// availability.
///
/// The body also carries `bitcoin_setup` (see [`lookup_bitcoin_setup`]) and,
/// on the upstream Paykit API, `bitcoin_setup_action`; while
/// `USDT_PAYMENTS_ENABLED` is on it carries `usdt_enabled`, `usdt_setup` and
/// `usdt_setup_action` (see [`own_paykit_view`]). Both are read from
/// paykit-server on every call, never from the availability cache, so the
/// Shop sees a Bitkit setup or reconnect the moment it completes; only a
/// failed Bitcoin ask falls back to the seller's last `ready` within a
/// minute (see [`lookup_bitcoin_setup`]). A seller
/// who never saved anything has no row; that read is the empty configuration
/// (epoch `updated_at`) instead of `null`, because that seller is exactly
/// who needs to see `bitcoin_setup: "setup_required"`.
pub async fn get_own_payment_config(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
) -> Response {
    let row = match load_config(&state.pool, &actor.0).await {
        Ok(row) => row,
        Err(error) => return internal("payment config read", &error),
    };
    let paykit = match own_paykit_view(&state, &actor.0).await {
        Ok(view) => view,
        Err(error) => return internal("payment config read", &error),
    };
    let view = match row {
        Some(row) => config_view(
            row.bitcoin_enabled,
            &row.paypal_merchant_email,
            row.updated_at,
            &paykit,
        ),
        None => config_view(false, &None, DateTime::<Utc>::UNIX_EPOCH, &paykit),
    };
    (StatusCode::OK, Json(json!({ "payment_config": view }))).into_response()
}

/// The unauthenticated rail projection. Booleans only: a seller's PayPal
/// email and any other payout or contact identifier never leave the service here. The PayPal email reaches a buyer only inside
/// the `fiat_checkout_url` of an order they bound to PayPal, which only the
/// order's participants can read.
fn public_config_view(
    bitcoin_available: bool,
    bitcoin_offer_available: bool,
    paypal_available: bool,
    usdt_available: Option<bool>,
) -> Response {
    let mut view = json!({
        "bitcoin_available": bitcoin_available,
        "bitcoin_offer_available": bitcoin_offer_available,
        "paypal_available": paypal_available,
    });
    // Only while the USDT flag is on: the keys are absent otherwise, so the
    // body is byte-identical to a build without USDT. `paykit_available` is
    // the one Paykit method the buyer is offered: the seller can receive
    // Bitcoin or USDT through it. `accepted_assets` names which, so checkout
    // can say "Bitcoin or USDT in Bitkit"; the order names what its request
    // offered. A seller who takes only USDT is offered `["USDT"]`.
    if let Some(usdt_available) = usdt_available {
        view["usdt_available"] = json!(usdt_available);
        let assets: Vec<&str> = [
            (bitcoin_available, AcceptedAsset::Btc),
            (usdt_available, AcceptedAsset::Usdt),
        ]
        .into_iter()
        .filter(|(available, _)| *available)
        .map(|(_, asset)| asset.as_str())
        .collect();
        view["paykit_available"] = json!(!assets.is_empty());
        view["accepted_assets"] = json!(assets);
    }
    (StatusCode::OK, Json(view)).into_response()
}

/// `GET /v0/sellers/{pubky}/payment-config` (public): the buyer-facing rail
/// availability. `bitcoin_available` is true only when the seller enabled it
/// AND paykit-server reports them ready to receive (a claimed watch-only
/// account on the fork; `ready` from the signed `POST /setup/status`
/// upstream). A seller who must set up Paykit again, or whose status cannot
/// be read, is not offered Bitcoin.
/// `bitcoin_offer_available` is the cached rail-wide Paykit gate. Older
/// paykit-server responses without that field derive it from `status`.
/// `paypal_available` is a stored merchant email.
/// While the flag is on the body also carries `paykit_available` and
/// `accepted_assets`: the one Paykit method the buyer is offered and the
/// assets it can pay in (see [`public_config_view`]).
/// `usdt_available` exists only while `USDT_PAYMENTS_ENABLED` is on and is
/// true only when every one of these holds: the deployment speaks to upstream
/// paykit-server, `PAYKIT_MARKETPLACE_ASSETS` lists USDT (the bind's own
/// precondition, so a buyer is never offered an option every bind refuses),
/// the seller switched USDT on in the Shop, and the signed
/// `POST /setup/status` with `asset: "USDT"` says `ready` (cached per
/// seller and asset, like Bitcoin). A seller whose USDT setup is missing,
/// whether new, Bitcoin-only or Ring-only, or whose status cannot be read,
/// is not offered USDT.
pub async fn get_payment_config(
    State(state): State<AppState>,
    Path(seller_pubky): Path<String>,
) -> Response {
    if !marketplace_domain::pubky::is_valid_pubky(&seller_pubky) {
        return method_error(
            ErrorCode::InvalidCommand,
            "invalid_pubky",
            "The seller pubky is invalid.",
        );
    }
    let config = match load_config(&state.pool, &seller_pubky).await {
        Ok(config) => config,
        Err(error) => return internal("payment config read", &error),
    };
    let rail_health = match state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
    {
        Some(paykit) => {
            state
                .payment_availability
                .rail_health(
                    state.clock.as_ref(),
                    state.config.paykit_poll_seconds,
                    state.config.paykit_rail_stale_seconds,
                    || async { paykit.rail_health().await },
                )
                .await
        }
        None => false,
    };
    let usdt_flag = state.config.usdt_payments_enabled;
    let usdt_available = if usdt_flag {
        match seller_usdt_available(&state, &seller_pubky).await {
            Ok(available) => Some(available),
            Err(error) => return internal("payment config read", &error),
        }
    } else {
        None
    };
    let Some(config) = config else {
        return public_config_view(false, rail_health, false, usdt_available);
    };
    let bitcoin_available = if config.bitcoin_enabled {
        let paykit = state
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref());
        match paykit {
            Some(paykit) => {
                state
                    .payment_availability
                    .seller_claimed(
                        &seller_pubky,
                        state.clock.as_ref(),
                        state.config.paykit_poll_seconds,
                        state.config.paykit_rail_stale_seconds,
                        || async { paykit.seller_ready(&seller_pubky).await },
                    )
                    .await
            }
            None => false,
        }
    } else {
        false
    };
    public_config_view(
        bitcoin_available,
        rail_health,
        config.paypal_merchant_email.is_some(),
        usdt_available,
    )
}

/// Most sellers one page of [`get_payment_method_sellers`] returns.
pub const PAYMENT_METHOD_SELLERS_MAX_PAGE: i64 = 500;

#[derive(Debug, Deserialize)]
pub struct PaymentMethodSellersQuery {
    after: Option<String>,
    limit: Option<i64>,
}

/// A rail a buyer can filter the marketplace by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FilterMethod {
    Bitcoin,
    Usdt,
    Paypal,
}

impl FilterMethod {
    fn parse(value: &str, usdt_flag: bool) -> Option<Self> {
        match value {
            "bitcoin" => Some(Self::Bitcoin),
            "usdt" if usdt_flag => Some(Self::Usdt),
            "paypal" => Some(Self::Paypal),
            _ => None,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Bitcoin => "bitcoin",
            Self::Usdt => "usdt",
            Self::Paypal => "paypal",
        }
    }
}

/// `GET /v0/payment-methods/{method}/sellers` (public): the sellers who have
/// `method` configured and enabled, for the marketplace's payment-method
/// filter. `method` is `bitcoin`, `paypal` or, only while
/// `USDT_PAYMENTS_ENABLED` is on, `usdt`; anything else is
/// `invalid_payment_method`, so with the flag off the surface is identical
/// to a build without USDT.
///
/// The answer is the stored configuration, never Paykit readiness or rail
/// health: a degraded Paykit must not drop sellers from search, and checkout
/// still verifies the rail live. Bitcoin is `bitcoin_enabled` on a deployment
/// with a Paykit client; PayPal is a stored merchant email; USDT is the
/// seller's opt-in on a deployment whose prepare can offer USDT (the same
/// deployment gates as `usdt_available`, minus the readiness lookup).
///
/// Only sellers with a live registered listing (not deleted, not sold; drop
/// editions are registered listings too) are listed: the answer names nobody
/// without a public storefront. The body
/// is seller keys only, ordered by key and paged with `after` (the last key
/// of the previous page) and `limit` (1 to 500, default 500); `next_after`
/// is the cursor for the next page, or null on the last one.
pub async fn get_payment_method_sellers(
    State(state): State<AppState>,
    Path(method): Path<String>,
    axum::extract::Query(query): axum::extract::Query<PaymentMethodSellersQuery>,
) -> Response {
    let Some(method) = FilterMethod::parse(&method, state.config.usdt_payments_enabled) else {
        return method_error(
            ErrorCode::InvalidCommand,
            "invalid_payment_method",
            "The payment method is not one buyers can filter by.",
        );
    };
    if let Some(after) = &query.after {
        if !marketplace_domain::pubky::is_valid_pubky(after) {
            return method_error(
                ErrorCode::InvalidCommand,
                "invalid_cursor",
                "The page cursor is not a seller pubky.",
            );
        }
    }
    let limit = query.limit.unwrap_or(PAYMENT_METHOD_SELLERS_MAX_PAGE);
    if !(1..=PAYMENT_METHOD_SELLERS_MAX_PAGE).contains(&limit) {
        return method_error(
            ErrorCode::InvalidCommand,
            "invalid_limit",
            "The page limit must be between 1 and 500.",
        );
    }
    let paykit = state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    let deployment_offers = match method {
        FilterMethod::Bitcoin => paykit.is_some(),
        FilterMethod::Usdt => {
            state.config.paykit_marketplace_assets.includes_usdt()
                && state.config.paykit_marketplace_contract.is_multi_asset()
                && paykit.is_some_and(|paykit| paykit.api() == PaykitApi::Upstream)
        }
        FilterMethod::Paypal => true,
    };
    let sellers = if deployment_offers {
        match load_payment_method_sellers(&state.pool, method, query.after.as_deref(), limit + 1)
            .await
        {
            Ok(sellers) => sellers,
            Err(error) => return internal("payment method sellers read", &error),
        }
    } else {
        Vec::new()
    };
    let has_more = sellers.len() as i64 > limit;
    let page: Vec<String> = sellers.into_iter().take(limit as usize).collect();
    let next_after = if has_more { page.last().cloned() } else { None };
    (
        StatusCode::OK,
        Json(json!({
            "method": method.as_str(),
            "sellers": page,
            "next_after": next_after,
        })),
    )
        .into_response()
}

async fn load_payment_method_sellers(
    pool: &sqlx::PgPool,
    method: FilterMethod,
    after: Option<&str>,
    fetch: i64,
) -> Result<Vec<String>, sqlx::Error> {
    let configured = match method {
        FilterMethod::Bitcoin => {
            "SELECT seller_pubky FROM seller_payment_configs WHERE bitcoin_enabled"
        }
        FilterMethod::Paypal => {
            "SELECT seller_pubky FROM seller_payment_configs \
             WHERE paypal_merchant_email IS NOT NULL"
        }
        FilterMethod::Usdt => {
            "SELECT seller_pubky FROM seller_accepted_payment_options \
             WHERE option_id = $3 AND enabled"
        }
    };
    let sql = format!(
        "SELECT configured.seller_pubky FROM ({configured}) AS configured \
         WHERE ($1::text IS NULL OR configured.seller_pubky > $1) \
           AND EXISTS (SELECT 1 FROM listings l \
                       WHERE l.seller_pubky = configured.seller_pubky \
                         AND l.deleted_at IS NULL AND l.state <> 'sold') \
         ORDER BY configured.seller_pubky \
         LIMIT $2"
    );
    let query = sqlx::query_scalar::<_, String>(&sql)
        .bind(after)
        .bind(fetch);
    let query = if method == FilterMethod::Usdt {
        query.bind(PaymentOption::PaykitUsdtArbitrumOne.id())
    } else {
        query
    };
    query.fetch_all(pool).await
}

/// Whether a seller is offered USDT right now (see [`get_payment_config`]).
/// The deployment's asset list is read first, then the seller's consent, so
/// neither a deployment that cannot prepare USDT nor a seller who never opted
/// in costs a Paykit lookup.
async fn seller_usdt_available(state: &AppState, seller_pubky: &str) -> Result<bool, sqlx::Error> {
    if !state.config.paykit_marketplace_assets.includes_usdt()
        || !state.config.paykit_marketplace_contract.is_multi_asset()
    {
        return Ok(false);
    }
    if !usdt_option_enabled(&state.pool, seller_pubky).await? {
        return Ok(false);
    }
    let Some(paykit) = state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
        .filter(|paykit| paykit.api() == PaykitApi::Upstream)
    else {
        return Ok(false);
    };
    Ok(state
        .payment_availability
        .seller_ready(
            seller_pubky,
            SetupAsset::Usdt,
            state.clock.as_ref(),
            state.config.paykit_poll_seconds,
            state.config.paykit_rail_stale_seconds,
            || async {
                paykit
                    .seller_ready_for(seller_pubky, SetupAsset::Usdt)
                    .await
            },
        )
        .await)
}

/// Whether a bind passes the order and payment checks its transaction makes
/// before the payment starts.
async fn bind_starts_payment(
    pool: &sqlx::PgPool,
    order_id: Uuid,
    buyer_pubky: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM orders o JOIN payments p ON p.order_id = o.id \
         WHERE o.id = $1 AND o.buyer_pubky = $2 AND o.payment_method IS NULL \
         AND o.state = 'pending_payment' AND p.state = 'awaiting_entitlement' \
         AND p.adapter <> 'locks' \
         AND NOT EXISTS ( \
             SELECT 1 FROM payment_locks_checkout_snapshots s \
             WHERE s.payment_id = p.id OR s.order_id = o.id \
         ) \
         AND NOT ( \
             o.fulfillment = 'digital' AND EXISTS ( \
                 SELECT 1 FROM jsonb_array_elements(o.lines) AS elem \
                 JOIN listings l ON l.aggregate_id = elem->>'listing_aggregate_id' \
                 WHERE l.digital_lock_policy_uri IS NOT NULL \
             ) \
         ))",
    )
    .bind(order_id)
    .bind(buyer_pubky)
    .fetch_one(pool)
    .await
}

async fn fetch_payment_for_order_update(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
) -> Result<Option<PaymentRow>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE order_id = $1 FOR UPDATE"
    ))
    .bind(order_id)
    .fetch_optional(&mut **tx)
    .await
}

async fn order_response(
    tx: &mut Transaction<'_, Postgres>,
    order: &OrderRow,
    viewer: &str,
    extra: Value,
) -> Result<Response, sqlx::Error> {
    let reviews = fetch_order_reviews(tx, order.id).await?;
    let mut body = json!({ "ok": true, "order": order_json_with_reviews(order, &reviews, viewer) });
    if let Value::Object(extra) = extra {
        for (key, value) in extra {
            body[key] = value;
        }
    }
    Ok((StatusCode::OK, Json(body)).into_response())
}

/// `delivery_address` or `delivery_address_envelope` is sent only by an
/// auction winner, whose order is created at close without one; every other
/// order took its address at checkout.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindPaymentMethodBody {
    method: String,
    #[serde(default)]
    delivery_address: Option<DeliveryAddress>,
    #[serde(default)]
    delivery_address_envelope: Option<DeliveryEnvelope>,
}

impl std::fmt::Debug for BindPaymentMethodBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BindPaymentMethodBody")
            .field("method", &self.method)
            .field("delivery_address", &self.delivery_address.is_some())
            .field(
                "delivery_address_envelope",
                &self.delivery_address_envelope.is_some(),
            )
            .finish()
    }
}

/// Where PayPal sends the buyer after commit or cancel: the order list of the
/// web app at `app_base` (an origin, plus the mount path when the Shop is
/// served under one, as at `https://pubky.app/shop`).
fn paypal_return_url(app_base: &str) -> String {
    format!("{}/marketplace/orders", app_base.trim_end_matches('/'))
}

/// Builds the PayPal "Buy Now" (`_xclick`) checkout URL: seller-direct,
/// no platform credentials, with the order id in `custom` for the buyer's
/// later report.
///
/// `return_origin` (the deployment's public app URL, when configured)
/// gives PayPal somewhere to send the buyer after commit. Without a
/// `return` URL PayPal's legacy WPS flow has no receipt destination and its
/// post-payment page can dead-end ("Things don't appear to be working") —
/// the payment itself completes, but the buyer is stranded on paypal.com
/// instead of back on their order. `no_shipping`/`no_note` are set because
/// the marketplace collects its own delivery address and messages.
/// The decimal amount PayPal's `_xclick` form expects, in the order's own
/// currency: exactly `exponent` fraction digits, and no decimal point at
/// all for a zero-exponent currency such as JPY (PayPal does not accept
/// fractional yen).
fn paypal_amount(total_minor: i64, exponent: i32) -> String {
    let exponent = u32::try_from(exponent).unwrap_or_default();
    if exponent == 0 {
        return total_minor.to_string();
    }
    let scale = 10_i64.pow(exponent);
    format!(
        "{}.{:0width$}",
        total_minor / scale,
        total_minor % scale,
        width = exponent as usize
    )
}

fn paypal_checkout_url(
    checkout_base: &str,
    merchant_email: &str,
    order: &OrderRow,
    return_origin: Option<&str>,
    notify_origin: Option<&str>,
) -> Result<String, &'static str> {
    if order.exponent < 0 || order.exponent > 4 {
        return Err("the order currency exponent is outside PayPal's supported range");
    }
    let amount = paypal_amount(order.total_minor, order.exponent);
    let mut url =
        url::Url::parse(checkout_base).map_err(|_| "the PayPal checkout URL is invalid")?;
    url.query_pairs_mut()
        .append_pair("cmd", "_xclick")
        .append_pair("business", merchant_email)
        .append_pair("item_name", &format!("Order {}", order.id))
        .append_pair("amount", &amount)
        .append_pair("currency_code", &order.currency)
        .append_pair("custom", &order.id.to_string())
        .append_pair("no_shipping", "1")
        .append_pair("no_note", "1");
    if let Some(app_base) = return_origin {
        let orders_url = paypal_return_url(app_base);
        url.query_pairs_mut()
            .append_pair("return", &orders_url)
            .append_pair("cancel_return", &orders_url);
    }
    // The IPN callback: PayPal's servers notify this service directly when
    // the payment completes, so the order advances without either
    // participant clicking anything (authenticity established by postback).
    if let Some(origin) = notify_origin {
        let ipn_url = format!("{}/v0/paypal/ipn", origin.trim_end_matches('/'));
        url.query_pairs_mut().append_pair("notify_url", &ipn_url);
    }
    Ok(url.to_string())
}

fn is_fiat_currency(order: &OrderRow) -> bool {
    order.currency.len() == 3
        && order.currency.chars().all(|c| c.is_ascii_uppercase())
        && !matches!(order.currency.as_str(), "SAT" | "BTC" | "XBT")
}

/// The satoshi amount of a bitcoin-denominated order: `SAT` (exponent 0)
/// and `BTC` (exponent 8) totals are both already in satoshi minor units.
/// Any positive total binds.
fn bitcoin_amount_sats(order: &OrderRow) -> Option<u64> {
    let supported = matches!(
        (order.currency.as_str(), order.exponent),
        ("SAT", 0) | ("BTC", 8)
    );
    if !supported {
        return None;
    }
    u64::try_from(order.total_minor)
        .ok()
        .filter(|sats| *sats > 0)
}

/// Why a USDT bind cannot proceed on this deployment, for the operator's
/// log; the buyer always sees the same `usdt_unavailable` refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UsdtUnavailableCause {
    /// Paykit is unset or the fork, which has no USDT.
    PaykitNotUpstream,
    /// `PAYKIT_MARKETPLACE_ASSETS` does not list USDT.
    AssetNotAdvertised,
    /// The deployment can carry USDT, but not through this method: USDT is
    /// paid through the one `paykit` method, so a separate `usdt` bind has
    /// nothing to bind and stays refused.
    BindThroughPaykit,
}

fn usdt_unavailable_cause(
    paykit_api: Option<PaykitApi>,
    assets: MarketplaceAssets,
) -> UsdtUnavailableCause {
    if paykit_api != Some(PaykitApi::Upstream) {
        UsdtUnavailableCause::PaykitNotUpstream
    } else if !assets.includes_usdt() {
        UsdtUnavailableCause::AssetNotAdvertised
    } else {
        UsdtUnavailableCause::BindThroughPaykit
    }
}

/// The refusal of a legacy `usdt` bind while the flag is on. USDT is paid
/// through the single `paykit` method, whose request carries every asset the
/// seller accepts, so the separate `usdt` method is always refused.
fn usdt_unavailable(state: &AppState, paykit_api: Option<PaykitApi>) -> Response {
    let cause = usdt_unavailable_cause(paykit_api, state.config.paykit_marketplace_assets);
    tracing::info!(cause = ?cause, "usdt bind refused");
    method_error(
        ErrorCode::UpstreamUnavailable,
        "usdt_unavailable",
        "USDT payments are not available right now. Choose another payment method.",
    )
}

fn fx_error_response(error: crate::fx::FxError) -> Response {
    if error == crate::fx::FxError::UnsupportedCurrency {
        return method_error(
            ErrorCode::InvalidCommand,
            marketplace_domain::currency::REASON_CURRENCY_UNSUPPORTED,
            "The configured FX provider does not support this currency.",
        );
    }
    if error == crate::fx::FxError::Unavailable {
        return method_error(
            ErrorCode::UpstreamUnavailable,
            "fx_reference_unavailable",
            "The FX feed is temporarily unavailable.",
        );
    }
    let (reason, message) = match error {
        crate::fx::FxError::MissingReference => (
            "fx_reference_unavailable",
            "A verified FX reference is not available yet.",
        ),
        crate::fx::FxError::Stale => ("fx_rate_stale", "The FX reference is stale."),
        crate::fx::FxError::Future => ("fx_rate_stale", "The FX reference timestamp is invalid."),
        crate::fx::FxError::OutOfBounds => (
            "fx_rate_out_of_bounds",
            "The FX reference is outside the permitted range.",
        ),
        crate::fx::FxError::DeviationExceeded => (
            "fx_deviation_exceeded",
            "The FX reference deviates too far from the persisted reference.",
        ),
        crate::fx::FxError::BelowMinimum => {
            ("below_minimum_sats", "The Bitcoin amount must be positive.")
        }
        crate::fx::FxError::Overflow | crate::fx::FxError::Malformed => (
            "fx_reference_unavailable",
            "The FX reference could not be used.",
        ),
        crate::fx::FxError::UnsupportedCurrency | crate::fx::FxError::Unavailable => {
            unreachable!("handled above")
        }
    };
    method_error(ErrorCode::InvalidState, reason, message)
}

/// The payment methods a buyer may bind. `paykit` is the one Paykit method:
/// its request carries every asset the seller accepts and the order settles
/// on the rail the buyer actually paid. `bitcoin` is the legacy Bitcoin-only
/// Paykit bind, kept so a Shop that predates `paykit` keeps working; `usdt`
/// is the legacy separate USDT bind, which stays refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BindMethod {
    Paykit,
    Bitcoin,
    Usdt,
    Paypal,
}

impl BindMethod {
    fn parse(value: &str, usdt_enabled: bool) -> Option<Self> {
        match value {
            "paykit" => Some(Self::Paykit),
            "bitcoin" => Some(Self::Bitcoin),
            "usdt" if usdt_enabled => Some(Self::Usdt),
            "paypal" => Some(Self::Paypal),
            _ => None,
        }
    }

    /// Whether the bind creates a Paykit payment request.
    fn is_paykit(self) -> bool {
        matches!(self, Self::Paykit | Self::Bitcoin)
    }
}

/// How a Paykit bind asks the upstream to price the request.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RequestPlan {
    /// The legacy `amount_sats` request: the satoshi amount the service
    /// quoted. The fork and every deployment whose paykit-server has not
    /// moved to the multi-asset contract
    /// (`PAYKIT_MARKETPLACE_CONTRACT`) speak only this.
    LegacySats,
    /// The multi-asset request: the denomination and amount, with the assets
    /// paykit-server derives from the seller's setup narrowed by
    /// `terms.only`.
    Assets {
        terms: MarketplaceRequestTerms,
        /// The service's own Bitcoin quote for a USD price: the guard on the
        /// Bitcoin amount paykit-server fixes. `None` when no Bitcoin leg
        /// is wanted or the quote could not be taken.
        guard_sats: Option<u64>,
        /// What a USDT amount is checked against; `None` when USDT is not
        /// wanted.
        usdt_check: Option<UsdtCheck>,
    },
}

/// The USD conversion of a non-USD price: the cross rate of the snapshot and
/// the USD cents the multi-asset request was denominated in.
#[derive(Debug, Clone, PartialEq, Eq)]
struct UsdConversionRecord {
    cross: crate::fx::CrossRate,
    cents: u64,
}

/// What the USDT amount of an offer is checked against.
#[derive(Debug, Clone, PartialEq, Eq)]
enum UsdtCheck {
    /// A USD price: exactly the order total in cents at parity.
    Parity { cents: i64 },
    /// A satoshi price: within the FX deviation of what the price is worth
    /// at the service's own rate.
    Rate { sats: u64, rate: crate::fx::Decimal },
}

/// Why an offer paykit-server prepared is not accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OfferRefusal {
    /// An amount or asset that the order price does not allow.
    Inconsistent,
    /// An amount strays from the service's own rate or its bounds.
    Fx(crate::fx::FxError),
}

/// Verifies fork Phase 1 `total_sats == legacy_amount_sats + nonce_sats`
/// with checked `u64` addition and ensures the resulting total fits Postgres
/// `BIGINT` (`i64`).
fn validate_fork_phase1_total(
    legacy_amount_sats: u64,
    nonce_sats: u64,
    total_sats: u64,
) -> Option<i64> {
    let expected = legacy_amount_sats.checked_add(nonce_sats)?;
    if total_sats != expected {
        return None;
    }
    i64::try_from(total_sats).ok()
}

/// The phase-1 answer of either request.
enum Phase1 {
    Legacy(PaykitPrepared),
    Assets(PaykitAssetsPrepared),
}

impl RequestPlan {
    fn assets(
        denomination: PaymentAsset,
        amount_minor: u64,
        only: Option<Vec<AcceptedAsset>>,
        guard_sats: Option<u64>,
        usdt_check: Option<UsdtCheck>,
    ) -> Self {
        Self::Assets {
            terms: MarketplaceRequestTerms {
                denomination,
                amount_minor,
                only,
            },
            guard_sats,
            usdt_check,
        }
    }

    /// Checks what paykit-server offered against what the order's price
    /// allows, before the bind records anything:
    ///
    /// - a satoshi-denominated request has no Bitcoin conversion, so its
    ///   Bitcoin amount is exactly the amount sent, and its USDT amount
    ///   must sit within the FX deviation of the service's own rate;
    /// - a USD request offers USDT at exact parity with the order total and
    ///   Bitcoin within the service quote's deviation and bounds;
    /// - an asset that was not wanted is never accepted.
    fn check_offer(&self, offered: OfferedAssets) -> Result<(), OfferRefusal> {
        let Self::Assets {
            terms,
            guard_sats,
            usdt_check,
        } = self
        else {
            return Ok(());
        };
        match (terms.denomination, offered.usdt_units, usdt_check) {
            (_, None, _) => {}
            (PaymentAsset::Usd, Some(units), Some(UsdtCheck::Parity { cents })) => {
                let parity = crate::payment_attempt::PaymentTerms::usdt_at_parity("USD", 2, *cents)
                    .ok()
                    .map(|terms| u64::try_from(terms.amount_minor).unwrap_or_default());
                if parity != Some(units) {
                    return Err(OfferRefusal::Inconsistent);
                }
            }
            (PaymentAsset::Btc, Some(units), Some(UsdtCheck::Rate { sats, rate })) => {
                crate::fx::guard_fixed_usdt_units(units, *sats, rate).map_err(OfferRefusal::Fx)?;
            }
            _ => return Err(OfferRefusal::Inconsistent),
        }
        match (terms.denomination, offered.btc_sats) {
            (_, None) => {}
            (PaymentAsset::Btc, Some(sats)) => {
                if sats != terms.amount_minor {
                    return Err(OfferRefusal::Inconsistent);
                }
            }
            (PaymentAsset::Usd, Some(sats)) => {
                let Some(quoted) = *guard_sats else {
                    return Err(OfferRefusal::Inconsistent);
                };
                crate::fx::guard_fixed_sats(sats, quoted).map_err(OfferRefusal::Fx)?;
            }
        }
        Ok(())
    }
}

#[derive(sqlx::FromRow)]
struct PreTxFxOrder {
    seller_pubky: String,
    currency: String,
    exponent: i32,
    auction_aggregate_id: Option<String>,
    fulfillment: String,
    has_delivery: bool,
}

/// Fetches the FX snapshot BEFORE `bind_payment_method` opens its Postgres
/// transaction, so slow upstream FX responses never hold a database connection
/// or row lock. Returns `Ok(None)` when the order does not need an FX read
/// (already bound, wrong state/role, unsupported currency, BTC-only, or
/// USD-priced USDT-only). Returns `Ok(Some(Err(MissingReference)))` without
/// dialing HTTP when persisted reference samples are missing.
#[allow(clippy::too_many_arguments)]
async fn prefetch_bind_fx_snapshot(
    state: &AppState,
    order_id: Uuid,
    actor: &str,
    bind: BindMethod,
    multi_contract: bool,
    usdt_deployed: bool,
    has_winner_delivery: bool,
    now: DateTime<Utc>,
) -> Result<Option<Result<crate::fx::FxSnapshot, crate::fx::FxError>>, sqlx::Error> {
    let row: Option<PreTxFxOrder> = sqlx::query_as(
        "SELECT o.seller_pubky, o.currency, o.exponent, o.auction_aggregate_id, \
                o.fulfillment, \
                (o.delivery_address IS NOT NULL OR o.delivery_address_envelope IS NOT NULL) AS has_delivery \
         FROM orders o \
         JOIN payments p ON p.order_id = o.id \
         WHERE o.id = $1 AND o.buyer_pubky = $2 \
           AND o.payment_method IS NULL \
           AND o.state = 'pending_payment' \
           AND p.state = 'awaiting_entitlement' \
           AND p.adapter <> 'locks' \
           AND NOT EXISTS ( \
               SELECT 1 FROM payment_locks_checkout_snapshots s \
               WHERE s.payment_id = p.id OR s.order_id = o.id \
           ) \
           AND NOT ( \
               o.fulfillment = 'digital' AND EXISTS ( \
                   SELECT 1 FROM jsonb_array_elements(o.lines) AS elem \
                   JOIN listings l ON l.aggregate_id = elem->>'listing_aggregate_id' \
                   WHERE l.digital_lock_policy_uri IS NOT NULL \
               ) \
           )",
    )
    .bind(order_id)
    .bind(actor)
    .fetch_optional(&state.pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if let Some(auction_aggregate_id) = &row.auction_aggregate_id {
        let active_end: Option<DateTime<Utc>> = if let Some(res_id) =
            crate::handlers::auction_reservation_id(&state.pool, order_id).await?
        {
            sqlx::query_scalar(
                "SELECT expires_at FROM reservations \
                     WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
                       AND status = 'active'",
            )
            .bind(res_id)
            .bind(auction_aggregate_id)
            .bind(actor)
            .fetch_optional(&state.pool)
            .await?
        } else {
            None
        };
        if active_end.is_none_or(|end| end <= state.clock.now()) {
            return Ok(None);
        }
    }
    let takes_delivery_address =
        row.auction_aggregate_id.is_some() && row.fulfillment == "shipping";
    if (has_winner_delivery && !takes_delivery_address)
        || (!has_winner_delivery && takes_delivery_address && !row.has_delivery)
    {
        return Ok(None);
    }
    let config = load_config(&state.pool, &row.seller_pubky).await?;
    let bitcoin_enabled = config.as_ref().is_some_and(|config| config.bitcoin_enabled);
    let usdt_wanted = usdt_deployed
        && bind == BindMethod::Paykit
        && state.config.usdt_payments_enabled
        && usdt_option_enabled(&state.pool, &row.seller_pubky).await?;
    if !bitcoin_enabled && !usdt_wanted {
        return Ok(None);
    }
    let Some(currency) = Currency::for_money(&row.currency, row.exponent) else {
        return Ok(None);
    };
    let required_references: Vec<Currency> = if currency.is_bitcoin() {
        if multi_contract && usdt_wanted {
            vec![Currency::Usd]
        } else {
            return Ok(None);
        }
    } else if multi_contract && bind == BindMethod::Paykit {
        if !bitcoin_enabled && currency == Currency::Usd {
            return Ok(None);
        }
        if currency == Currency::Usd {
            vec![Currency::Usd]
        } else {
            vec![currency, Currency::Usd]
        }
    } else {
        vec![currency]
    };
    let fx = crate::fx::FxFeedAdmission::from_config(&state.config);
    for &reference_currency in &required_references {
        if !fx.supports_fiat(reference_currency) {
            return Ok(Some(Err(crate::fx::FxError::UnsupportedCurrency)));
        }
    }
    for &reference_currency in &required_references {
        if let Err(error) = crate::fx::reference_median(&state.pool, reference_currency, now).await
        {
            return Ok(Some(Err(error)));
        }
    }
    // No Postgres transaction or connection is held across this HTTP fetch.
    let snapshot = crate::fx::fetch_snapshot_for_currencies(
        state.config.fx_feed_provider,
        &state.config.fx_feed_url,
        &required_references,
        now,
    )
    .await;
    Ok(Some(snapshot))
}

/// `POST /v0/orders/{id}/payment-method` (buyer session): binds exactly one
/// available method to a pending order. Bitcoin binding creates the Paykit
/// payment request inside the same transaction: if paykit-server refuses,
/// nothing is bound.
pub async fn bind_payment_method(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(order_id): Path<Uuid>,
    headers: axum::http::HeaderMap,
    Json(body): Json<BindPaymentMethodBody>,
) -> Response {
    Box::pin(bind_payment_method_inner(
        state, actor, order_id, headers, body,
    ))
    .await
}

async fn bind_payment_method_inner(
    state: AppState,
    actor: Actor,
    order_id: Uuid,
    headers: axum::http::HeaderMap,
    body: BindPaymentMethodBody,
) -> Response {
    let payments = match payments_runtime(&state) {
        Ok(payments) => payments,
        Err(response) => return *response,
    };
    // Starting a payment from a blocked region is refused; a re-bind of the
    // method already bound is not a start and passes.
    let edge = crate::digital_region::EdgeContext::from_headers(
        &headers,
        &state.config.client_country_header,
    );
    if let Err(failure) = crate::commerce_region::gate_bind(&state, &actor.0, order_id, &edge).await
    {
        return method_error(
            failure.code(),
            failure.reason().unwrap_or("region_blocked"),
            failure.message(),
        );
    }
    let method = body.method.as_str();
    let usdt_enabled = state.config.usdt_payments_enabled;
    let Some(bind) = BindMethod::parse(method, usdt_enabled) else {
        return method_error(
            ErrorCode::InvalidCommand,
            "invalid_method",
            if usdt_enabled {
                "The payment method must be paykit, bitcoin, usdt, or paypal."
            } else {
                "The payment method must be paykit, bitcoin, or paypal."
            },
        );
    };
    if bind == BindMethod::Usdt {
        return usdt_unavailable(&state, payments.paykit.as_ref().map(PaykitClient::api));
    }
    let on_paykit = bind.is_paykit();
    let winner_delivery = match crate::handlers::delivery_envelope::match_winner_delivery(
        body.delivery_address,
        body.delivery_address_envelope.as_ref(),
        state.config.require_encrypted_delivery_address,
    ) {
        Ok(delivery) => delivery,
        Err(refusal) => return method_error(refusal.code, refusal.reason, refusal.message),
    };
    let _bind_flight = state.bind_flights.enter("payment_bind", order_id).await;
    let bind_listings = if state.listing_moderation.is_some() || state.homeserver.is_some() {
        match crate::listing_moderation::listings_a_bind_sells(&state.pool, order_id, &actor.0)
            .await
        {
            Ok(listings) => listings,
            Err(error) => return internal("bind listing lookup", &error),
        }
    } else {
        Vec::new()
    };
    // An order created before its listing was moderated is not payable: the
    // index is read before any attempt is spent or transaction opened, with
    // the same fail-open-with-ALERT semantics as the commands that sell.
    if let Some(gate) = state.listing_moderation.as_ref() {
        if gate.any_moderated(&bind_listings).await {
            return method_error(
                ErrorCode::ListingModerated,
                "listing_moderated",
                crate::listing_moderation::LISTING_MODERATED_MESSAGE,
            );
        }
    }
    // A seller who removed the listing cannot fulfil the order, so no
    // payment starts on it; a pause or an end leaves the buyer's checkout
    // payable. Read before any attempt is spent, failing closed.
    if let Some(homeserver) = state.homeserver.clone() {
        let live: Vec<(String, String)> = bind_listings
            .iter()
            .filter(|listing| listing.live)
            .map(|listing| (listing.seller_pubky.clone(), listing.listing_id.clone()))
            .collect();
        if let Some(failure) = crate::listing_lifecycle::check(
            homeserver,
            &live,
            crate::listing_lifecycle::Gate::NotRemoved,
        )
        .await
        {
            return method_error(
                failure.code(),
                failure.reason().unwrap_or("upstream_unavailable"),
                failure.message(),
            );
        }
    }
    // Refuse Paykit/Bitcoin binds in currencies unsupported by the configured
    // FX provider upfront before reading seller terms or spending a
    // `paykit_bind_attempt` number, keeping the 422 refusal side-effect free.
    if on_paykit {
        let pending_currency: Option<(String, i32)> = match sqlx::query_as(
            "SELECT o.currency, o.exponent \
             FROM orders o \
             JOIN payments p ON p.order_id = o.id \
             WHERE o.id = $1 \
               AND o.buyer_pubky = $2 \
               AND o.payment_method IS NULL \
               AND o.state = 'pending_payment' \
               AND p.state = 'awaiting_entitlement' \
               AND p.adapter <> 'locks'",
        )
        .bind(order_id)
        .bind(&actor.0)
        .fetch_optional(&state.pool)
        .await
        {
            Ok(row) => row,
            Err(error) => return internal("bind currency lookup", &error),
        };
        if let Some((currency_code, exponent)) = pending_currency {
            if let Some(currency) = Currency::for_money(&currency_code, exponent) {
                let fx = crate::fx::FxFeedAdmission::from_config(&state.config);
                let multi_asset = payments
                    .paykit
                    .as_ref()
                    .is_some_and(|paykit| paykit.api() == PaykitApi::Upstream)
                    && state.config.paykit_marketplace_contract.is_multi_asset();
                let admitted = if multi_asset
                    && bind == BindMethod::Paykit
                    && currency.is_fiat()
                    && currency != Currency::Usd
                {
                    fx.supports_currency(currency) && fx.supports_fiat(Currency::Usd)
                } else {
                    fx.supports_currency(currency)
                };
                if !admitted {
                    let message = crate::fx::unsupported_currency_message_from_slice(
                        fx.provider,
                        fx.supported_fiat,
                        currency.code(),
                    );
                    return method_error(
                        ErrorCode::InvalidCommand,
                        marketplace_domain::currency::REASON_CURRENCY_UNSUPPORTED,
                        &message,
                    );
                }
            }
        }
    }
    // The seller's terms the bind freezes are read here, before any attempt
    // is spent or transaction opened, so a slow homeserver holds neither a
    // connection nor the Paykit call. Only a bind the transaction would not
    // refuse first reads them: the order's buyer, with no method bound, on a
    // pending order whose payment awaits one.
    let terms = match bind_starts_payment(&state.pool, order_id, &actor.0).await {
        Ok(true) => match crate::seller_terms::read_for_order(
            &state.pool,
            state.homeserver.as_deref(),
            order_id,
            &actor.0,
        )
        .await
        {
            Ok(terms) => terms,
            Err(error) => return internal("seller terms read", &error),
        },
        Ok(false) => crate::seller_terms::TermsRead::not_read(state.homeserver.is_some()),
        Err(error) => return internal("bind eligibility lookup", &error),
    };
    let now = state.clock.now();
    // How the upstream request is priced. The legacy `amount_sats` request
    // (the fork, and every deployment whose paykit-server has not moved to
    // the multi-asset contract, `PAYKIT_MARKETPLACE_CONTRACT`) carries the
    // satoshi amount the service quoted. The multi-asset request carries the
    // denomination and amount and lets paykit-server derive and price every
    // asset the seller can receive; the service quote then only guards
    // paykit-server's fixed amounts. USDT rides only the multi-asset request,
    // and only where the deployment lists it.
    let multi_contract = payments
        .paykit
        .as_ref()
        .is_some_and(|paykit| paykit.api() == PaykitApi::Upstream)
        && state.config.paykit_marketplace_contract.is_multi_asset();
    let usdt_deployed = multi_contract && state.config.paykit_marketplace_assets.includes_usdt();
    // Fetch any required FX snapshot BEFORE opening the Postgres transaction
    // so a slow upstream FX feed never holds a database connection or row lock.
    let mut prefetched_fx = if on_paykit && payments.paykit.is_some() {
        match prefetch_bind_fx_snapshot(
            &state,
            order_id,
            &actor.0,
            bind,
            multi_contract,
            usdt_deployed,
            winner_delivery.is_some(),
            now,
        )
        .await
        {
            Ok(snapshot) => snapshot,
            Err(error) => return internal("pre-tx fx check", &error),
        }
    } else {
        None
    };
    // A bitcoin bind spends its attempt number in a committed statement of
    // its own, before the bind transaction: a bind that rolls back after
    // paykit prepared (and courtesy-voided) its invoice has still used that
    // attempt, so the retry prepares a new reference instead of replaying
    // the voided one. Concurrent binds on one order reserve distinct numbers.
    let reserved_attempt: Option<i32> = if on_paykit {
        match sqlx::query_scalar(
            "UPDATE orders SET paykit_bind_attempt = paykit_bind_attempt + 1 \
             WHERE id = $1 AND buyer_pubky = $2 RETURNING paykit_bind_attempt",
        )
        .bind(order_id)
        .bind(&actor.0)
        .fetch_optional(&state.pool)
        .await
        {
            Ok(attempt) => attempt,
            Err(error) => return internal("paykit bind attempt reservation", &error),
        }
    } else {
        None
    };
    let mut fx_retried = false;
    let (mut tx, payment, order, config, bitcoin_enabled, usdt_wanted, auction_hold_expires_at) = loop {
        let mut tx = match state.pool.begin().await {
            Ok(tx) => tx,
            Err(error) => return internal("payment method transaction", &error),
        };
        let payment = match fetch_payment_for_order_update(&mut tx, order_id).await {
            Ok(Some(payment)) => payment,
            Ok(None) => {
                return method_error(
                    ErrorCode::NotFound,
                    "order_not_found",
                    "The order was not found.",
                )
            }
            Err(error) => return internal("payment lookup", &error),
        };
        let order = match fetch_order_for_update(&mut tx, order_id).await {
            Ok(Some(order)) => order,
            Ok(None) => {
                return method_error(
                    ErrorCode::NotFound,
                    "order_not_found",
                    "The order was not found.",
                )
            }
            Err(error) => return internal("order lookup", &error),
        };
        if order.buyer_pubky != actor.0 {
            return method_error(
                ErrorCode::Unauthorized,
                "not_buyer",
                "Only the buyer may bind the payment method.",
            );
        }
        if let Some(bound) = &order.payment_method {
            if bound == method {
                // Idempotent re-bind of the same method.
                return match order_response(&mut tx, &order, &actor.0, json!({})).await {
                    Ok(response) => response,
                    Err(error) => internal("order projection", &error),
                };
            }
            return method_error(
                ErrorCode::InvalidState,
                "payment_method_already_bound",
                "A payment method is already bound to this order.",
            );
        }
        if order.state != "pending_payment" {
            return method_error(
                ErrorCode::InvalidState,
                "order_not_pending",
                "Only an order pending payment can bind a payment method.",
            );
        }
        if payment.state != "awaiting_entitlement" {
            return method_error(
                ErrorCode::InvalidState,
                "payment_not_awaiting",
                "The payment is no longer awaiting a method.",
            );
        }
        let locks_managed: bool = payment.adapter == "locks"
            || match sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM payment_locks_checkout_snapshots \
                     WHERE payment_id = $1 OR order_id = $2 \
                 ) OR ($3 = 'digital' AND EXISTS ( \
                     SELECT 1 FROM listings \
                     WHERE aggregate_id = ANY($4) AND digital_lock_policy_uri IS NOT NULL \
                 ))",
            )
            .bind(payment.id)
            .bind(order.id)
            .bind(&order.fulfillment)
            .bind(
                crate::handlers::order_line_listings(&order)
                    .map(str::to_owned)
                    .collect::<Vec<_>>(),
            )
            .fetch_one(&mut *tx)
            .await
            {
                Ok(exists) => exists,
                Err(error) => return internal("locks order check", &error),
            };
        if locks_managed {
            return method_error(
                ErrorCode::InvalidState,
                "locks_managed",
                "A Locks-correlated payment advances only by server-side verification.",
            );
        }
        // An auction winner's hold is the winning reservation, and its end is
        // the order's deadline: the bind neither opens a new window nor reads
        // the payment window as one. Upstream Paykit narrows it to the
        // activation cutoff inside the reservation. A bind after the
        // reservation ended is refused; sample the clock AFTER acquiring the
        // reservation FOR UPDATE lock so a lock wait crossing expiry fails closed.
        let auction_hold_expires_at = match &order.auction_aggregate_id {
            Some(auction_aggregate_id) => {
                let res_id = match crate::handlers::auction_reservation_id(&mut *tx, order.id).await
                {
                    Ok(id) => id,
                    Err(error) => return internal("auction reservation id lookup", &error),
                };
                let reservation_end: Option<DateTime<Utc>> = if let Some(res_id) = res_id {
                    match sqlx::query_scalar(
                        "SELECT expires_at FROM reservations \
                         WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
                           AND status = 'active' FOR UPDATE",
                    )
                    .bind(res_id)
                    .bind(auction_aggregate_id)
                    .bind(&order.buyer_pubky)
                    .fetch_optional(&mut *tx)
                    .await
                    {
                        Ok(end) => end,
                        Err(error) => return internal("auction reservation lookup", &error),
                    }
                } else {
                    None
                };
                let post_lock_now = state.clock.now();
                match reservation_end.filter(|end| *end > post_lock_now) {
                    Some(end) => Some(end),
                    None => {
                        return method_error(
                            ErrorCode::InvalidState,
                            "auction_window_ended",
                            "Your window to pay for this auction has ended.",
                        )
                    }
                }
            }
            None => None,
        };
        let takes_delivery_address = order.auction_aggregate_id.is_some()
            && order.fulfillment == "shipping"
            && order.state == "pending_payment";
        match (&winner_delivery, takes_delivery_address) {
            (Some(_), false) => {
                let refusal =
                    crate::handlers::delivery_envelope::WinnerDeliveryRefusal::NOT_ACCEPTED;
                return method_error(refusal.code, refusal.reason, refusal.message);
            }
            (None, true) if !order.has_delivery_address() => {
                let refusal = crate::handlers::delivery_envelope::WinnerDeliveryRefusal::REQUIRED;
                return method_error(refusal.code, refusal.reason, refusal.message);
            }
            _ => {}
        }
        // Stay on this transaction. A second pool checkout while other binds
        // already hold connections can exhaust the pool instead of letting
        // losers observe 409 HOLDING_COPY.
        let config = match load_config(&mut *tx, &order.seller_pubky).await {
            Ok(config) => config,
            Err(error) => return internal("payment config read", &error),
        };
        let bitcoin_enabled = config.as_ref().is_some_and(|config| config.bitcoin_enabled);
        let usdt_wanted = on_paykit
            && usdt_deployed
            && bind == BindMethod::Paykit
            && state.config.usdt_payments_enabled
            && match usdt_option_enabled(&mut *tx, &order.seller_pubky).await {
                Ok(enabled) => enabled,
                Err(error) => return internal("usdt consent read", &error),
            };
        if on_paykit {
            if !bitcoin_enabled && !usdt_wanted {
                return method_error(
                    ErrorCode::InvalidState,
                    "method_unavailable",
                    if bind == BindMethod::Paykit {
                        "The seller does not accept Paykit payments."
                    } else {
                        "The seller does not accept Bitcoin."
                    },
                );
            }
            if payments.paykit.is_none() {
                return method_error(
                    ErrorCode::UpstreamUnavailable,
                    "bitcoin_unavailable",
                    "Bitcoin payments are not enabled on this deployment.",
                );
            }
            let fx_needed = match Currency::for_money(&order.currency, order.exponent) {
                Some(currency) if currency.is_bitcoin() => multi_contract && usdt_wanted,
                Some(currency) if multi_contract && bind == BindMethod::Paykit => {
                    bitcoin_enabled || currency != Currency::Usd
                }
                Some(_) => true,
                None => false,
            };
            // If the seller enabled a rail between pre-tx prefetch and row
            // locking, roll back first and run one bounded FX prefetch outside
            // any database transaction before retrying.
            if fx_needed && prefetched_fx.is_none() && !fx_retried {
                fx_retried = true;
                let _ = tx.rollback().await;
                let retry_now = state.clock.now();
                prefetched_fx = match prefetch_bind_fx_snapshot(
                    &state,
                    order_id,
                    &actor.0,
                    bind,
                    multi_contract,
                    usdt_deployed,
                    winner_delivery.is_some(),
                    retry_now,
                )
                .await
                {
                    Ok(snapshot) => snapshot,
                    Err(error) => return internal("pre-tx fx retry", &error),
                };
                continue;
            }
        }
        if let Some(auction_hold_expires_at) = auction_hold_expires_at {
            let stored = match &winner_delivery {
                Some(delivery) => {
                    sqlx::query(
                        "UPDATE orders SET hold_expires_at = $2, delivery_address = $3, \
                         delivery_address_envelope = $4, delivery_key_id = $5, \
                         checkout_command_id = $6 WHERE id = $1",
                    )
                    .bind(order.id)
                    .bind(auction_hold_expires_at)
                    .bind(&delivery.address)
                    .bind(
                        delivery
                            .envelope
                            .as_ref()
                            .map(|stored| stored.bytes.as_slice()),
                    )
                    .bind(
                        delivery
                            .envelope
                            .as_ref()
                            .map(|stored| stored.key_id.as_str()),
                    )
                    .bind(delivery.envelope.as_ref().map(|_| order.id))
                    .execute(&mut *tx)
                    .await
                }
                None => {
                    sqlx::query("UPDATE orders SET hold_expires_at = $2 WHERE id = $1")
                        .bind(order.id)
                        .bind(auction_hold_expires_at)
                        .execute(&mut *tx)
                        .await
                }
            };
            if let Err(error) = stored {
                return internal("auction winner delivery update", &error);
            }
        }
        break (
            tx,
            payment,
            order,
            config,
            bitcoin_enabled,
            usdt_wanted,
            auction_hold_expires_at,
        );
    };

    // Validate static currency / satoshi shape upfront before taking listing
    // holds; actual FX quote evaluation and point-of-use freshness checks run
    // below after EVERY blocking lock in this transaction has been acquired.
    let bind_currency = if on_paykit {
        let Some(currency) = Currency::for_money(&order.currency, order.exponent) else {
            return method_error(
                ErrorCode::InvalidState,
                "currency_unsupported",
                "Bitcoin binding supports only USD, EUR, CHF, GBP, JPY, CAD, AUD, BTC/8 \
                 and SAT/0 orders.",
            );
        };
        if currency.is_bitcoin() {
            if bitcoin_amount_sats(&order).is_none() {
                return method_error(
                    ErrorCode::InvalidState,
                    "invalid_sats",
                    "The Bitcoin amount must be a positive satoshi amount.",
                );
            }
        } else {
            let fx = crate::fx::FxFeedAdmission::from_config(&state.config);
            let admitted =
                if multi_contract && bind == BindMethod::Paykit && currency != Currency::Usd {
                    fx.supports_currency(currency) && fx.supports_fiat(Currency::Usd)
                } else {
                    fx.supports_currency(currency)
                };
            if !admitted {
                let message = crate::fx::unsupported_currency_message_from_slice(
                    fx.provider,
                    fx.supported_fiat,
                    currency.code(),
                );
                return method_error(
                    ErrorCode::InvalidCommand,
                    marketplace_domain::currency::REASON_CURRENCY_UNSUPPORTED,
                    &message,
                );
            }
        }
        Some(currency)
    } else {
        None
    };

    // The bind lock point: first ordinary acquire (or a re-arm when a drop
    // claim / prior lock point already holds). Fiat uses the 10-minute
    // listing hold; bitcoin uses the invoice window the buyer is shown.
    let bind_window = if on_paykit {
        state.config.bitcoin_payment_window_seconds
    } else {
        state.config.fiat_payment_window_seconds
    };
    // The seller's delivery and completion periods freeze on the order at its
    // first payment lock point.
    match crate::seller_terms::capture_for_order(
        &mut tx,
        &terms,
        order.id,
        &order.seller_pubky,
        state.clock.now(),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(crate::seller_terms::TermsNotRead)) => {
            return method_error(
                ErrorCode::UpstreamUnavailable,
                "upstream_unavailable",
                crate::seller_terms::TERMS_NOT_READ,
            );
        }
        Err(error) => return internal("seller delivery terms capture", &error),
    }
    // Who marks this order paid is frozen with the terms, at the first
    // payment start, so a later change to the deployment never moves it.
    if let Err(error) = sqlx::query(
        "UPDATE orders SET payment_confirmation = $2 \
         WHERE id = $1 AND payment_confirmation IS NULL",
    )
    .bind(order.id)
    .bind(state.config.payment_confirmation.as_str())
    .execute(&mut *tx)
    .await
    {
        return internal("payment confirmation capture", &error);
    }
    // The EU seller's annual limit (legal launch plan C4) at payment start:
    // the buyer is not asked to pay a seller who has reached it. Before any
    // listing lock, so the per-seller counter lock stays first; the clock is
    // sampled inside `recheck_at_payment` after acquiring the advisory lock.
    if let Some(modes) = state.config.region_policy().fence_modes() {
        if let Err(failure) =
            crate::region_fence::recheck_at_payment(&mut tx, modes, order.id, || state.clock.now())
                .await
        {
            return method_error(
                failure.code(),
                failure.reason().unwrap_or("annual_limit"),
                failure.message(),
            );
        }
    }
    let order = match crate::handlers::holds::acquire_payment_hold(
        &mut tx,
        order,
        bind_window,
        crate::handlers::holds::HOLD_SOURCE_BIND,
        || state.clock.now(),
    )
    .await
    {
        Ok(Ok(order)) => order,
        Ok(Err(failure)) => {
            let reason = if failure.message() == crate::handlers::holds::HOLDING_COPY {
                "held"
            } else if failure.code() == ErrorCode::InsufficientInventory {
                "sold_out"
            } else {
                "hold_unavailable"
            };
            return method_error(failure.code(), reason, failure.message());
        }
        Err(error) => return internal("payment hold", &error),
    };

    let (fiat_checkout_url, paykit_reference, adapter): (Option<String>, Option<String>, &str) =
        match bind {
            BindMethod::Bitcoin | BindMethod::Paykit => {
                // Reached only by the order's buyer, whose reservation
                // above therefore returned a row.
                let Some(attempt) = reserved_attempt else {
                    return internal("paykit bind attempt", &"no attempt was reserved");
                };
                let paykit = payments.paykit.as_ref().expect("checked above");
                let reference = match paykit.api() {
                    PaykitApi::Fork => attempt_reference(order.id, attempt),
                    PaykitApi::Upstream => upstream_attempt_reference(order.id, attempt),
                };
                (None, Some(reference), "paykit")
            }
            BindMethod::Paypal => {
                let Some(email) = config
                    .as_ref()
                    .and_then(|config| config.paypal_merchant_email.clone())
                else {
                    return method_error(
                        ErrorCode::InvalidState,
                        "method_unavailable",
                        "The seller has no PayPal merchant email configured.",
                    );
                };
                if !is_fiat_currency(&order) {
                    return method_error(
                        ErrorCode::InvalidState,
                        "currency_unsupported",
                        "PayPal payment requires a fiat-denominated order.",
                    );
                }
                match paypal_checkout_url(
                    &state.config.paypal_checkout_url,
                    &email,
                    &order,
                    state.config.public_app_origin.as_deref(),
                    state.config.public_service_origin.as_deref(),
                ) {
                    Ok(url) => (Some(url), None, "paypal"),
                    Err(message) => {
                        return method_error(
                            ErrorCode::InvalidState,
                            "currency_unsupported",
                            message,
                        )
                    }
                }
            }
            BindMethod::Usdt => unreachable!("a usdt bind is refused above"),
        };

    // Acquire the final blocking lock (upstream auction reservation FOR SHARE)
    // BEFORE sampling `quote_now` and evaluating FX freshness so no subsequent
    // lock wait can age a prefetched ticker past `MAX_RATE_AGE_SECS`.
    let upstream_auction_reservation_expires_at: Option<DateTime<Utc>> = if paykit_reference
        .is_some()
        && payments
            .paykit
            .as_ref()
            .is_some_and(|paykit| paykit.api() == PaykitApi::Upstream)
    {
        if let Some(auction_aggregate_id) = &order.auction_aggregate_id {
            let res_id = match crate::handlers::auction_reservation_id(&mut *tx, order.id).await {
                Ok(id) => id,
                Err(error) => return internal("auction reservation id lookup", &error),
            };
            if let Some(res_id) = res_id {
                match sqlx::query_scalar(
                    "SELECT expires_at FROM reservations \
                     WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
                       AND status = 'active' FOR SHARE",
                )
                .bind(res_id)
                .bind(auction_aggregate_id)
                .bind(&order.buyer_pubky)
                .fetch_optional(&mut *tx)
                .await
                {
                    Ok(expires_at) => expires_at,
                    Err(error) => return internal("auction reservation", &error),
                }
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };

    // Sample a fresh point-of-use clock AFTER every blocking lock in this
    // transaction (`payments`/`orders` FOR UPDATE, `recheck_at_payment`
    // advisory lock, `acquire_payment_hold` listing/variant FOR UPDATE locks,
    // and upstream auction FOR SHARE) so any pre-fetched FX ticker that aged
    // past `MAX_RATE_AGE_SECS` fails closed with `FxError::Stale` and rolls
    // back cleanly without refetching HTTP inside `tx`.
    let quote_now = state.clock.now();
    if auction_hold_expires_at.is_some_and(|end| end <= quote_now) {
        return method_error(
            ErrorCode::InvalidState,
            "auction_window_ended",
            "Your window to pay for this auction has ended.",
        );
    }
    let now = quote_now;
    let mut plan = RequestPlan::LegacySats;
    let mut usd_conversion: Option<UsdConversionRecord> = None;
    let bitcoin_quote = if let Some(currency) = bind_currency {
        if currency.is_bitcoin() {
            let sats = bitcoin_amount_sats(&order).expect("validated positive satoshi amount");
            if multi_contract {
                // The Bitcoin amount is the price itself. A USDT amount is
                // paykit-server's rate, which the service checks against its
                // own; without a readable rate USDT cannot be checked, so the
                // request narrows to Bitcoin (or, for a seller who takes only
                // USDT, the bind is refused like any unreadable feed).
                let (only, usdt_check) = if usdt_wanted {
                    let rate_result = match prefetched_fx.as_ref() {
                        Some(Ok(snapshot)) => {
                            crate::fx::reference_rate_from_snapshot(&mut *tx, snapshot, quote_now)
                                .await
                        }
                        Some(Err(error)) => Err(*error),
                        None => Err(crate::fx::FxError::MissingReference),
                    };
                    match rate_result {
                        Ok((rate, _sample)) => (
                            if bitcoin_enabled {
                                None
                            } else {
                                Some(vec![AcceptedAsset::Usdt])
                            },
                            Some(UsdtCheck::Rate { sats, rate }),
                        ),
                        Err(error) if bitcoin_enabled => {
                            tracing::warn!(
                                order_id = %order.id,
                                ?error,
                                "FX rate unavailable; offering Bitcoin only"
                            );
                            (Some(vec![AcceptedAsset::Btc]), None)
                        }
                        Err(error) => return fx_error_response(error),
                    }
                } else {
                    (Some(vec![AcceptedAsset::Btc]), None)
                };
                plan = RequestPlan::assets(PaymentAsset::Btc, sats, only, None, usdt_check);
            }
            bitcoin_enabled.then_some((None, sats))
        } else if multi_contract && bind == BindMethod::Paykit {
            // Every fiat price is requested in USD cents: USD as it is,
            // any other currency converted at the cross rate of one
            // snapshot (rounded up), so USDT stays at parity with the
            // request and paykit-server fixes the Bitcoin rate itself.
            // When the seller accepts Bitcoin (alone or alongside USDT)
            // and FX lookup fails, refuse cleanly instead of silently
            // stripping Bitcoin to offer USDT only.
            let needs_quote = bitcoin_enabled || currency != Currency::Usd;
            let quote = if needs_quote {
                let quote_result = match prefetched_fx.as_ref() {
                    Some(Ok(snapshot)) => {
                        crate::fx::quote_order_from_snapshot(
                            &mut tx,
                            snapshot,
                            currency,
                            order.total_minor,
                            quote_now,
                        )
                        .await
                    }
                    Some(Err(error)) => Err(*error),
                    None => Err(crate::fx::FxError::MissingReference),
                };
                match quote_result {
                    Ok(quote) => Some(quote),
                    Err(error) => return fx_error_response(error),
                }
            } else {
                None
            };
            let cents = match &quote {
                Some(quote) => quote.usd.cents,
                None => u64::try_from(order.total_minor).unwrap_or_default(),
            };
            let guard_sats = if bitcoin_enabled {
                match quote.as_ref().map(|quote| quote.sats) {
                    Some(Ok(sats)) => Some(sats),
                    Some(Err(error)) => return fx_error_response(error),
                    None => return fx_error_response(crate::fx::FxError::MissingReference),
                }
            } else {
                None
            };
            let only = match (bitcoin_enabled, usdt_wanted) {
                (true, true) => None,
                (true, false) => Some(vec![AcceptedAsset::Btc]),
                (false, true) => Some(vec![AcceptedAsset::Usdt]),
                (false, false) => {
                    return method_error(
                        ErrorCode::InvalidState,
                        "method_unavailable",
                        "The seller does not accept Paykit payments.",
                    )
                }
            };
            plan = RequestPlan::assets(
                PaymentAsset::Usd,
                cents,
                only,
                guard_sats,
                usdt_wanted.then_some(UsdtCheck::Parity {
                    cents: i64::try_from(cents).unwrap_or_default(),
                }),
            );
            if let Some(cross) = quote.as_ref().and_then(|quote| quote.usd.cross.clone()) {
                usd_conversion = Some(UsdConversionRecord { cross, cents });
            }
            match (quote, guard_sats) {
                (Some(quote), Some(sats)) => {
                    Some((Some((quote.direct.rate.clone(), quote.direct)), sats))
                }
                _ => None,
            }
        } else {
            let fiat_result = match prefetched_fx.as_ref() {
                Some(Ok(snapshot)) => {
                    crate::fx::quote_fiat_from_snapshot(
                        &mut *tx,
                        snapshot,
                        currency,
                        order.total_minor,
                        quote_now,
                    )
                    .await
                }
                Some(Err(error)) => Err(*error),
                None => Err(crate::fx::FxError::MissingReference),
            };
            let (rate, sample, sats) = match fiat_result {
                Ok(quote) => quote,
                Err(error) => return fx_error_response(error),
            };
            if multi_contract {
                plan = RequestPlan::assets(
                    PaymentAsset::Btc,
                    sats,
                    Some(vec![AcceptedAsset::Btc]),
                    None,
                    None,
                );
            }
            Some((Some((rate, sample)), sats))
        }
    } else {
        None
    };

    // Pins still on an unbound order belong to a released attempt; they are
    // recorded (idempotently) before this bind overwrites them, so that
    // attempt stays polled.
    if order.paykit_invoice_id.is_some() {
        if let Err(error) =
            crate::paykit_attempts::record_released_attempt(&mut tx, order.id, now).await
        {
            return internal("released paykit attempt record", &error);
        }
    }
    let updated_order: OrderRow = match sqlx::query_as(&format!(
        "UPDATE orders SET revision = revision + 1, payment_method = $2, \
         fiat_checkout_url = $3, paykit_request_reference = $4, \
         paykit_request_state = CASE WHEN $4::text IS NULL THEN NULL ELSE 'preparing' END, \
         paykit_delivery_state = NULL, paykit_last_checked_at = NULL, \
         paykit_last_check_completed_at = NULL, paykit_api = NULL, paykit_payment_reference = NULL, \
         paykit_operation_id = NULL, paykit_payment_window_seconds = NULL, paykit_asset = NULL, \
         paykit_amount_minor = NULL, paykit_accepted_assets = NULL, \
         paykit_payment_amounts = NULL, payment_finality = NULL, payment_finality_at = NULL, \
         paykit_second_rail_at = NULL, usd_conversion_pair = NULL, usd_conversion_source = NULL, \
         usd_conversion_usd_rate = NULL, usd_conversion_currency_rate = NULL, \
         usd_conversion_fetched_at = NULL, usd_conversion_cents = NULL, \
         updated_at = $5 WHERE id = $1 RETURNING {}",
        crate::queries::ORDER_COLUMNS
    ))
    .bind(order.id)
    .bind(method)
    .bind(&fiat_checkout_url)
    .bind(&paykit_reference)
    .bind(now)
    .fetch_one(&mut *tx)
    .await
    {
        Ok(order) => order,
        Err(error) => return internal("payment method update", &error),
    };
    if let Err(error) = sqlx::query(
        "UPDATE payments SET revision = revision + 1, adapter = $2, updated_at = $3 WHERE id = $1",
    )
    .bind(payment.id)
    .bind(adapter)
    .bind(now)
    .execute(&mut *tx)
    .await
    {
        return internal("payment adapter update", &error);
    }
    let event_id = match insert_event(
        &mut tx,
        Uuid::new_v4(),
        &ids::order_aggregate_id(order.id),
        updated_order.revision,
        &actor.0,
        "order.payment_method_bound",
        now,
    )
    .await
    {
        Ok(event_id) => event_id,
        Err(error) => return internal("payment method event", &error),
    };
    if let Err(error) = insert_notification_intent(
        &mut tx,
        event_id,
        "payment_method_bound",
        &order.seller_pubky,
        &actor.0,
        &ids::order_aggregate_id(order.id),
        None,
        now,
    )
    .await
    {
        return internal("payment method notification", &error);
    }

    // Bitcoin phase 1 (§B.11.2/§B.11.3): the Paykit prepare call happens
    // before commit so a refusal leaves the order unbound (the fail-closed
    // baseline). `expires_at` is the exact hold deadline armed above. The
    // attempt reserved before the transaction is the operation identity:
    // `reference` is derived from it and `idempotency_key` is
    // `{reference}:{attempt}`, so every attempt — a re-bind after a void,
    // or a retry after a rolled-back bind — is a new Paykit invoice, never
    // a second binding against an old one. The bind AND the
    // `paykit.activate` outbox row commit atomically or not at all.
    let mut prepared: Option<PreparedBind> = None;
    // The re-read key for an ambiguous COMMIT: the attempt's reference
    // plus the invoice id, captured when phase 1 runs.
    let mut bind_reference: Option<String> = None;
    if let (Some(reference), Some(attempt)) = (&paykit_reference, reserved_attempt) {
        let paykit = payments.paykit.as_ref().expect("checked above");
        // The legacy request is priced by the service quote. A multi-asset
        // request has no satoshi amount of its own to send.
        let amount_sats = bitcoin_quote.as_ref().map(|(_, sats)| *sats);
        // An auction order's hold is the winner's reservation, which never
        // extends (the auction deadline). Upstream fixes the window at
        // prepare and starts it at activation, so cap it to end one skew
        // margin before the shown hold (itself one margin before the
        // reservation), leaving `AUCTION_ACTIVATION_SLACK_SECONDS` for the
        // activation to land; the activation guard enforces the same bound.
        let mut payment_window_seconds = state.config.bitcoin_payment_window_seconds;
        let mut auction_hold_cap: Option<DateTime<Utc>> = None;
        if paykit.api() == PaykitApi::Upstream && order.auction_aggregate_id.is_some() {
            match upstream_auction_reservation_expires_at
                .and_then(|deadline| upstream_auction_window(deadline, now))
            {
                Some(window) => {
                    payment_window_seconds =
                        payment_window_seconds.min(window.max_payment_window_seconds);
                    auction_hold_cap = Some(window.hold_deadline);
                }
                None => {
                    let _ = tx.rollback().await;
                    return method_error(
                        ErrorCode::InvalidState,
                        "auction_payment_window_too_short",
                        "Too little time is left on this auction win to pay with Bitcoin.",
                    );
                }
            }
        }
        let expires_at = updated_order
            .hold_expires_at
            .unwrap_or_else(|| now + chrono::Duration::seconds(payment_window_seconds));
        let phase1 = match &plan {
            RequestPlan::LegacySats => paykit
                .create_payment_request(
                    &order.seller_pubky,
                    &order.buyer_pubky,
                    order.id,
                    attempt,
                    amount_sats.expect("a legacy request is priced by the service quote"),
                    expires_at,
                    payment_window_seconds,
                )
                .await
                .map(Phase1::Legacy),
            RequestPlan::Assets { terms, .. } => paykit
                .prepare_marketplace_request(
                    &order.seller_pubky,
                    &order.buyer_pubky,
                    order.id,
                    attempt,
                    terms,
                    payment_window_seconds,
                )
                .await
                .map(Phase1::Assets),
        };
        let phase1 = match phase1 {
            Ok(prepared) => prepared,
            Err(error) => {
                let _ = tx.rollback().await;
                return match error {
                    PaykitRequestError::SellerAccountUnavailable => method_error(
                        ErrorCode::InvalidState,
                        "seller_account_unclaimed",
                        "The seller has no claimed Bitcoin receiving account.",
                    ),
                    PaykitRequestError::ReaderNotPayable => method_error(
                        ErrorCode::InvalidState,
                        "buyer_paykit_wallet_required",
                        "Connect Bitkit (or another Paykit wallet) to pay with Bitcoin.",
                    ),
                    // A 4xx refusal, so no client treats it as an outage to
                    // retry: the buyer finishes wallet setup, then pays again.
                    PaykitRequestError::ReaderSetupPending => method_error(
                        ErrorCode::InvalidState,
                        "buyer_paykit_wallet_setup_needed",
                        "Reader wallet setup needed. Finish setting up Bitkit (or another Paykit wallet) for this identity, then choose Pay again.",
                    ),
                    PaykitRequestError::Rejected => method_error(
                        ErrorCode::InvalidState,
                        "paykit_rejected",
                        "The Paykit payment request was refused (the buyer may have no Paykit-enabled wallet).",
                    ),
                    PaykitRequestError::TotalInconsistent => method_error(
                        ErrorCode::InvalidState,
                        "paykit_total_inconsistent",
                        "The Paykit server returned an inconsistent payment total.",
                    ),
                    PaykitRequestError::Unavailable => method_error(
                        ErrorCode::UpstreamUnavailable,
                        "paykit_unavailable",
                        "The Paykit server could not be reached; try again.",
                    ),
                };
            }
        };
        // What a legacy request asked for; the multi-asset request has no
        // satoshi amount and is checked against its plan below.
        let legacy_amount_sats = amount_sats.unwrap_or_default();
        let mut offered_assets: Option<OfferedAssets> = None;
        let (
            invoice_id,
            total_sats,
            prepare_expires_at,
            paykit_expires_at,
            stack_id,
            stack_endpoint,
            allocation_mode,
            address_fingerprint,
            target,
        ) = match phase1 {
            Phase1::Assets(PaykitAssetsPrepared {
                invoice_id,
                prepare_expires_at,
                offered,
            }) => {
                let target = PaykitLifecycleTarget::Upstream {
                    creator: order.seller_pubky.clone(),
                };
                prepared = Some(PreparedBind {
                    invoice_id,
                    target: target.clone(),
                });
                if let Err(refusal) = plan.check_offer(offered) {
                    tracing::error!(
                        order_id = %order.id,
                        ?refusal,
                        "ALERT upstream paykit prepared an offer that disagrees with the order price"
                    );
                    let _ = tx.rollback().await;
                    spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
                    return match refusal {
                        OfferRefusal::Inconsistent => method_error(
                            ErrorCode::InvalidState,
                            "paykit_total_inconsistent",
                            "The Paykit server returned an inconsistent payment total.",
                        ),
                        OfferRefusal::Fx(error) => fx_error_response(error),
                    };
                }
                offered_assets = Some(offered);
                (
                    invoice_id,
                    offered.btc_sats,
                    prepare_expires_at,
                    None,
                    None,
                    None,
                    None,
                    None,
                    target,
                )
            }
            Phase1::Legacy(PaykitPrepared::Fork {
                invoice_id,
                stack_id,
                allocation_mode,
                nonce_sats,
                total_sats,
                expires_at: echoed_expires_at,
                prepare_expires_at,
                derived_address_fingerprint,
            }) => {
                let endpoint = paykit.base_url().to_string();
                let target = PaykitLifecycleTarget::Fork {
                    endpoint: endpoint.clone(),
                    stack_id: stack_id.clone(),
                };
                if validate_fork_phase1_total(legacy_amount_sats, nonce_sats, total_sats).is_none()
                {
                    tracing::error!(
                        order_id = %order.id,
                        "ALERT paykit phase 1 total_sats != amount_sats + nonce_sats"
                    );
                    prepared = Some(PreparedBind { invoice_id, target });
                    let _ = tx.rollback().await;
                    spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
                    return method_error(
                        ErrorCode::InvalidState,
                        "paykit_total_inconsistent",
                        "The Paykit server returned an inconsistent payment total.",
                    );
                }
                if echoed_expires_at.timestamp() != expires_at.timestamp() {
                    tracing::error!(
                        order_id = %order.id,
                        "ALERT paykit phase 1 expires_at != the hold deadline"
                    );
                    prepared = Some(PreparedBind { invoice_id, target });
                    let _ = tx.rollback().await;
                    spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
                    return method_error(
                        ErrorCode::InvalidState,
                        "paykit_expiry_inconsistent",
                        "The Paykit server returned an inconsistent payment expiry.",
                    );
                }
                (
                    invoice_id,
                    Some(total_sats),
                    prepare_expires_at,
                    Some(expires_at),
                    Some(stack_id),
                    Some(endpoint),
                    Some(allocation_mode),
                    Some(derived_address_fingerprint),
                    target,
                )
            }
            Phase1::Legacy(PaykitPrepared::Upstream {
                invoice_id,
                total_sats,
                prepare_expires_at,
            }) => {
                let target = PaykitLifecycleTarget::Upstream {
                    creator: order.seller_pubky.clone(),
                };
                if total_sats != legacy_amount_sats || i64::try_from(total_sats).is_err() {
                    tracing::error!(order_id = %order.id, "ALERT upstream paykit changed requested total");
                    prepared = Some(PreparedBind { invoice_id, target });
                    let _ = tx.rollback().await;
                    spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
                    return method_error(
                        ErrorCode::InvalidState,
                        "paykit_total_inconsistent",
                        "The Paykit server returned an inconsistent payment total.",
                    );
                }
                (
                    invoice_id,
                    Some(total_sats),
                    prepare_expires_at,
                    None,
                    None,
                    None,
                    None,
                    None,
                    target,
                )
            }
        };
        prepared = Some(PreparedBind {
            invoice_id,
            target: target.clone(),
        });
        bind_reference = Some(reference.clone());
        if total_sats == Some(0) {
            tracing::error!(
                order_id = %order.id,
                "ALERT paykit phase 1 returned a zero total; refusing the bind"
            );
            let _ = tx.rollback().await;
            return method_error(
                ErrorCode::InvalidState,
                "paykit_total_inconsistent",
                "The Paykit server returned an inconsistent payment total.",
            );
        }

        // Upstream starts the immutable payment window at activation, not at
        // prepare. Its database atomically refuses activation at
        // `prepare_expires_at`, so the latest possible producer deadline is
        // prepare expiry + the full payment window. Fix the inventory hold to
        // that bound plus one explicit clock/reaper margin. Fork semantics stay
        // unchanged: its request already carries Marketplace's exact hold.
        let upstream_hold_expires_at = if matches!(target, PaykitLifecycleTarget::Upstream { .. }) {
            // Re-sample after the network call: handler-entry time would let a
            // slow prepare response hide an already exhausted producer TTL.
            let response_received_at = state.clock.now();
            let activation_cutoff = response_received_at
                .checked_add_signed(chrono::Duration::seconds(UPSTREAM_HOLD_CLOCK_SKEW_SECONDS));
            let maximum_prepare_expiry = state
                .config
                .paykit_max_prepare_ttl_seconds
                .checked_add(UPSTREAM_HOLD_CLOCK_SKEW_SECONDS)
                .and_then(chrono::Duration::try_seconds)
                .and_then(|ttl| response_received_at.checked_add_signed(ttl));
            let hold_extension_seconds =
                payment_window_seconds.checked_add(UPSTREAM_HOLD_CLOCK_SKEW_SECONDS);
            if activation_cutoff.is_none_or(|cutoff| prepare_expires_at <= cutoff)
                || maximum_prepare_expiry.is_none_or(|maximum| prepare_expires_at > maximum)
            {
                tracing::error!(
                    order_id = %order.id,
                    %prepare_expires_at,
                    max_prepare_ttl_seconds = state.config.paykit_max_prepare_ttl_seconds,
                    "ALERT upstream paykit returned a prepare deadline outside local bounds"
                );
                let _ = tx.rollback().await;
                spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
                return method_error(
                    ErrorCode::InvalidState,
                    "paykit_expiry_inconsistent",
                    "The Paykit server returned an inconsistent preparation expiry.",
                );
            }
            hold_extension_seconds
                .and_then(chrono::Duration::try_seconds)
                .and_then(|extension| prepare_expires_at.checked_add_signed(extension))
                .map(|hold| auction_hold_cap.map_or(hold, |cap| hold.min(cap)))
        } else {
            None
        };
        if matches!(target, PaykitLifecycleTarget::Upstream { .. })
            && upstream_hold_expires_at.is_none()
        {
            let _ = tx.rollback().await;
            spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
            return method_error(
                ErrorCode::InvalidState,
                "paykit_expiry_inconsistent",
                "The Paykit server returned an inconsistent preparation expiry.",
            );
        }

        // Persist the prepared invoice in the SAME transaction as the bind:
        // the stack identity and endpoint come from this call (never from
        // configuration read later), the total is the figure the buyer is
        // charged and shown, the persisted expiry is the LOCAL hold
        // deadline (verified equal to the echo above), never a
        // paykit-supplied timestamp, and the activation intent makes
        // phase 2 durable. Any failure below rolls the whole bind back; the
        // courtesy void after the error return is best-effort (paykit's
        // 15-minute reaper is the guarantee).
        let activation_payload = match &target {
            PaykitLifecycleTarget::Fork { endpoint, stack_id } => json!({
                "invoice_id": invoice_id,
                "order_id": order.id,
                "paykit_api": paykit.api().as_str(),
                "stack_id": stack_id,
                "stack_endpoint": endpoint,
                "total_sats": total_sats,
                "activation_attempt": 0,
            }),
            PaykitLifecycleTarget::Upstream { .. } => match &plan {
                RequestPlan::LegacySats => json!({
                    "invoice_id": invoice_id,
                    "order_id": order.id,
                    "paykit_api": paykit.api().as_str(),
                    "total_sats": total_sats,
                    "activation_attempt": 0,
                }),
                RequestPlan::Assets { terms, .. } => json!({
                    "invoice_id": invoice_id,
                    "order_id": order.id,
                    "paykit_api": paykit.api().as_str(),
                    "paykit_asset": terms.denomination.as_str(),
                    "paykit_amount_minor": terms.amount_minor,
                    "activation_attempt": 0,
                }),
            },
        };
        // Bitcoin pins only exist when Bitcoin is offered: a service quote
        // that no payment can settle on is not recorded.
        let quote_pin = if total_sats.is_some() {
            bitcoin_quote.as_ref()
        } else {
            None
        };
        let Ok(total_sats_i64) = total_sats.map(i64::try_from).transpose() else {
            tracing::error!(
                order_id = %order.id,
                "ALERT paykit prepared total_sats exceeds i64 storage bound"
            );
            let _ = tx.rollback().await;
            spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
            return method_error(
                ErrorCode::InvalidState,
                "paykit_total_inconsistent",
                "The Paykit server returned an inconsistent payment total.",
            );
        };
        let Ok(quoted_sats_i64) = quote_pin
            .and_then(|(quote, sats)| quote.as_ref().map(|_| *sats))
            .map(i64::try_from)
            .transpose()
        else {
            tracing::error!(
                order_id = %order.id,
                "ALERT paykit quote sats exceed i64 storage bound"
            );
            let _ = tx.rollback().await;
            spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
            return method_error(
                ErrorCode::InvalidState,
                "paykit_total_inconsistent",
                "The Paykit server returned an inconsistent payment total.",
            );
        };
        let assets_terms = match (&plan, offered_assets) {
            (RequestPlan::Assets { terms, .. }, Some(offered)) => {
                let Ok(amount_minor) = i64::try_from(terms.amount_minor) else {
                    tracing::error!(
                        order_id = %order.id,
                        "ALERT paykit multi-asset amount_minor exceeds i64 storage bound"
                    );
                    let _ = tx.rollback().await;
                    spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
                    return method_error(
                        ErrorCode::InvalidState,
                        "paykit_total_inconsistent",
                        "The Paykit server returned an inconsistent payment total.",
                    );
                };
                Some((
                    amount_minor,
                    offered
                        .assets()
                        .into_iter()
                        .map(|asset| asset.as_str().to_string())
                        .collect::<Vec<_>>(),
                    offered.to_json(),
                ))
            }
            _ => None,
        };
        let Ok(usd_conversion_cents_i64) = usd_conversion
            .as_ref()
            .map(|record| i64::try_from(record.cents))
            .transpose()
        else {
            tracing::error!(
                order_id = %order.id,
                "ALERT paykit usd_conversion cents exceed i64 storage bound"
            );
            let _ = tx.rollback().await;
            spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
            return method_error(
                ErrorCode::InvalidState,
                "paykit_total_inconsistent",
                "The Paykit server returned an inconsistent payment total.",
            );
        };
        // The payment is typed in the asset it is settled in: satoshis
        // when Bitcoin is offered (SAT/0), otherwise USDT0 millionths.
        // It is retyped to the rail that actually paid when it settles.
        // Merchandise terms stay in the dedicated merchandise columns.
        let (payable, payment_currency, payment_exponent) = match (total_sats, offered_assets) {
            (Some(sats), _) => (sats, "SAT", 0_i32),
            (None, Some(offered)) => (offered.usdt_units.unwrap_or_default(), "USDT", 6_i32),
            (None, None) => unreachable!("a request without a satoshi total is multi-asset"),
        };
        let Ok(payable_i64) = i64::try_from(payable) else {
            tracing::error!(
                order_id = %order.id,
                "ALERT paykit payable amount exceeds i64 storage bound"
            );
            let _ = tx.rollback().await;
            spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
            return method_error(
                ErrorCode::InvalidState,
                "paykit_total_inconsistent",
                "The Paykit server returned an inconsistent payment total.",
            );
        };
        let persisted = async {
            sqlx::query(
                "UPDATE orders SET paykit_invoice_id = $2, paykit_api = $19, paykit_stack_id = $3, \
                 paykit_stack_endpoint = $4, paykit_total_sats = $5, paykit_expires_at = $6, \
                 paykit_prepare_expires_at = $7, paykit_allocation_mode = $8, \
                 paykit_address_fingerprint = $9, paykit_activation_state = 'preparing', \
                 updated_at = $10, bitcoin_quote_rate = $11, bitcoin_quote_source = $12, \
                 bitcoin_quote_fetched_at = $13, bitcoin_quoted_sats = $14, \
                 bitcoin_quote_expires_at = $18, bitcoin_quote_currency = $15, \
                 bitcoin_quote_exponent = $16, bitcoin_quote_spread_bps = $17, \
                 hold_expires_at = COALESCE($20, hold_expires_at), \
                 paykit_payment_reference = $21, paykit_operation_id = $22, \
                 paykit_payment_window_seconds = $23, paykit_asset = $24, \
                 paykit_amount_minor = $25, paykit_accepted_assets = $26, \
                 paykit_payment_amounts = $27, usd_conversion_pair = $28, \
                 usd_conversion_source = $29, usd_conversion_usd_rate = $30, \
                 usd_conversion_currency_rate = $31, usd_conversion_fetched_at = $32, \
                 usd_conversion_cents = $33 \
                 WHERE id = $1",
            )
            .bind(order.id)
            .bind(invoice_id)
            .bind(&stack_id)
            .bind(&stack_endpoint)
            .bind(total_sats_i64)
            .bind(paykit_expires_at)
            .bind(prepare_expires_at)
            .bind(&allocation_mode)
            .bind(&address_fingerprint)
            .bind(now)
            .bind(
                quote_pin
                    .and_then(|(quote, _)| quote.as_ref())
                    .map(|(rate, _)| {
                        sqlx::types::BigDecimal::from_str(&rate.to_string_value())
                            .expect("FX rate is a valid decimal")
                    }),
            )
            .bind(
                quote_pin.and_then(|(quote, _)| {
                    quote
                        .as_ref()
                        .map(|_| state.config.fx_feed_provider.as_str())
                }),
            )
            .bind(
                quote_pin
                    .and_then(|(quote, _)| quote.as_ref().map(|(_, sample)| sample.fetched_at)),
            )
            .bind(quoted_sats_i64)
            .bind(
                quote_pin
                    .and_then(|(quote, _)| quote.as_ref())
                    .map(|_| order.currency.as_str()),
            )
            .bind(
                quote_pin
                    .and_then(|(quote, _)| quote.as_ref())
                    .map(|_| i16::try_from(order.exponent).expect("exponent fits i16")),
            )
            .bind(quote_pin.and_then(|(quote, _)| quote.as_ref()).map(|_| 0_i32))
            .bind(
                quote_pin
                    .and_then(|(quote, _)| quote.as_ref())
                    .map(|_| expires_at),
            )
            .bind(paykit.api().as_str())
            .bind(upstream_hold_expires_at)
            .bind(if paykit.api() == PaykitApi::Upstream {
                Some(reference.parse::<Uuid>().expect("upstream reference is UUID"))
            } else {
                None
            })
            .bind(if paykit.api() == PaykitApi::Upstream {
                Some(upstream_operation_id(reference, attempt))
            } else {
                None
            })
            .bind(if paykit.api() == PaykitApi::Upstream {
                Some(
                    i32::try_from(payment_window_seconds)
                        .expect("validated payment window fits i32"),
                )
            } else {
                None
            })
            .bind(if paykit.api() == PaykitApi::Upstream {
                Some(
                    match &plan {
                        RequestPlan::Assets { terms, .. } => terms.denomination,
                        RequestPlan::LegacySats => PaymentAsset::Btc,
                    }
                    .as_str(),
                )
            } else {
                None
            })
            .bind(assets_terms.as_ref().map(|(amount, _, _)| *amount))
            .bind(assets_terms.as_ref().map(|(_, accepted, _)| accepted.clone()))
            .bind(assets_terms.as_ref().map(|(_, _, amounts)| amounts.clone()))
            .bind(
                usd_conversion
                    .as_ref()
                    .map(|record| record.cross.pair.clone()),
            )
            .bind(
                usd_conversion
                    .as_ref()
                    .map(|_| state.config.fx_feed_provider.as_str()),
            )
            .bind(usd_conversion.as_ref().map(|record| {
                sqlx::types::BigDecimal::from_str(&record.cross.usd_rate.to_string_value())
                    .expect("FX rate is a valid decimal")
            }))
            .bind(usd_conversion.as_ref().map(|record| {
                sqlx::types::BigDecimal::from_str(&record.cross.currency_rate.to_string_value())
                    .expect("FX rate is a valid decimal")
            }))
            .bind(
                usd_conversion
                    .as_ref()
                    .map(|record| record.cross.fetched_at),
            )
            .bind(usd_conversion_cents_i64)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE payments SET amount_minor = $2, currency = $4, exponent = $5, \
                 updated_at = $3 WHERE id = $1",
            )
            .bind(payment.id)
            .bind(payable_i64)
            .bind(now)
            .bind(payment_currency)
            .bind(payment_exponent)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "INSERT INTO outbox (event_id, kind, payload, created_at) \
                 VALUES ($1, 'paykit.activate', $2, $3)",
            )
            .bind(event_id)
            .bind(activation_payload)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            Ok::<(), sqlx::Error>(())
        }
        .await;
        if let Err(error) = persisted {
            let _ = tx.rollback().await;
            spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
            return internal("paykit prepare persistence", &error);
        }
    }

    // The response reflects the persisted phase-1 pin.
    let updated_order: OrderRow = if prepared.is_some() {
        match fetch_order_for_update(&mut tx, order_id).await {
            Ok(Some(order)) => order,
            Ok(None) => {
                let _ = tx.rollback().await;
                spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
                return internal("order re-read", &"order vanished mid-bind");
            }
            Err(error) => {
                let _ = tx.rollback().await;
                spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
                return internal("order re-read", &error);
            }
        }
    } else {
        updated_order
    };
    let response = match order_response(&mut tx, &updated_order, &actor.0, json!({})).await {
        Ok(response) => response,
        Err(error) => {
            let _ = tx.rollback().await;
            spawn_courtesy_void(&payments, &prepared, "marketplace_bind_rolled_back");
            return internal("order projection", &error);
        }
    };
    let commit = tx.commit().await;
    #[cfg(feature = "test-faults")]
    let commit = match commit {
        Ok(()) => match test_faults::take_bind_commit_error(order.id) {
            Some(error) => Err(error),
            None => Ok(()),
        },
        Err(error) => Err(error),
    };
    match commit {
        Ok(()) => response,
        Err(error) => {
            // Phase 1 returned 200 but the commit call reported an error:
            // the outcome is ambiguous (PostgreSQL may have durably
            // committed before the connection dropped), so the courtesy
            // void fires only after the bind is confirmed absent.
            resolve_ambiguous_bind_commit(
                &state,
                &payments,
                &prepared,
                order.id,
                &bind_reference,
                &error,
            )
            .await;
            internal("payment method commit", &error)
        }
    }
}

/// Test-only fault hooks for the bind path. Compiled out in release
/// builds: the module exists only under the `test-faults` cargo feature,
/// which is enabled solely for integration tests (the crate's
/// dev-dependency on itself); without the feature the COMMIT result is
/// used untouched.
#[cfg(feature = "test-faults")]
pub mod test_faults {
    use std::sync::Mutex;

    /// The order whose next successful bind COMMIT is reported as failed.
    static ARMED_BIND_COMMIT: Mutex<Option<uuid::Uuid>> = Mutex::new(None);

    /// Arms a one-shot fault: the bind transaction for `order_id` still
    /// commits for real, but the bind path's `commit()` call site then
    /// observes an `Err`, driving the ambiguous-commit re-read through
    /// the real HTTP bind path.
    pub fn arm_bind_commit_error(order_id: uuid::Uuid) {
        *ARMED_BIND_COMMIT.lock().expect("fault hook mutex") = Some(order_id);
    }

    /// Consumes the fault armed for `order_id` (exactly once).
    pub(super) fn take_bind_commit_error(order_id: uuid::Uuid) -> Option<sqlx::Error> {
        let mut armed = ARMED_BIND_COMMIT.lock().expect("fault hook mutex");
        if *armed == Some(order_id) {
            *armed = None;
            Some(sqlx::Error::Io(std::io::Error::other(
                "injected ambiguous bind commit",
            )))
        } else {
            None
        }
    }
}

/// Resolves an ambiguous bind COMMIT (§B.11.4): `commit()` reported
/// `commit_error`, but PostgreSQL may still have durably committed (the
/// connection can drop after COMMIT reached the server). The bind is
/// re-read on a fresh connection; only a bind confirmed ABSENT gets the
/// courtesy void — a durable bind is carried forward by its
/// `paykit.activate` outbox row (voiding it would cancel a live bind), and
/// a failed re-read enqueues nothing and alerts, leaving the hold-expiry
/// path on `preparing` to settle the invoice against paykit's truth.
async fn resolve_ambiguous_bind_commit(
    state: &AppState,
    payments: &std::sync::Arc<PaymentsRuntime>,
    prepared: &Option<PreparedBind>,
    order_id: Uuid,
    bind_reference: &Option<String>,
    commit_error: &sqlx::Error,
) {
    let (Some(prepared), Some(reference)) = (prepared, bind_reference) else {
        return;
    };
    let invoice_id = prepared.invoice_id;
    // The reference names the attempt. `paykit_bind_attempt` is not
    // compared: a concurrent bind may reserve the next number after this
    // one committed.
    let bind_present = sqlx::query_scalar::<_, i64>(
        "SELECT 1::bigint FROM orders WHERE id = $1 AND paykit_request_reference = $2 \
         AND paykit_invoice_id = $3",
    )
    .bind(order_id)
    .bind(reference.as_str())
    .bind(invoice_id)
    .fetch_optional(&state.pool)
    .await;
    match bind_present {
        Ok(Some(_)) => {
            // The COMMIT reached the server: the bind and its activation
            // intent are durable, and the outbox row carries phase 2
            // forward.
            tracing::warn!(
                order_id = %order_id,
                invoice_id = %invoice_id,
                error = %commit_error,
                "bind commit reported an error but the bind is durable; \
                 the activation outbox carries it forward"
            );
        }
        Ok(None) => {
            // Confirmed absent: the transaction rolled back. One
            // best-effort void (paykit's 15-minute reaper is the guarantee).
            spawn_courtesy_void(
                payments,
                &Some(prepared.clone()),
                "marketplace_bind_rolled_back",
            );
        }
        Err(read_error) => {
            // Outcome unknown: enqueue nothing. If the bind is durable its
            // outbox row drives activation; if it is not, the prepared
            // invoice is unpublished and the reaper takes it.
            tracing::error!(
                order_id = %order_id,
                invoice_id = %invoice_id,
                commit_error = %commit_error,
                read_error = %read_error,
                "ALERT bind commit outcome is ambiguous and the re-read failed; \
                 leaving reconciliation to the hold-expiry path"
            );
        }
    }
}

/// Best-effort courtesy void after a phase-1 success whose local bind
/// transaction did not commit (§B.11.4 row 6). Fire-and-forget: the void
/// echoes the `stack_id` phase 1 returned and dials the endpoint the
/// phase-1 call used; paykit's 15-minute prepare reaper is the guarantee.
fn spawn_courtesy_void(
    payments: &std::sync::Arc<PaymentsRuntime>,
    prepared: &Option<PreparedBind>,
    reason: &'static str,
) {
    let Some(prepared) = prepared.clone() else {
        return;
    };
    let payments = payments.clone();
    tokio::spawn(async move {
        let Some(paykit) = payments.paykit.as_ref() else {
            return;
        };
        let outcome = paykit
            .void_payment_request(&prepared.target, prepared.invoice_id, reason)
            .await;
        match outcome {
            Ok(voided) => {
                tracing::info!(invoice_id = %prepared.invoice_id, state = %voided.state, "courtesy void delivered")
            }
            Err(error) => tracing::warn!(
                invoice_id = %prepared.invoice_id,
                error = ?error,
                "courtesy void failed; paykit's prepare reaper is the backstop"
            ),
        }
    });
}

/// Applies a verified/attested fiat payment: payment CAS
/// `awaiting_entitlement → confirmed` with the shared confirmation effects,
/// or `manual_review` when the order can no longer confirm. Idempotent for
/// already-advanced payments. A verified PayPal payment (`gateway`) is
/// settled in the same transaction under its payment lock: the payment id,
/// the receiver snapshot, and every held refund naming it
/// ([`paypal_refund::settle_verified_payment`]).
#[allow(clippy::too_many_arguments)]
async fn apply_fiat_paid(
    state: &AppState,
    actor: &str,
    order_id: Uuid,
    transaction_ref: Option<&str>,
    verified_by: &str,
    gateway: Option<&paypal_refund::GatewayPayment<'_>>,
    release_digital: bool,
    now: DateTime<Utc>,
) -> Result<Response, Response> {
    let mut tx = state
        .pool
        .begin()
        .await
        .map_err(|error| internal("fiat confirmation transaction", &error))?;
    if let Some(gateway) = gateway {
        paypal_refund::lock_paypal_payment(&mut tx, gateway.txn_id)
            .await
            .map_err(|error| internal("paypal payment lock", &error))?;
    }
    let payment = fetch_payment_for_order_update(&mut tx, order_id)
        .await
        .map_err(|error| internal("payment lookup", &error))?
        .ok_or_else(|| {
            method_error(
                ErrorCode::NotFound,
                "order_not_found",
                "The order was not found.",
            )
        })?;
    let order = fetch_order_for_update(&mut tx, order_id)
        .await
        .map_err(|error| internal("order lookup", &error))?
        .ok_or_else(|| {
            method_error(
                ErrorCode::NotFound,
                "order_not_found",
                "The order was not found.",
            )
        })?;
    // Money PayPal already reports refunded or reversed is not money the
    // seller holds: confirming it would pay an order nobody paid for. Read
    // under the payment lock, which a refund or reversal notification takes
    // before it records either.
    if verified_by == "seller"
        && order.receipt_id.is_none()
        && (order.external_refund.is_some() || order.payment_reversed_at.is_some())
    {
        let _ = tx.rollback().await;
        return Err(method_error(
            ErrorCode::InvalidState,
            "payment_taken_back",
            "PayPal reports this payment refunded or reversed, so it cannot be confirmed as received.",
        ));
    }
    // A verified payment whose auction hold has lapsed (already swept by
    // `expiry::expire_due_reservations`, expired-but-unswept, or crossing
    // `expires_at` under `reservations FOR UPDATE`) takes the same late-money
    // fork: materialize the overdue reservation once in canonical lock order,
    // then re-take the unit when free or name `refund_required` otherwise.
    let lapsed_auction_hold = payment.state == "awaiting_entitlement"
        && Box::pin(crate::bitcoin_review::materialize_lapsed_auction_hold(
            &mut tx,
            state.confirm_keys(),
            &order,
            || state.clock.now().max(now),
        ))
        .await
        .map_err(|failure| {
            internal(
                "auction hold check",
                &format!("{:?}", std::mem::discriminant(&failure)),
            )
        })?;
    let now = state.clock.now().max(now);
    if payment.state == "expired" || lapsed_auction_hold {
        let command_id = Uuid::new_v4();
        return Box::pin(apply_late_fiat_settlement(
            tx,
            state,
            actor,
            order_id,
            &payment,
            &order,
            transaction_ref,
            verified_by,
            gateway,
            release_digital,
            command_id,
            now,
        ))
        .await;
    }
    if payment.state != "awaiting_entitlement" {
        // Already confirmed (or under review): a duplicate verification has
        // no further effect beyond settling the gateway payment id.
        settle_gateway(&mut tx, state, order_id, gateway, now).await?;
        let response = order_response(&mut tx, &order, "", json!({ "verified": true }))
            .await
            .map_err(|error| internal("order projection", &error))?;
        tx.commit()
            .await
            .map_err(|error| internal("fiat confirmation commit", &error))?;
        return Ok(response);
    }
    record_fiat_provenance(&mut tx, order.id, transaction_ref, verified_by).await?;
    let command_id = Uuid::new_v4();
    // A digital order the seller can no longer deliver never takes a
    // receipt: the payment routes to a seller refund (§6 D3).
    let undeliverable = crate::handlers::digital_orders::unpinnable(&mut tx, &order)
        .await
        .map_err(|error| internal("digital pin check", &error))?;
    if undeliverable {
        let (_, refund_now) = match Box::pin(crate::bitcoin_review::refund_required(
            &mut tx,
            &payment,
            &order,
            "digital delivery unavailable at payment",
            command_id,
            actor,
            || state.clock.now(),
        ))
        .await
        {
            Ok(outcome) => outcome,
            Err(failure) => {
                let _ = tx.rollback().await;
                return Err(internal(
                    "digital refund route",
                    &format!("{:?}", std::mem::discriminant(&failure)),
                ));
            }
        };
        settle_gateway(&mut tx, state, order_id, gateway, refund_now).await?;
        let Some(order) = fetch_order_for_update(&mut tx, order_id)
            .await
            .map_err(|error| internal("digital refund order re-read", &error))?
        else {
            return Err(method_error(
                ErrorCode::NotFound,
                "order_not_found",
                "The order was not found.",
            ));
        };
        let response = order_response(&mut tx, &order, "", json!({ "verified": true }))
            .await
            .map_err(|error| internal("order projection", &error))?;
        tx.commit()
            .await
            .map_err(|error| internal("digital refund commit", &error))?;
        tracing::warn!(
            order_id = %order_id,
            "fiat payment verified for a digital order with no deliverable; refund required"
        );
        return Ok(response);
    }
    let order_for_refund = order.clone();
    match Box::pin(crate::handlers::payment::confirm_order(
        &mut tx,
        actor,
        command_id,
        &payment,
        order,
        state.confirm_keys(),
        now,
    ))
    .await
    .map_err(|error| internal("order confirmation", &error))?
    {
        Ok((confirmed_order, _receipt, _receipt_event_id, confirm_now)) => {
            let (revision,): (i64,) = sqlx::query_as(
                "UPDATE payments SET state = 'confirmed', revision = revision + 1, \
                 updated_at = $2 WHERE id = $1 RETURNING revision",
            )
            .bind(payment.id)
            .bind(confirm_now)
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| internal("payment confirmation", &error))?;
            let event_id = insert_event(
                &mut tx,
                command_id,
                &ids::payment_aggregate_id(payment.id),
                revision,
                actor,
                "payment.confirmed",
                confirm_now,
            )
            .await
            .map_err(|error| internal("payment confirmation event", &error))?;
            // A participant actor notifies the counterparty; a non-participant
            // actor (the PayPal gateway) notifies both sides, since neither
            // of them drove the confirmation.
            let recipients: Vec<&str> = if actor == confirmed_order.buyer_pubky {
                vec![&confirmed_order.seller_pubky]
            } else if actor == confirmed_order.seller_pubky {
                vec![&confirmed_order.buyer_pubky]
            } else {
                vec![&confirmed_order.buyer_pubky, &confirmed_order.seller_pubky]
            };
            for recipient in recipients {
                insert_notification_intent(
                    &mut tx,
                    event_id,
                    "payment_confirmed",
                    recipient,
                    actor,
                    &ids::order_aggregate_id(confirmed_order.id),
                    None,
                    confirm_now,
                )
                .await
                .map_err(|error| internal("payment confirmation notification", &error))?;
            }
            settle_gateway(&mut tx, state, order_id, gateway, confirm_now).await?;
            let confirmed_order = if release_digital {
                crate::handlers::digital_manual::release_with_confirmation(
                    &mut tx,
                    confirmed_order,
                    actor,
                    confirm_now,
                )
                .await
                .map_err(|error| internal("digital release", &error))?
            } else {
                confirmed_order
            };
            let response =
                order_response(&mut tx, &confirmed_order, "", json!({ "verified": true }))
                    .await
                    .map_err(|error| internal("order projection", &error))?;
            tx.commit()
                .await
                .map_err(|error| internal("fiat confirmation commit", &error))?;
            Ok(response)
        }
        Err(failure)
            if failure.reason() == Some(crate::handlers::payment::REASON_AUCTION_WINDOW_ENDED) =>
        {
            // Winning reservation crossed `expires_at` while waiting on
            // downstream inventory locks inside `confirm_order`: materialize
            // the lapse once and route through `apply_late_money` identically
            // to an already-swept reservation, keeping durable gateway facts.
            Box::pin(apply_late_fiat_settlement(
                tx,
                state,
                actor,
                order_id,
                &payment,
                &order_for_refund,
                transaction_ref,
                verified_by,
                gateway,
                release_digital,
                command_id,
                now,
            ))
            .await
        }
        Err(failure) => {
            // The money is real but the order can no longer confirm (e.g. an
            // annual cap refusal): roll back the confirmation attempt and
            // re-read fresh locked payment/order state before deciding how to
            // record the payment. Between rollback and lock acquisition, the
            // payment window may expire or a concurrent confirmation may win.
            tx.rollback()
                .await
                .map_err(|error| internal("fiat confirmation rollback", &error))?;
            tracing::warn!(
                order_id = %order_id,
                code = ?failure.code(),
                "verified fiat payment could not confirm the order; routing to manual review"
            );
            let mut tx = state
                .pool
                .begin()
                .await
                .map_err(|error| internal("manual review transaction", &error))?;
            if let Some(gateway) = gateway {
                paypal_refund::lock_paypal_payment(&mut tx, gateway.txn_id)
                    .await
                    .map_err(|error| internal("paypal payment lock", &error))?;
            }
            let payment = fetch_payment_for_order_update(&mut tx, order_id)
                .await
                .map_err(|error| internal("payment lookup", &error))?
                .ok_or_else(|| {
                    method_error(
                        ErrorCode::NotFound,
                        "order_not_found",
                        "The order was not found.",
                    )
                })?;
            let order = fetch_order_for_update(&mut tx, order_id)
                .await
                .map_err(|error| internal("order lookup", &error))?
                .ok_or_else(|| {
                    method_error(
                        ErrorCode::NotFound,
                        "order_not_found",
                        "The order was not found.",
                    )
                })?;
            if verified_by == "seller"
                && order.receipt_id.is_none()
                && (order.external_refund.is_some() || order.payment_reversed_at.is_some())
            {
                let _ = tx.rollback().await;
                return Err(method_error(
                    ErrorCode::InvalidState,
                    "payment_taken_back",
                    "PayPal reports this payment refunded or reversed, so it cannot be confirmed as received.",
                ));
            }
            let lapsed_auction_hold = payment.state == "awaiting_entitlement"
                && Box::pin(crate::bitcoin_review::materialize_lapsed_auction_hold(
                    &mut tx,
                    state.confirm_keys(),
                    &order,
                    || state.clock.now().max(now),
                ))
                .await
                .map_err(|error| {
                    internal(
                        "auction hold check",
                        &format!("{:?}", std::mem::discriminant(&error)),
                    )
                })?;
            let fallback_now = state.clock.now().max(now);
            if payment.state == "expired" || lapsed_auction_hold {
                return Box::pin(apply_late_fiat_settlement(
                    tx,
                    state,
                    actor,
                    order_id,
                    &payment,
                    &order,
                    transaction_ref,
                    verified_by,
                    gateway,
                    release_digital,
                    command_id,
                    fallback_now,
                ))
                .await;
            }
            if payment.state == "awaiting_entitlement" {
                let review_now = state.clock.now().max(fallback_now);
                let updated: Option<(i64,)> = sqlx::query_as(
                    "UPDATE payments SET state = 'manual_review', revision = revision + 1, \
                     manual_review_entered_at = $3, updated_at = $3 \
                     WHERE id = $1 AND state = $2 RETURNING revision",
                )
                .bind(payment.id)
                .bind("awaiting_entitlement")
                .bind(review_now)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|error| internal("manual review update", &error))?;
                if let Some((revision,)) = updated {
                    record_fiat_provenance(&mut tx, order_id, transaction_ref, verified_by).await?;
                    insert_event(
                        &mut tx,
                        command_id,
                        &ids::payment_aggregate_id(payment.id),
                        revision,
                        actor,
                        "payment.manual_review",
                        review_now,
                    )
                    .await
                    .map_err(|error| internal("manual review event", &error))?;
                }
                settle_gateway(&mut tx, state, order_id, gateway, review_now).await?;
            } else {
                // Already confirmed, under review, or resolved concurrently:
                // keep duplicate handling idempotent without overwriting
                // existing verification provenance (such as seller-attested).
                settle_gateway(&mut tx, state, order_id, gateway, fallback_now).await?;
            }
            let order = fetch_order_for_update(&mut tx, order_id)
                .await
                .map_err(|error| internal("manual review order re-read", &error))?
                .ok_or_else(|| {
                    method_error(
                        ErrorCode::NotFound,
                        "order_not_found",
                        "The order was not found.",
                    )
                })?;
            let response = order_response(&mut tx, &order, "", json!({ "verified": true }))
                .await
                .map_err(|error| internal("order projection", &error))?;
            tx.commit()
                .await
                .map_err(|error| internal("manual review commit", &error))?;
            Ok(response)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn apply_late_fiat_settlement(
    mut tx: Transaction<'_, Postgres>,
    state: &AppState,
    actor: &str,
    order_id: Uuid,
    payment: &PaymentRow,
    order: &OrderRow,
    transaction_ref: Option<&str>,
    verified_by: &str,
    gateway: Option<&paypal_refund::GatewayPayment<'_>>,
    release_digital: bool,
    command_id: Uuid,
    now: DateTime<Utc>,
) -> Result<Response, Response> {
    match Box::pin(apply_late_money(
        &mut tx,
        state.confirm_keys(),
        payment,
        order,
        false,
        false,
        command_id,
        actor,
        now,
    ))
    .await
    {
        Ok(outcome) => {
            let settled_at = outcome.processed_at();
            record_fiat_provenance(&mut tx, order_id, transaction_ref, verified_by).await?;
            settle_gateway(&mut tx, state, order_id, gateway, settled_at).await?;
            let Some(order) = fetch_order_for_update(&mut tx, order_id)
                .await
                .map_err(|error| internal("late fiat order re-read", &error))?
            else {
                return Err(method_error(
                    ErrorCode::NotFound,
                    "order_not_found",
                    "The order was not found.",
                ));
            };
            // A late order the confirmation paid releases like an on-time
            // one; any other outcome leaves nothing waiting for release.
            let order = if release_digital {
                crate::handlers::digital_manual::release_with_confirmation(
                    &mut tx, order, actor, settled_at,
                )
                .await
                .map_err(|error| internal("digital release", &error))?
            } else {
                order
            };
            let response = order_response(&mut tx, &order, "", json!({ "verified": true }))
                .await
                .map_err(|error| internal("order projection", &error))?;
            tx.commit()
                .await
                .map_err(|error| internal("late fiat commit", &error))?;
            tracing::warn!(
                order_id = %order_id,
                ?outcome,
                "applied late-money fork for fiat settlement after expiry"
            );
            Ok(response)
        }
        Err(ResolutionFailure::Internal(context, error)) => {
            let _ = tx.rollback().await;
            Err(internal(&context, &error))
        }
        Err(other) => {
            let _ = tx.rollback().await;
            Err(internal(
                "late fiat settlement",
                &format!("{:?}", std::mem::discriminant(&other)),
            ))
        }
    }
}

async fn record_fiat_provenance(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    transaction_ref: Option<&str>,
    verified_by: &str,
) -> Result<(), Response> {
    sqlx::query(
        "UPDATE orders SET \
         fiat_transaction_ref = COALESCE($2, fiat_transaction_ref), \
         fiat_verified_by = $3 \
         WHERE id = $1",
    )
    .bind(order_id)
    .bind(transaction_ref)
    .bind(verified_by)
    .execute(&mut **tx)
    .await
    .map_err(|error| internal("verification provenance update", &error))?;
    Ok(())
}

async fn settle_gateway(
    tx: &mut Transaction<'_, Postgres>,
    state: &AppState,
    order_id: Uuid,
    gateway: Option<&paypal_refund::GatewayPayment<'_>>,
    now: DateTime<Utc>,
) -> Result<(), Response> {
    let Some(gateway) = gateway else {
        return Ok(());
    };
    paypal_refund::settle_verified_payment(tx, state, order_id, gateway, now)
        .await
        .map_err(|error| internal("paypal payment settlement", &error))
}

/// Reads the order and payment without locks for the verification preamble.
async fn read_order_and_payment(
    state: &AppState,
    order_id: Uuid,
) -> Result<Option<(OrderRow, PaymentRow)>, sqlx::Error> {
    let order: Option<OrderRow> = sqlx::query_as(&format!(
        "SELECT {} FROM orders WHERE id = $1",
        crate::queries::ORDER_COLUMNS
    ))
    .bind(order_id)
    .fetch_optional(&state.pool)
    .await?;
    let Some(order) = order else {
        return Ok(None);
    };
    let payment: Option<PaymentRow> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE order_id = $1"
    ))
    .bind(order_id)
    .fetch_optional(&state.pool)
    .await?;
    Ok(payment.map(|payment| (order, payment)))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarkPaidBody {
    #[serde(default)]
    transaction_ref: Option<String>,
}

/// `POST /v0/orders/{id}/fiat/mark-paid` (buyer session): the buyer reports
/// an out-of-band PayPal payment. This never advances the payment — only the
/// seller's confirmation does.
pub async fn mark_fiat_paid(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(order_id): Path<Uuid>,
    body: Option<Json<MarkPaidBody>>,
) -> Response {
    if payments_runtime(&state).is_err() {
        return method_error(
            ErrorCode::UpstreamUnavailable,
            "payments_disabled",
            "Payment methods are not enabled on this deployment.",
        );
    }
    let transaction_ref = body.and_then(|body| body.0.transaction_ref);
    if let Some(reference) = &transaction_ref {
        if reference.is_empty()
            || reference.len() > 64
            || !reference.chars().all(|c| c.is_ascii_graphic())
        {
            return method_error(
                ErrorCode::InvalidCommand,
                "invalid_transaction_ref",
                "The transaction reference must be 1-64 printable ASCII characters.",
            );
        }
    }
    let now = state.clock.now();
    let mut tx = match state.pool.begin().await {
        Ok(tx) => tx,
        Err(error) => return internal("mark-paid transaction", &error),
    };
    let order = match fetch_order_for_update(&mut tx, order_id).await {
        Ok(Some(order)) => order,
        Ok(None) => {
            return method_error(
                ErrorCode::NotFound,
                "order_not_found",
                "The order was not found.",
            )
        }
        Err(error) => return internal("order lookup", &error),
    };
    if order.buyer_pubky != actor.0 {
        return method_error(
            ErrorCode::Unauthorized,
            "not_buyer",
            "Only the buyer may report a fiat payment.",
        );
    }
    if order.payment_method.as_deref() != Some("paypal") {
        return method_error(
            ErrorCode::InvalidState,
            "method_mismatch",
            "Payment reporting applies only to PayPal-bound orders.",
        );
    }
    if order.payment_reported_at.is_some() {
        // Idempotent duplicate report: the original timestamp is kept.
        return match order_response(&mut tx, &order, &actor.0, json!({})).await {
            Ok(response) => response,
            Err(error) => internal("order projection", &error),
        };
    }
    let updated_order: OrderRow = match sqlx::query_as(&format!(
        "UPDATE orders SET revision = revision + 1, payment_reported_at = $2, \
         fiat_transaction_ref = COALESCE($3, fiat_transaction_ref), updated_at = $2 \
         WHERE id = $1 RETURNING {}",
        crate::queries::ORDER_COLUMNS
    ))
    .bind(order.id)
    .bind(now)
    .bind(&transaction_ref)
    .fetch_one(&mut *tx)
    .await
    {
        Ok(order) => order,
        Err(error) => return internal("mark-paid update", &error),
    };
    let event_id = match insert_event(
        &mut tx,
        Uuid::new_v4(),
        &ids::order_aggregate_id(order.id),
        updated_order.revision,
        &actor.0,
        "order.fiat_payment_reported",
        now,
    )
    .await
    {
        Ok(event_id) => event_id,
        Err(error) => return internal("mark-paid event", &error),
    };
    if let Err(error) = insert_notification_intent(
        &mut tx,
        event_id,
        "fiat_payment_reported",
        &order.seller_pubky,
        &actor.0,
        &ids::order_aggregate_id(order.id),
        None,
        now,
    )
    .await
    {
        return internal("mark-paid notification", &error);
    }
    let response = match order_response(&mut tx, &updated_order, &actor.0, json!({})).await {
        Ok(response) => response,
        Err(error) => return internal("order projection", &error),
    };
    match tx.commit().await {
        Ok(()) => response,
        Err(error) => internal("mark-paid commit", &error),
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfirmReceivedBody {
    /// Also release the order's instant digital lines when they wait for the
    /// seller (`DIGITAL_RELEASE=seller`), as its own step in the same
    /// transaction.
    #[serde(default)]
    release_digital: Option<bool>,
}

/// `POST /v0/orders/{id}/fiat/confirm-received` (seller session): the seller
/// attests the PayPal payment arrived, which pays the order. This is the
/// deliberate `seller-attested` leg of PayPal verification.
pub async fn confirm_fiat_received(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(order_id): Path<Uuid>,
    body: axum::body::Bytes,
) -> Response {
    Box::pin(confirm_fiat_received_inner(state, actor, order_id, body)).await
}

async fn confirm_fiat_received_inner(
    state: AppState,
    actor: Actor,
    order_id: Uuid,
    body: axum::body::Bytes,
) -> Response {
    // The body is optional: clients that predate `release_digital` send none,
    // `{}` or `null`.
    let release_digital = match serde_json::from_slice::<Option<ConfirmReceivedBody>>(&body) {
        _ if body.iter().all(u8::is_ascii_whitespace) => false,
        Ok(body) => body.is_some_and(|body| body.release_digital == Some(true)),
        Err(_) => {
            return method_error(
                ErrorCode::InvalidCommand,
                "invalid_body",
                "The request body must be a JSON object with an optional release_digital.",
            )
        }
    };
    if payments_runtime(&state).is_err() {
        return method_error(
            ErrorCode::UpstreamUnavailable,
            "payments_disabled",
            "Payment methods are not enabled on this deployment.",
        );
    }
    let (order, _payment) = match read_order_and_payment(&state, order_id).await {
        Ok(Some(pair)) => pair,
        Ok(None) => {
            return method_error(
                ErrorCode::NotFound,
                "order_not_found",
                "The order was not found.",
            )
        }
        Err(error) => return internal("order lookup", &error),
    };
    if order.seller_pubky != actor.0 {
        return method_error(
            ErrorCode::Unauthorized,
            "not_seller",
            "Only the seller may confirm a received fiat payment.",
        );
    }
    if order.payment_method.as_deref() != Some("paypal") {
        return method_error(
            ErrorCode::InvalidState,
            "method_mismatch",
            "Receipt confirmation applies only to PayPal-bound orders.",
        );
    }
    match Box::pin(apply_fiat_paid(
        &state,
        &actor.0,
        order_id,
        None,
        "seller",
        None,
        release_digital,
        state.clock.now(),
    ))
    .await
    {
        Ok(response) | Err(response) => response,
    }
}

/// The actor recorded on events driven by a verified PayPal IPN: not a
/// participant pubky, so confirmation notifications fan out to both sides.
const PAYPAL_GATEWAY_ACTOR: &str = "paypal-ipn";

/// A verified, matching PayPal `Completed` notification for a seller-confirmed
/// order (`PAYMENT_CONFIRMATION=seller`). It never pays the order: the
/// seller's `confirm-received` does. In one transaction under the PayPal
/// payment lock, then the payment row, then the order row:
///
/// - the PayPal payment id, the receiver snapshot and any held refund naming
///   it settle exactly as for an automatic order, so refund and reversal
///   notifications keep matching;
/// - the first notification stamps `gateway_payment_seen_at`, records the
///   PayPal transaction id as the order's reference, and notifies the seller
///   (`paypal_payment_seen`);
/// - while the payment is still open, the hold is extended to the
///   seller-confirmation window so the buyer, who demonstrably paid, does not
///   lose the item to the short PayPal window. After that window the
///   ordinary expiry applies, and a later seller confirmation takes the late
///   path.
async fn record_gateway_payment_seen(
    state: &AppState,
    order_id: Uuid,
    transaction_ref: Option<&str>,
    gateway: Option<&paypal_refund::GatewayPayment<'_>>,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let mut tx = state.pool.begin().await?;
    if let Some(gateway) = gateway {
        paypal_refund::lock_paypal_payment(&mut tx, gateway.txn_id).await?;
    }
    let Some(payment) = fetch_payment_for_order_update(&mut tx, order_id).await? else {
        anyhow::bail!("paypal order {order_id} has no payment");
    };
    let Some(order) = fetch_order_for_update(&mut tx, order_id).await? else {
        anyhow::bail!("paypal order {order_id} is missing");
    };
    if let Some(gateway) = gateway {
        paypal_refund::settle_verified_payment(&mut tx, state, order_id, gateway, now).await?;
    }
    if order.gateway_payment_seen_at.is_none() {
        let deadline = now
            + chrono::Duration::seconds(crate::bitcoin_review::SELLER_CONFIRMATION_WINDOW_SECONDS);
        let open = payment.state == "awaiting_entitlement" && order.state == "pending_payment";
        let (revision,): (i64,) = sqlx::query_as(
            "UPDATE orders SET gateway_payment_seen_at = $2, \
             fiat_transaction_ref = COALESCE($3, fiat_transaction_ref), \
             hold_expires_at = CASE WHEN $4 AND stock_held AND auction_aggregate_id IS NULL \
                 THEN GREATEST(COALESCE(hold_expires_at, $5), $5) ELSE hold_expires_at END, \
             revision = revision + 1, updated_at = $2 \
             WHERE id = $1 RETURNING revision",
        )
        .bind(order_id)
        .bind(now)
        .bind(transaction_ref)
        .bind(open)
        .bind(deadline)
        .fetch_one(&mut *tx)
        .await?;
        if open {
            if let Some(auction_aggregate_id) = &order.auction_aggregate_id {
                let active: Option<(Uuid, DateTime<Utc>)> = if let Some(res_id) =
                    crate::handlers::auction_reservation_id(&mut *tx, order.id).await?
                {
                    sqlx::query_as(
                        "SELECT id, expires_at FROM reservations \
                             WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
                               AND status = 'active' FOR UPDATE",
                    )
                    .bind(res_id)
                    .bind(auction_aggregate_id)
                    .bind(&order.buyer_pubky)
                    .fetch_optional(&mut *tx)
                    .await?
                } else {
                    None
                };
                let post_lock_now = state.clock.now();
                if let Some((res_id, _)) = active.filter(|(_, end)| *end > post_lock_now) {
                    let post_lock_deadline = post_lock_now
                        + chrono::Duration::seconds(
                            crate::bitcoin_review::SELLER_CONFIRMATION_WINDOW_SECONDS,
                        );
                    sqlx::query(
                        "UPDATE reservations SET expires_at = GREATEST(expires_at, $2), \
                         updated_at = $3 WHERE id = $1 AND status = 'active'",
                    )
                    .bind(res_id)
                    .bind(post_lock_deadline)
                    .bind(post_lock_now)
                    .execute(&mut *tx)
                    .await?;
                }
            }
        }
        let event_id = insert_event(
            &mut tx,
            Uuid::new_v4(),
            &ids::order_aggregate_id(order_id),
            revision,
            PAYPAL_GATEWAY_ACTOR,
            "order.gateway_payment_seen",
            now,
        )
        .await?;
        if payment.state != "confirmed" {
            insert_notification_intent(
                &mut tx,
                event_id,
                "paypal_payment_seen",
                &order.seller_pubky,
                PAYPAL_GATEWAY_ACTOR,
                &ids::order_aggregate_id(order_id),
                None,
                now,
            )
            .await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

/// Parses a decimal money string (`"147.96"`) into minor units under the
/// order's exponent, strictly: the fraction must carry exactly the
/// exponent's digits (PayPal always sends the currency's full precision).
fn parse_gateway_amount_minor(value: &str, exponent: i32) -> Option<i64> {
    let exponent = usize::try_from(exponent).ok()?;
    let (whole, fraction) = match value.split_once('.') {
        Some((whole, fraction)) => (whole, fraction),
        None => (value, ""),
    };
    if whole.is_empty() || !whole.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    if fraction.len() != exponent || !fraction.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let scale = 10_i64.checked_pow(exponent as u32)?;
    let whole: i64 = whole.parse().ok()?;
    let fraction: i64 = if fraction.is_empty() {
        0
    } else {
        fraction.parse().ok()?
    };
    whole.checked_mul(scale)?.checked_add(fraction)
}

/// `POST /v0/paypal/ipn` (public, unauthenticated): PayPal's Instant
/// Payment Notification callback for seller-direct `_xclick` payments.
///
/// Authenticity is established by the postback (the exact body is echoed to
/// PayPal and only `VERIFIED` proceeds); authorization is established by
/// matching the notification against server-held facts — the receiver must
/// be the seller's configured PayPal email and the amount and currency must
/// equal the order total exactly. Anything that doesn't match is dropped
/// with a 200 (PayPal retries non-2xx; a mismatch will never become valid).
/// Transient failures answer 5xx so PayPal retries. `Refunded`,
/// `Reversed`, and `Canceled_Reversal` notifications are never dropped
/// (`paypal_refund`, docs/paypal-refund-ipn.md).
pub async fn paypal_ipn(State(state): State<AppState>, body: String) -> Response {
    Box::pin(paypal_ipn_inner(state, body)).await
}

async fn paypal_ipn_inner(state: AppState, body: String) -> Response {
    // An unclaimed single-seller store has no orders and must not verify or
    // persist unmatched refund IPNs (`gateway_refund_inbox`) before claim.
    match state.store.refresh(&state.pool, false).await {
        Ok(crate::store_seller::Active::Unclaimed) => {
            tracing::warn!("paypal ipn refused: store is unclaimed");
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        Ok(_) => {}
        Err(error) => return internal("ipn store state read", &error),
    }
    let Ok(payments) = payments_runtime(&state) else {
        tracing::warn!("paypal ipn received while payment methods are disabled");
        return StatusCode::OK.into_response();
    };
    match payments.paypal_ipn.verify(&body).await {
        crate::payments::IpnVerdict::Verified => {}
        crate::payments::IpnVerdict::Invalid => {
            tracing::warn!("paypal ipn failed postback validation; dropped");
            return StatusCode::OK.into_response();
        }
        crate::payments::IpnVerdict::Unavailable => {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    }
    let fields: std::collections::HashMap<String, String> =
        url::form_urlencoded::parse(body.as_bytes())
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
    let field = |name: &str| fields.get(name).map(String::as_str).unwrap_or_default();

    let payment_status = field("payment_status");
    match payment_status {
        "Completed" => {}
        "Refunded" | "Reversed" | "Canceled_Reversal" => {
            return Box::pin(paypal_refund::apply_refund_ipn(&state, &fields)).await
        }
        _ => {
            // Pending, Denied, Voided etc.: retained in the logs, never a
            // confirmation or a refund.
            tracing::info!(
                payment_status,
                "paypal ipn ignored: not a completed payment or a refund"
            );
            return StatusCode::OK.into_response();
        }
    }
    let Ok(order_id) = field("custom").parse::<Uuid>() else {
        tracing::warn!("paypal ipn dropped: custom field is not an order id");
        return StatusCode::OK.into_response();
    };
    let Some((order, _payment)) = (match read_order_and_payment(&state, order_id).await {
        Ok(pair) => pair,
        Err(error) => return internal("ipn order lookup", &error),
    }) else {
        tracing::warn!(%order_id, "paypal ipn dropped: order not found");
        return StatusCode::OK.into_response();
    };
    if order.payment_method.as_deref() != Some("paypal") {
        tracing::warn!(%order_id, "paypal ipn dropped: order is not paypal-bound");
        return StatusCode::OK.into_response();
    }
    let config = match load_config(&state.pool, &order.seller_pubky).await {
        Ok(config) => config,
        Err(error) => return internal("ipn payment config read", &error),
    };
    let Some(merchant_email) = config.and_then(|config| config.paypal_merchant_email) else {
        tracing::warn!(%order_id, "paypal ipn dropped: seller has no paypal email configured");
        return StatusCode::OK.into_response();
    };
    if !paypal_refund::paid_to_merchant(&fields, &merchant_email) {
        tracing::warn!(%order_id, "paypal ipn dropped: receiver is not the configured seller");
        return StatusCode::OK.into_response();
    }
    if field("mc_currency") != order.currency {
        tracing::warn!(%order_id, "paypal ipn dropped: currency mismatch");
        return StatusCode::OK.into_response();
    }
    if parse_gateway_amount_minor(field("mc_gross"), order.exponent) != Some(order.total_minor) {
        tracing::warn!(%order_id, "paypal ipn dropped: amount mismatch");
        return StatusCode::OK.into_response();
    }
    let txn_id = field("txn_id");
    let transaction_ref = (!txn_id.is_empty() && txn_id.len() <= 64).then_some(txn_id);
    // Payment id, receiver snapshot, confirmation, and any held refunds
    // naming this payment settle in one transaction under the payment lock.
    let gateway = paypal_refund::paypal_transaction_id(txn_id)
        .map(|txn_id| paypal_refund::GatewayPayment::from_fields(txn_id, &merchant_email, &fields));
    if order.payment_confirmation.as_deref() == Some("seller") {
        return match Box::pin(record_gateway_payment_seen(
            &state,
            order_id,
            transaction_ref,
            gateway.as_ref(),
            state.clock.now(),
        ))
        .await
        {
            Ok(()) => StatusCode::OK.into_response(),
            Err(error) => {
                tracing::error!(%order_id, error = %error, "paypal ipn seller hint failed");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        };
    }
    let confirmed = match Box::pin(apply_fiat_paid(
        &state,
        PAYPAL_GATEWAY_ACTOR,
        order_id,
        transaction_ref,
        "gateway",
        gateway.as_ref(),
        false,
        state.clock.now(),
    ))
    .await
    {
        Ok(response) | Err(response) => response,
    };
    // PayPal only needs the status: 2xx acknowledges, 5xx retries.
    if confirmed.status().is_server_error() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    StatusCode::OK.into_response()
}

#[cfg(test)]
mod paypal_amount_tests {
    use super::paypal_amount;

    #[test]
    fn two_decimal_currencies_carry_exactly_two_fraction_digits() {
        assert_eq!(paypal_amount(13_700, 2), "137.00");
        assert_eq!(paypal_amount(13_705, 2), "137.05");
        assert_eq!(paypal_amount(5, 2), "0.05");
        assert_eq!(paypal_amount(100, 2), "1.00");
        assert_eq!(paypal_amount(0, 2), "0.00");
    }

    #[test]
    fn a_zero_exponent_currency_has_no_decimal_point() {
        // PayPal refuses fractional yen; `1000.0` is not `1000`.
        assert_eq!(paypal_amount(13_700, 0), "13700");
        assert_eq!(paypal_amount(1, 0), "1");
        assert_eq!(paypal_amount(0, 0), "0");
    }

    #[test]
    fn higher_exponents_pad_their_fraction() {
        assert_eq!(paypal_amount(1_234, 3), "1.234");
        assert_eq!(paypal_amount(7, 3), "0.007");
        assert_eq!(paypal_amount(12_345, 4), "1.2345");
    }
}

#[cfg(test)]
mod paypal_return_tests {
    use super::paypal_return_url;

    #[test]
    fn the_return_link_keeps_the_apps_mount_path() {
        assert_eq!(
            paypal_return_url("https://shop.pubky.app"),
            "https://shop.pubky.app/marketplace/orders"
        );
        assert_eq!(
            paypal_return_url("https://pubky.app/shop"),
            "https://pubky.app/shop/marketplace/orders"
        );
        assert_eq!(
            paypal_return_url("https://staging.pubky.app/shop/"),
            "https://staging.pubky.app/shop/marketplace/orders"
        );
    }
}

#[cfg(test)]
mod usdt_bind_tests {
    use super::*;

    #[test]
    fn a_usdt_bind_is_logged_with_the_first_missing_deployment_prerequisite() {
        let btc_only = MarketplaceAssets::BTC_ONLY;
        let btc_and_usdt = MarketplaceAssets::parse(Some("BTC,USDT"), PaykitApi::Upstream)
            .expect("upstream lists USDT");
        for api in [None, Some(PaykitApi::Fork)] {
            assert_eq!(
                usdt_unavailable_cause(api, btc_only),
                UsdtUnavailableCause::PaykitNotUpstream
            );
            assert_eq!(
                usdt_unavailable_cause(api, btc_and_usdt),
                UsdtUnavailableCause::PaykitNotUpstream
            );
        }
        assert_eq!(
            usdt_unavailable_cause(Some(PaykitApi::Upstream), btc_only),
            UsdtUnavailableCause::AssetNotAdvertised
        );
        assert_eq!(
            usdt_unavailable_cause(Some(PaykitApi::Upstream), btc_and_usdt),
            UsdtUnavailableCause::BindThroughPaykit
        );
    }
}

#[cfg(test)]
mod single_paykit_bind_tests {
    use super::*;

    fn usd_plan(guard_sats: Option<u64>, parity_cents: Option<i64>) -> RequestPlan {
        RequestPlan::assets(
            PaymentAsset::Usd,
            13_700,
            None,
            guard_sats,
            parity_cents.map(|cents| UsdtCheck::Parity { cents }),
        )
    }

    fn offered(btc_sats: Option<u64>, usdt_units: Option<u64>) -> OfferedAssets {
        OfferedAssets {
            btc_sats,
            usdt_units,
        }
    }

    #[test]
    fn the_paykit_method_is_always_known_and_usdt_only_with_the_flag() {
        assert_eq!(BindMethod::parse("paykit", false), Some(BindMethod::Paykit));
        assert_eq!(BindMethod::parse("paykit", true), Some(BindMethod::Paykit));
        assert_eq!(
            BindMethod::parse("bitcoin", false),
            Some(BindMethod::Bitcoin)
        );
        assert_eq!(BindMethod::parse("paypal", false), Some(BindMethod::Paypal));
        assert_eq!(BindMethod::parse("usdt", false), None);
        assert_eq!(BindMethod::parse("usdt", true), Some(BindMethod::Usdt));
        for unknown in ["", "Paykit", "PAYKIT", "lightning", "stripe"] {
            assert_eq!(BindMethod::parse(unknown, true), None, "{unknown:?}");
        }
        assert!(BindMethod::Paykit.is_paykit() && BindMethod::Bitcoin.is_paykit());
        assert!(!BindMethod::Usdt.is_paykit() && !BindMethod::Paypal.is_paykit());
    }

    #[test]
    fn a_legacy_request_accepts_any_offer() {
        assert_eq!(
            RequestPlan::LegacySats.check_offer(offered(Some(1), Some(1))),
            Ok(())
        );
    }

    #[test]
    fn a_usd_offer_needs_usdt_at_exact_parity() {
        let plan = usd_plan(None, Some(13_700));
        assert_eq!(plan.check_offer(offered(None, Some(137_000_000))), Ok(()));
        for wrong in [137_000_001, 136_999_999, 1, 1_370_000_000] {
            assert_eq!(
                plan.check_offer(offered(None, Some(wrong))),
                Err(OfferRefusal::Inconsistent),
                "{wrong}"
            );
        }
        // USDT that was never wanted is never accepted.
        assert_eq!(
            usd_plan(None, None).check_offer(offered(None, Some(137_000_000))),
            Err(OfferRefusal::Inconsistent)
        );
    }

    #[test]
    fn a_usd_offers_bitcoin_must_sit_inside_the_service_quote_guard() {
        let quote = 17_747;
        let plan = usd_plan(Some(quote), None);
        for fixed in [quote, quote + 887, quote - 887] {
            assert_eq!(
                plan.check_offer(offered(Some(fixed), None)),
                Ok(()),
                "{fixed}"
            );
        }
        for fixed in [quote + 889, quote - 889, 2 * quote] {
            assert_eq!(
                plan.check_offer(offered(Some(fixed), None)),
                Err(OfferRefusal::Fx(crate::fx::FxError::DeviationExceeded)),
                "{fixed}"
            );
        }
        assert_eq!(
            usd_plan(Some(500), None).check_offer(offered(Some(500), None)),
            Ok(())
        );
        assert_eq!(
            usd_plan(Some(250_000_000), None).check_offer(offered(Some(250_000_000), None)),
            Ok(())
        );
        assert_eq!(
            usd_plan(Some(900), None).check_offer(offered(Some(0), None)),
            Err(OfferRefusal::Fx(crate::fx::FxError::BelowMinimum))
        );
        // No quote to guard against: Bitcoin is never accepted.
        assert_eq!(
            usd_plan(None, None).check_offer(offered(Some(quote), None)),
            Err(OfferRefusal::Inconsistent)
        );
        // Both assets offered: each is checked.
        let both = usd_plan(Some(quote), Some(13_700));
        assert_eq!(
            both.check_offer(offered(Some(quote), Some(137_000_000))),
            Ok(())
        );
        assert_eq!(
            both.check_offer(offered(Some(quote), Some(137_000_001))),
            Err(OfferRefusal::Inconsistent)
        );
    }

    #[test]
    fn a_bitcoin_denominated_offer_is_exactly_the_amount_sent() {
        let plan = RequestPlan::assets(
            PaymentAsset::Btc,
            50_000,
            Some(vec![AcceptedAsset::Btc]),
            None,
            None,
        );
        assert_eq!(plan.check_offer(offered(Some(50_000), None)), Ok(()));
        for wrong in [
            offered(Some(50_001), None),
            offered(Some(50_000), Some(1)),
            offered(None, Some(1)),
        ] {
            assert_eq!(plan.check_offer(wrong), Err(OfferRefusal::Inconsistent));
        }
    }

    #[test]
    fn a_bitcoin_denominated_usdt_amount_must_match_the_service_rate() {
        let rate = crate::fx::Decimal::parse("81000").expect("rate");
        let plan = RequestPlan::assets(
            PaymentAsset::Btc,
            50_000,
            None,
            None,
            Some(UsdtCheck::Rate { sats: 50_000, rate }),
        );
        // 50,000 sats at 81,000 USD per BTC is 40.5 USDT0.
        assert_eq!(
            plan.check_offer(offered(Some(50_000), Some(40_500_000))),
            Ok(())
        );
        assert_eq!(plan.check_offer(offered(None, Some(40_500_000))), Ok(()));
        assert_eq!(
            plan.check_offer(offered(Some(50_000), Some(20_000_000))),
            Err(OfferRefusal::Fx(crate::fx::FxError::DeviationExceeded))
        );
        assert_eq!(
            plan.check_offer(offered(Some(50_001), Some(40_500_000))),
            Err(OfferRefusal::Inconsistent),
            "the Bitcoin amount is still exactly the price"
        );
        // A USDT amount exceeding i64::MAX fails closed with Overflow instead
        // of panicking during payment persistence.
        let large_sats = i64::MAX as u64 / 2;
        let large_rate = crate::fx::Decimal::parse("200").expect("rate");
        let large_plan = RequestPlan::assets(
            PaymentAsset::Btc,
            large_sats,
            Some(vec![AcceptedAsset::Usdt]),
            None,
            Some(UsdtCheck::Rate {
                sats: large_sats,
                rate: large_rate,
            }),
        );
        assert_eq!(
            large_plan.check_offer(offered(None, Some(i64::MAX as u64 + 1))),
            Err(OfferRefusal::Fx(crate::fx::FxError::Overflow))
        );
    }

    #[test]
    fn fork_phase1_total_rejects_i64_and_u64_nonce_overflow() {
        assert_eq!(
            validate_fork_phase1_total(50_000, 437, 50_437),
            Some(50_437)
        );
        assert_eq!(
            validate_fork_phase1_total(i64::MAX as u64, 0, i64::MAX as u64),
            Some(i64::MAX)
        );
        assert_eq!(
            validate_fork_phase1_total(i64::MAX as u64, 437, i64::MAX as u64 + 437),
            None,
            "i64::MAX + 437 must fail closed instead of panicking on i64 conversion"
        );
        assert_eq!(
            validate_fork_phase1_total(1_000, u64::MAX, 1_000_u64.wrapping_add(u64::MAX)),
            None,
            "u64-overflowing nonce_sats must fail closed"
        );
    }
}

#[cfg(test)]
mod upstream_auction_window_tests {
    use super::*;

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + seconds, 0).expect("timestamp")
    }

    #[test]
    fn the_window_and_the_shown_deadline_end_inside_the_reservation() {
        let reservation = at(1_200);
        let window = upstream_auction_window(reservation, at(0)).expect("room to pay");
        assert_eq!(
            window.max_payment_window_seconds,
            1_200 - 2 * UPSTREAM_HOLD_CLOCK_SKEW_SECONDS - AUCTION_ACTIVATION_SLACK_SECONDS
        );
        assert_eq!(
            window.hold_deadline,
            reservation - chrono::Duration::seconds(UPSTREAM_HOLD_CLOCK_SKEW_SECONDS)
        );
        assert!(upstream_auction_window_fits(
            reservation,
            at(0),
            window.max_payment_window_seconds
        ));
        assert!(upstream_auction_window_fits(
            reservation,
            at(AUCTION_ACTIVATION_SLACK_SECONDS),
            window.max_payment_window_seconds
        ));
        assert!(!upstream_auction_window_fits(
            reservation,
            at(AUCTION_ACTIVATION_SLACK_SECONDS + 1),
            window.max_payment_window_seconds
        ));
    }

    #[test]
    fn a_reservation_with_less_than_the_minimum_window_left_offers_none() {
        let shortest = AUCTION_MIN_PAYMENT_WINDOW_SECONDS
            + 2 * UPSTREAM_HOLD_CLOCK_SKEW_SECONDS
            + AUCTION_ACTIVATION_SLACK_SECONDS;
        assert!(upstream_auction_window(at(shortest), at(0)).is_some());
        assert!(upstream_auction_window(at(shortest - 1), at(0)).is_none());
        assert!(upstream_auction_window(at(-10), at(0)).is_none());
    }
}
