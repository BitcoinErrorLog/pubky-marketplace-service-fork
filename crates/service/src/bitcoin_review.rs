//! `shared_manual` checkout: seller confirmation and Paykit manual-review
//! resolution (design §B.8.8/§B.9 r13).
//!
//! The rail never auto-pays a `shared_manual` order: a non-late matching
//! Paykit observation enters `orders.paykit_request_state =
//! 'awaiting_seller_confirmation'` (the poller in `workers.rs` writes that),
//! extending the inventory hold to a bounded 24-hour seller-confirmation
//! window. Status polling keeps refreshing facts and can never transition
//! the order to `paid`. Three exits exist, each decided by one CAS with
//! every side effect in the same transaction:
//!
//! - **Seller confirm** (`POST /v0/orders/{id}/confirm-bitcoin-payment`):
//!   the listing seller — and only the listing seller, authorised BEFORE
//!   any idempotency lookup — attests the payment. The audit facts
//!   (`confirmed_txid`, `confirmed_amount_sats`, the frozen observation)
//!   derive from the stored Paykit observation, never the body;
//!   `confirmation_basis` is `seller_attestation` for a tap and
//!   `seller_wallet_receipt` when the seller's wallet Receipt confirmed
//!   (`workers.rs`), never a body field.
//! - **The 24-hour seller-window reaper**: CAS `awaiting_seller_confirmation
//!   -> confirmed` on the order plus `manual_review` on the payment, hold
//!   PRESERVED, starting the two-business-day SLA and the seven-day clock.
//! - **Seller resolve / the seven-day inactivity reaper**: one shared CAS
//!   (`state = 'manual_review' AND resolution_outcome IS NULL`) applies
//!   `paid` / `refunded` / `abandoned` with the frozen entry×outcome
//!   inventory matrix. The reaper is the same abandoned branch with
//!   `resolution_basis = 'seller_unresponsive'`; a later seller resolve
//!   gets 409.
//!
//! Every terminal outcome writes exactly one audit row, one event, and one
//! stack-AND-endpoint pinned `paykit.resolve` outbox row (delivery lives in
//! `resolve_delivery.rs`). No network call happens inside any local state
//! transaction. Nothing here can un-pay an order: there is no reverse edge.

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use chrono::{DateTime, Datelike, Utc, Weekday};
use marketplace_domain::{ids, ErrorCode};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::auth::Actor;
use crate::clock::format_timestamp;
use crate::contracts::ReviewReason;
use crate::executor::insert_event;
use crate::handlers::holds::{release_lines, HeldQuantity};
use crate::handlers::{
    fetch_listing, fetch_order_for_update, insert_bitcoin_manual_review_intent,
    insert_notification_intent, seller_order_json_with_reviews, BitcoinReviewNotice,
};
use crate::model::{seller_observation, OrderRow, PaymentRow};
use crate::payments::PaykitObservation;
use crate::queries::{ORDER_COLUMNS, PAYMENT_COLUMNS};
use crate::refund_destination::{self, is_transaction_hash, is_usdt_order, RefundUnit};
use crate::workers::SYSTEM_ACTOR;
use crate::AppState;

/// The bounded seller-confirmation window armed on entry to
/// `awaiting_seller_confirmation` (D6): aligned with §B.9's 24-hour
/// observation tail so an operator reasons about one number.
pub const SELLER_CONFIRMATION_WINDOW_SECONDS: i64 = 24 * 3600;
/// The inactivity bound after `manual_review` entry: at seven days the
/// reaper records `abandoned` with `resolution_basis='seller_unresponsive'`.
pub const MANUAL_REVIEW_INACTIVITY_DAYS: i64 = 7;
/// The seller-response SLA from `manual_review` entry: breach alerts (it
/// never transitions anything).
pub const SELLER_RESPONSE_SLA_BUSINESS_DAYS: i64 = 2;
/// The hard delivery bound on every `paykit.resolve` outbox row (§B.8.8):
/// one hour from row creation, regardless of response class.
pub const RESOLVE_DELIVERY_DEADLINE_SECONDS: i64 = 3600;

const RESOLUTION_OUTCOMES: [&str; 3] = ["paid", "refunded", "abandoned"];

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

/// Machine-readable failure in the standard envelope, with a `reason`
/// sub-code the client can branch on. Static copy only — nothing about the
/// order, the observation, or any server value is interpolated.
fn review_error(code: ErrorCode, reason: ReviewReason, message: &str) -> Response {
    (
        StatusCode::from_u16(code.http_status()).expect("error codes map to valid statuses"),
        Json(json!({
            "ok": false,
            "error": { "code": code, "message": message, "reason": reason.as_str() },
        })),
    )
        .into_response()
}

const fn review_reason(reason: ReviewReason) -> ReviewReason {
    reason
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

/// The observation document persisted on `orders.paykit_observation`: the
/// facts paykit-server reported, refreshed by the status-only poll and
/// frozen into audit records at confirmation/resolution. Never a
/// transition input.
pub fn observation_json(
    state: &str,
    amount_matched: bool,
    observation: &PaykitObservation,
    now: DateTime<Utc>,
    disappeared: bool,
) -> Value {
    let mut document = json!({
        "state": state,
        "observed_sats": observation.observed_sats,
        "confirmations": observation.confirmations,
        "amount_matched": amount_matched,
        "txid": observation.txid,
        "observed_at": format_timestamp(now),
        "disappeared": disappeared,
    });
    // Only a USDT leg names its rail and amount, so every Bitcoin
    // observation document stays byte for byte what it was.
    if let Some(asset) = observation.asset {
        document["asset"] = json!(asset);
        document["observed_units"] = json!(observation.observed_units);
    }
    document
}

/// Adds `days` business days (Mon–Fri) to `start`: the two-business-day
/// seller-response SLA is measured in business days, not wall-clock days,
/// so a Friday routing gives the seller until Tuesday.
pub fn add_business_days(start: DateTime<Utc>, days: i64) -> DateTime<Utc> {
    let mut current = start;
    let mut remaining = days;
    while remaining > 0 {
        current += chrono::Duration::days(1);
        if !matches!(current.weekday(), Weekday::Sat | Weekday::Sun) {
            remaining -= 1;
        }
    }
    current
}

// ---------------------------------------------------------------------------
// §C.16 drain predicates (conditions 6 and 7)
// ---------------------------------------------------------------------------

/// §C.16 condition 7, the exact empty-set predicate: no order pinned to
/// this stack can still create a resolution row. Window elapsing does NOT
/// clear it — only seller resolution or the seven-day reaper does.
pub async fn condition_seven_clear(pool: &PgPool, old_stack_id: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT NOT EXISTS (\
             SELECT 1 FROM orders o LEFT JOIN payments p ON p.order_id = o.id \
             WHERE o.paykit_stack_id = $1 \
             AND (o.paykit_request_state = 'awaiting_seller_confirmation' \
                  OR p.state = 'manual_review'))",
    )
    .bind(old_stack_id)
    .fetch_one(pool)
    .await
}

/// §C.16 condition 6: every `paykit.resolve` row for this stack is
/// `delivered`, or `terminal_unresolved` WITH an operator acknowledgement.
/// Returns the number of rows still blocking the drain.
pub async fn condition_six_blocking_rows(
    pool: &PgPool,
    old_stack_id: &str,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_resolve_outbox \
         WHERE stack_id = $1 \
         AND (delivery_state = 'queued' \
              OR (delivery_state = 'terminal_unresolved' AND acknowledged_at IS NULL))",
    )
    .bind(old_stack_id)
    .fetch_one(pool)
    .await
}

// ---------------------------------------------------------------------------
// Authorization: session pubky -> order -> listing -> seller pubky
// ---------------------------------------------------------------------------

/// Resolves the order's listing seller for the peer endpoints. The session
/// pubky is the authority; the seller identity comes from the order's OWN
/// listing record, never from the request body.
async fn listing_seller_for_order(
    pool: &PgPool,
    order_id: Uuid,
) -> Result<Option<(OrderRow, String)>, sqlx::Error> {
    let order: Option<OrderRow> =
        sqlx::query_as(&format!("SELECT {ORDER_COLUMNS} FROM orders WHERE id = $1"))
            .bind(order_id)
            .fetch_optional(pool)
            .await?;
    let Some(order) = order else {
        return Ok(None);
    };
    let Some(aggregate_id) = order
        .lines
        .as_array()
        .and_then(|lines| lines.first())
        .and_then(|line| line["listing_aggregate_id"].as_str())
    else {
        return Ok(None);
    };
    let mut tx = pool.begin().await?;
    let listing = fetch_listing(&mut tx, aggregate_id).await?;
    tx.commit().await?;
    Ok(listing.map(|listing| (order, listing.seller_pubky)))
}

fn not_order_seller() -> Response {
    review_error(
        ErrorCode::Unauthorized,
        review_reason(ReviewReason::NotOrderSeller),
        "Only the seller of this order's listing may perform this action.",
    )
}

/// The stored seller-confirmation record read by the idempotency lookup.
type StoredConfirmation = (
    chrono::DateTime<Utc>,
    Option<String>,
    Option<i64>,
    Option<String>,
    Value,
    String,
);

fn order_not_found() -> Response {
    review_error(
        ErrorCode::NotFound,
        review_reason(ReviewReason::OrderNotFound),
        "The order was not found.",
    )
}

// ---------------------------------------------------------------------------
// Seller confirmation (POST /v0/orders/{id}/confirm-bitcoin-payment)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConfirmBitcoinPaymentBody {
    /// Free-text seller note (bounded), recorded as `confirmed_reason`.
    #[serde(default)]
    reason: Option<String>,
    /// Legacy optional fields: never read as facts. When present they must
    /// EQUAL the stored observation exactly, or the call is rejected with
    /// `confirmation_observation_mismatch` (Sol P1: the audit trail says
    /// what happened, not what the seller typed).
    #[serde(default)]
    txid: Option<String>,
    #[serde(default)]
    confirmed_amount_sats: Option<i64>,
    /// Also release the order's instant digital lines when they wait for the
    /// seller (`DIGITAL_RELEASE=seller`): the release is recorded as its own
    /// step in the same transaction. Ignored for an order with none.
    #[serde(default)]
    release_digital: Option<bool>,
}

/// The seller's attestation that the observed payment is this buyer's.
/// One local transaction: the conditional UPDATE out of
/// `awaiting_seller_confirmation`, the audit record, the fulfilment
/// effects, and the pinned `paykit.resolve` outbox row commit together or
/// not at all. No network call rides the transaction.
pub async fn confirm_bitcoin_payment(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(order_id): Path<Uuid>,
    body: Option<Json<ConfirmBitcoinPaymentBody>>,
) -> Response {
    Box::pin(confirm_bitcoin_payment_inner(state, actor, order_id, body)).await
}

async fn confirm_bitcoin_payment_inner(
    state: AppState,
    actor: Actor,
    order_id: Uuid,
    body: Option<Json<ConfirmBitcoinPaymentBody>>,
) -> Response {
    let body = body
        .map(|body| body.0)
        .unwrap_or(ConfirmBitcoinPaymentBody {
            reason: None,
            txid: None,
            confirmed_amount_sats: None,
            release_digital: None,
        });
    if body
        .reason
        .as_deref()
        .is_some_and(|reason| reason.len() > 500)
    {
        return review_error(
            ErrorCode::InvalidCommand,
            review_reason(ReviewReason::InvalidReason),
            "The reason must be at most 500 characters.",
        );
    }
    // (1) Authorise FIRST: session pubky -> order -> listing -> seller
    // pubky. A buyer, an unrelated seller, or a wrong-listing seller gets
    // 403 before any idempotency behaviour (F13).
    let (order, seller) = match listing_seller_for_order(&state.pool, order_id).await {
        Ok(Some(pair)) => pair,
        Ok(None) => return order_not_found(),
        Err(error) => return internal("order lookup", &error),
    };
    if seller != actor.0 {
        tracing::info!(order_id = %order_id, "rejected a non-seller bitcoin confirmation attempt");
        return not_order_seller();
    }
    // (2) Idempotency on the order id: the second call returns the recorded
    // confirmation unchanged and writes nothing, except a release the seller
    // now asks for.
    let release_digital = body.release_digital == Some(true);
    if let Some(replay) = replay_confirmation(&state, &actor.0, order_id, release_digital).await {
        return replay;
    }

    // Legacy-field equality: a supplied txid/amount must equal the stored
    // observation exactly, otherwise the client believes it recorded
    // something it did not. No state change, no audit row (F14).
    let observation = order
        .paykit_observation
        .clone()
        .unwrap_or_else(|| json!({}));
    if let Some(supplied) = &body.txid {
        let observed = observation["txid"].as_str();
        if Some(supplied.as_str()) != observed {
            tracing::info!(
                order_id = %order_id,
                "rejected a confirmation whose supplied txid disagrees with the observation"
            );
            return review_error(
                ErrorCode::InvalidCommand,
                review_reason(ReviewReason::ConfirmationObservationMismatch),
                "The supplied transaction details do not match the observed payment.",
            );
        }
    }
    if let Some(supplied) = body.confirmed_amount_sats {
        let observed = observation["observed_sats"].as_i64();
        if Some(supplied) != observed {
            tracing::info!(
                order_id = %order_id,
                "rejected a confirmation whose supplied amount disagrees with the observation"
            );
            return review_error(
                ErrorCode::InvalidCommand,
                review_reason(ReviewReason::ConfirmationObservationMismatch),
                "The supplied transaction details do not match the observed payment.",
            );
        }
    }

    // An observation that says the amount did not match is not a payment the
    // seller can attest as received: it stays with review, where the amount
    // mismatch is resolved.
    if observation["amount_matched"] == json!(false) {
        tracing::info!(
            order_id = %order_id,
            "rejected a confirmation of an observation whose amount did not match the order"
        );
        return review_error(
            ErrorCode::InvalidState,
            review_reason(ReviewReason::ConfirmationObservationMismatch),
            "The observed amount does not match this order, so it cannot be confirmed as paid. It goes to review.",
        );
    }

    let now = state.clock.now();
    let mut tx = match state.pool.begin().await {
        Ok(tx) => tx,
        Err(error) => return internal("confirmation transaction", &error),
    };
    let ConfirmedPayment {
        order: confirmed_order,
        txid: confirmed_txid,
        amount_sats: confirmed_amount_sats,
        confirmed_at,
    } = match Box::pin(confirm_awaiting_payment(
        &mut tx,
        &actor.0,
        order_id,
        order.clone(),
        &observation,
        body.reason.as_deref(),
        None,
        state.confirm_keys(),
        now,
    ))
    .await
    {
        Ok(confirmed) => confirmed,
        Err(failure) => {
            let _ = tx.rollback().await;
            // Another confirmation (the seller's wallet Receipt, or a second
            // tap) may have committed since the lookup above: replay it.
            if matches!(failure, SellerConfirmFailure::NotAwaiting) {
                if let Some(replay) =
                    replay_confirmation(&state, &actor.0, order_id, release_digital).await
                {
                    return replay;
                }
            }
            return failure.into_response();
        }
    };
    let confirmed_order = if release_digital {
        match crate::handlers::digital_manual::release_with_confirmation(
            &mut tx,
            confirmed_order,
            &actor.0,
            confirmed_at,
        )
        .await
        {
            Ok(order) => order,
            Err(error) => return internal("digital release", &error),
        }
    } else {
        confirmed_order
    };
    let reviews = match crate::handlers::fetch_order_reviews(&mut tx, order_id).await {
        Ok(reviews) => reviews,
        Err(error) => return internal("order projection", &error),
    };
    match tx.commit().await {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "order": seller_order_json_with_reviews(&confirmed_order, &reviews, &actor.0),
                "confirmation": {
                    "order_id": order_id,
                    "confirmed_by_pubky": actor.0,
                    "confirmed_at": format_timestamp(confirmed_at),
                    "confirmed_txid": confirmed_txid,
                    "confirmed_amount_sats": confirmed_amount_sats,
                    "confirmed_reason": body.reason,
                    "confirmation_source": "seller",
                    "confirmation_basis": "seller_attestation",
                    "paykit_observation": seller_observation(Some(&observation)),
                },
            })),
        )
            .into_response(),
        Err(error) => internal("confirmation commit", &error),
    }
}

/// The recorded confirmation of an order, if one exists, as the reply to a
/// repeated confirmation: the record is returned unchanged. When the seller
/// asks for the release of instant lines still held for them (the wallet
/// Receipt paid the order without one), the release happens here, in its own
/// transaction; lines already released stay as they are. That reply carries
/// the order projection, as the first confirmation's does.
async fn replay_confirmation(
    state: &AppState,
    actor: &str,
    order_id: Uuid,
    release_digital: bool,
) -> Option<Response> {
    let mut tx = match state.pool.begin().await {
        Ok(tx) => tx,
        Err(error) => return Some(internal("confirmation lookup", &error)),
    };
    let existing: Option<StoredConfirmation> = match sqlx::query_as(
        "SELECT confirmed_at, confirmed_txid, confirmed_amount_sats, confirmed_reason, \
         paykit_observation, confirmation_basis FROM paykit_seller_confirmations \
         WHERE order_id = $1",
    )
    .bind(order_id)
    .fetch_optional(&mut *tx)
    .await
    {
        Ok(existing) => existing,
        Err(error) => return Some(internal("confirmation lookup", &error)),
    };
    let (confirmed_at, txid, amount_sats, reason, observation, basis) = existing?;
    let mut order_json = None;
    if release_digital {
        let order = match fetch_order_for_update(&mut tx, order_id).await {
            Ok(Some(order)) => order,
            Ok(None) => return Some(order_not_found()),
            Err(error) => return Some(internal("digital release", &error)),
        };
        let now = state.clock.now();
        let order = match crate::handlers::digital_manual::release_with_confirmation(
            &mut tx, order, actor, now,
        )
        .await
        {
            Ok(order) => order,
            Err(error) => return Some(internal("digital release", &error)),
        };
        let reviews = match crate::handlers::fetch_order_reviews(&mut tx, order_id).await {
            Ok(reviews) => reviews,
            Err(error) => return Some(internal("order projection", &error)),
        };
        order_json = Some(seller_order_json_with_reviews(&order, &reviews, actor));
    }
    if let Err(error) = tx.commit().await {
        return Some(internal("confirmation commit", &error));
    }
    let mut reply = json!({
        "ok": true,
        "confirmation": {
                    "order_id": order_id,
                    "confirmed_by_pubky": actor,
                    "confirmed_at": format_timestamp(confirmed_at),
                    "confirmed_txid": txid,
                    "confirmed_amount_sats": amount_sats,
                    "confirmed_reason": reason,
                    "confirmation_source": "seller",
                    "confirmation_basis": basis,
                    "paykit_observation": seller_observation(Some(&observation)),
        },
    });
    if let Some(order) = order_json {
        reply["order"] = order;
    }
    Some((StatusCode::OK, Json(reply)).into_response())
}

/// What a seller confirmation recorded.
pub(crate) struct ConfirmedPayment {
    pub order: OrderRow,
    pub txid: Option<String>,
    pub amount_sats: Option<i64>,
    pub confirmed_at: DateTime<Utc>,
}

/// Why a seller confirmation changed nothing.
pub(crate) enum SellerConfirmFailure {
    /// The order is not inside `awaiting_seller_confirmation` (never was, or
    /// the reaper or another confirmation won).
    NotAwaiting,
    /// The fulfilment effects refused the payment.
    Effects(crate::result::CommandFailure),
    /// The order has no bind-time pin to resolve against.
    MissingPin,
    Internal(String, String),
}

impl SellerConfirmFailure {
    fn internal(context: &str, error: &dyn std::fmt::Display) -> Self {
        Self::Internal(context.to_string(), error.to_string())
    }

    pub(crate) fn into_response(self) -> Response {
        match self {
            Self::NotAwaiting => review_error(
                ErrorCode::InvalidState,
                review_reason(ReviewReason::OrderNotAwaitingConfirmation),
                "This order is not awaiting seller confirmation.",
            ),
            Self::Effects(failure) => review_error(
                failure.code(),
                review_reason(ReviewReason::ConfirmationEffectsFailed),
                failure.message(),
            ),
            Self::MissingPin => review_error(
                ErrorCode::InvalidState,
                review_reason(ReviewReason::MissingPin),
                "This order has no pinned paykit stack to resolve against.",
            ),
            Self::Internal(context, error) => internal(&context, &error),
        }
    }
}

/// The seller's confirmation of an order inside
/// `awaiting_seller_confirmation`, inside the caller's transaction: the
/// conditional UPDATE out of the state, the fulfilment effects, the audit
/// record and the pinned `paykit.resolve` outbox row. `wallet_receipt` is
/// the Receipt the seller's wallet issued when the wallet, not the seller's
/// tap, confirms; it is recorded on the audit row. On `Err` the caller rolls
/// back. No network call happens here.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn confirm_awaiting_payment(
    tx: &mut Transaction<'_, Postgres>,
    seller_pubky: &str,
    order_id: Uuid,
    order: OrderRow,
    observation: &Value,
    reason: Option<&str>,
    wallet_receipt: Option<&Value>,
    keys: crate::ConfirmKeys<'_>,
    now: DateTime<Utc>,
) -> Result<ConfirmedPayment, SellerConfirmFailure> {
    type Failure = SellerConfirmFailure;
    // Canonical lock order: payment row before the order row (the 24-hour
    // reaper and every resolution path take them in this order).
    let payment: Option<PaymentRow> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE order_id = $1 FOR UPDATE"
    ))
    .bind(order_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Failure::internal("payment lock", &error))?;
    let Some(payment) = payment else {
        return Err(Failure::internal(
            "payment lock",
            &"payment row missing for order",
        ));
    };
    let now = keys.clock.map_or(now, |clock| now.max(clock.now()));
    // (3) The decision: one conditional UPDATE predicated on the state.
    // Zero rows means the order was never in it or the reaper won — the
    // same named error either way (A8: first committer wins, the loser
    // changes nothing).
    let won = sqlx::query(
        "UPDATE orders SET paykit_request_state = 'confirmed', \
         paykit_seller_confirmation_entered_at = NULL, \
         paykit_seller_confirmation_deadline = NULL, updated_at = $2 \
         WHERE id = $1 AND paykit_request_state = 'awaiting_seller_confirmation'",
    )
    .bind(order_id)
    .bind(now)
    .execute(&mut **tx)
    .await
    .map_err(|error| Failure::internal("confirmation decision", &error))?
    .rows_affected()
        == 1;
    if !won {
        return Err(Failure::NotAwaiting);
    }
    if payment.state != "awaiting_entitlement" {
        return Err(Failure::internal(
            "payment confirmation",
            &"payment left awaiting_entitlement mid-confirm",
        ));
    }
    sqlx::query(
        "UPDATE orders SET paykit_observed_sats = COALESCE(\
             paykit_observed_sats, (paykit_observation->>'observed_sats')::bigint) \
         WHERE id = $1 AND paykit_observed_sats IS NULL",
    )
    .bind(order_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| Failure::internal("freeze observed payment", &error))?;
    // When an auction order entered `awaiting_seller_confirmation` in-window,
    // `expiry.rs` preserves its winning reservation until the reaper moves it
    // to `manual_review`. Winning the first-committer CAS above authorizes
    // confirming that preserved hold even if confirmation arrives in the
    // pre-reaper gap after the 24-hour deadline, matching `apply_paid_effects`
    // and keeping canonical lock order (seller advisory lock before
    // `reservations FOR UPDATE`).
    if let Some(auction_aggregate_id) = &order.auction_aggregate_id {
        crate::region_fence::lock_seller_for_payment(tx, keys.fence, &order.seller_pubky)
            .await
            .map_err(|error| Failure::internal("seller lock", &error))?;
        let locked: Option<(Uuid,)> = if let Some(res_id) =
            crate::handlers::auction_reservation_id(&mut **tx, order.id)
                .await
                .map_err(|error| Failure::internal("reservation id lookup", &error))?
        {
            sqlx::query_as(
                "SELECT id FROM reservations \
                     WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
                       AND status = 'active' FOR UPDATE",
            )
            .bind(res_id)
            .bind(auction_aggregate_id)
            .bind(&order.buyer_pubky)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|error| Failure::internal("reservation lock", &error))?
        } else {
            None
        };
        if let Some((res_id,)) = locked {
            let refresh_now = keys.clock.map_or(now, |clock| now.max(clock.now()));
            sqlx::query(
                "UPDATE reservations SET expires_at = GREATEST(expires_at, $2), \
                 updated_at = $3 WHERE id = $1 AND status = 'active'",
            )
            .bind(res_id)
            .bind(refresh_now + chrono::Duration::hours(1))
            .bind(refresh_now)
            .execute(&mut **tx)
            .await
            .map_err(|error| Failure::internal("reservation refresh", &error))?;
        }
    }
    // The fulfilment effects: paid, receipt exactly once, hold consumed.
    let (confirmed_order, _receipt, receipt_event_id, confirm_now) =
        Box::pin(crate::handlers::payment::confirm_order(
            tx,
            seller_pubky,
            order_id,
            &payment,
            order.clone(),
            keys,
            now,
        ))
        .await
        .map_err(|error| Failure::internal("confirmation effects", &error))?
        .map_err(Failure::Effects)?;
    let payment_cas: Option<(i64,)> = sqlx::query_as(
        "UPDATE payments SET state = 'confirmed', revision = revision + 1, updated_at = $2 \
         WHERE id = $1 AND state = 'awaiting_entitlement' RETURNING revision",
    )
    .bind(payment.id)
    .bind(confirm_now)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Failure::internal("payment confirmation", &error))?;
    let Some((payment_revision,)) = payment_cas else {
        return Err(Failure::internal(
            "payment confirmation",
            &"payment left awaiting_entitlement mid-confirm",
        ));
    };
    let payment_event_id = insert_event(
        tx,
        order_id,
        &ids::payment_aggregate_id(payment.id),
        payment_revision,
        seller_pubky,
        "payment.confirmed",
        confirm_now,
    )
    .await
    .map_err(|error| Failure::internal("payment event", &error))?;
    insert_notification_intent(
        tx,
        payment_event_id,
        "payment_confirmed",
        &confirmed_order.buyer_pubky,
        seller_pubky,
        &ids::order_aggregate_id(order_id),
        None,
        confirm_now,
    )
    .await
    .map_err(|error| Failure::internal("confirmation notification", &error))?;
    // The audit row: observation-derived facts, the basis, the frozen
    // observation and any wallet Receipt. Inserted in the SAME transaction,
    // so an unauthorised or losing call leaves no audit row behind.
    let txid = observation["txid"].as_str().map(str::to_owned);
    let amount_sats = observation["observed_sats"].as_i64();
    let basis = if wallet_receipt.is_some() {
        "seller_wallet_receipt"
    } else {
        "seller_attestation"
    };
    sqlx::query(
        "INSERT INTO paykit_seller_confirmations (order_id, payment_id, confirmed_by_pubky, \
         confirmed_at, confirmed_txid, confirmed_amount_sats, confirmed_reason, \
         confirmation_source, confirmation_basis, paykit_observation, event_id, \
         wallet_receipt, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, 'seller', $8, $9, $10, $11, $4)",
    )
    .bind(order_id)
    .bind(payment.id)
    .bind(seller_pubky)
    .bind(confirm_now)
    .bind(&txid)
    .bind(amount_sats)
    .bind(reason)
    .bind(basis)
    .bind(observation)
    .bind(receipt_event_id)
    .bind(wallet_receipt)
    .execute(&mut **tx)
    .await
    .map_err(|error| Failure::internal("confirmation audit", &error))?;
    // The pinned resolve outbox row: stack identity AND address from the
    // order's bind-time pin, one-hour delivery deadline.
    enqueue_resolve_row(
        tx,
        &order,
        payment.id,
        payment_event_id,
        "paid_manually",
        confirm_now,
    )
    .await
    .map_err(|error| match error {
        ResolutionFailure::MissingPin => Failure::MissingPin,
        ResolutionFailure::Internal(context, error) => Failure::Internal(context, error),
        _ => Failure::internal("resolve outbox", &"unexpected resolution failure"),
    })?;
    Ok(ConfirmedPayment {
        order: confirmed_order,
        txid,
        amount_sats,
        confirmed_at: confirm_now,
    })
}

/// Writes the one pinned `paykit.resolve` outbox row for an order, inside
/// the caller's transaction. Pins come from the order's bind-time record —
/// never from configuration read later.
async fn enqueue_resolve_row(
    tx: &mut Transaction<'_, Postgres>,
    order: &OrderRow,
    payment_id: Uuid,
    event_id: Uuid,
    resolution: &str,
    now: DateTime<Utc>,
) -> Result<(), ResolutionFailure> {
    let Some(invoice_id) = order.paykit_invoice_id else {
        // Scope was validated by the caller (pin presence is a
        // precondition); reaching here is an invariant violation.
        return Err(ResolutionFailure::MissingPin);
    };
    let (stack_id, endpoint, creator) = match order.paykit_api.as_deref() {
        Some("fork") => match (
            order.paykit_stack_id.clone(),
            order.paykit_stack_endpoint.clone(),
        ) {
            (Some(stack_id), Some(endpoint)) => (Some(stack_id), Some(endpoint), None),
            _ => return Err(ResolutionFailure::MissingPin),
        },
        Some("upstream") => (None, None, Some(order.seller_pubky.clone())),
        _ => return Err(ResolutionFailure::MissingPin),
    };
    sqlx::query(
        "INSERT INTO paykit_resolve_outbox (order_id, payment_id, event_id, invoice_id, \
         resolution, resolved_at, paykit_api, creator_pubky, stack_id, stack_endpoint, \
         next_attempt_at, delivery_deadline, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $13)",
    )
    .bind(order.id)
    .bind(payment_id)
    .bind(event_id)
    .bind(invoice_id)
    .bind(resolution)
    .bind(now)
    .bind(order.paykit_api.as_deref())
    .bind(creator)
    .bind(stack_id)
    .bind(endpoint)
    .bind(now)
    .bind(now + chrono::Duration::seconds(RESOLVE_DELIVERY_DEADLINE_SECONDS))
    .bind(now)
    .execute(&mut **tx)
    .await
    .map_err(|error| ResolutionFailure::Internal("resolve outbox".into(), error.to_string()))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Seller manual-review resolution (POST /v0/orders/{id}/bitcoin/resolve)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResolveBitcoinPaymentBody {
    outcome: String,
    #[serde(default)]
    reason: Option<String>,
    /// Validated external refund reference; REQUIRED for `refunded`,
    /// forbidden otherwise (the payments CHECK mirrors this). A USDT order's
    /// reference is the Arbitrum transaction hash: `0x` and 64 lower-case hex
    /// digits.
    #[serde(default)]
    external_refund_reference: Option<String>,
}

/// The validated refund-reference shape (same rule as the fiat transaction
/// reference): 1-64 printable ASCII characters, rejecting bare all-zero txids.
fn valid_refund_reference(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value.chars().all(|c| c.is_ascii_graphic())
        && value != refund_destination::ZERO_BARE_TRANSACTION_HASH
}

/// A reference that can be valid for some order: the Bitcoin shape, or a
/// USDT transaction hash, which is 66 characters. Which of the two applies
/// is decided once the order is known.
fn plausible_refund_reference(value: &str) -> bool {
    valid_refund_reference(value) || is_transaction_hash(value)
}

/// Whether the buyer confirmed a refund address for the order.
async fn destination_confirmed(pool: &PgPool, order_id: Uuid) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM order_refund_destinations WHERE order_id = $1)",
    )
    .bind(order_id)
    .fetch_one(pool)
    .await
}

/// The canonical request hash behind the idempotency rule: same key + same
/// body replays the winner; same key + a different body conflicts.
fn resolve_request_hash(body: &ResolveBitcoinPaymentBody) -> String {
    let canonical = serde_json_canonicalizer::to_string(&json!({
        "outcome": body.outcome,
        "reason": body.reason,
        "external_refund_reference": body.external_refund_reference,
    }))
    .expect("resolve body canonicalizes");
    blake3::hash(canonical.as_bytes()).to_hex().to_string()
}

fn audited_resolve_refusal(
    state: &AppState,
    actor: &str,
    resolution_id: Option<Uuid>,
    code: ErrorCode,
    reason: ReviewReason,
    message: &'static str,
) -> Response {
    let response = review_error(code, review_reason(reason), message);
    if let (Some(audit), Some(refusal_kind)) = (
        &state.refusal_audit,
        crate::refusal_audit::refusal_kind_for_review_reason(reason),
    ) {
        if let Ok(envelope) = audit.envelope(
            state.clock.now(),
            crate::refusal_audit::SurfaceKind::BitcoinManualResolve,
            crate::refusal_audit::CommandKind::ManualResolve,
            refusal_kind,
            actor,
            resolution_id,
        ) {
            audit.try_send(envelope);
        }
    }
    response
}

/// The one peer action on a `manual_review` payment. Authorisation is the
/// session pubky resolved order -> listing -> seller, BEFORE the
/// idempotency lookup; the body carries no actor, seller, txid, or amount.
pub async fn resolve_bitcoin_payment(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(order_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<ResolveBitcoinPaymentBody>,
) -> Response {
    Box::pin(resolve_bitcoin_payment_inner(
        state, actor, order_id, headers, body,
    ))
    .await
}

async fn resolve_bitcoin_payment_inner(
    state: AppState,
    actor: Actor,
    order_id: Uuid,
    headers: HeaderMap,
    body: ResolveBitcoinPaymentBody,
) -> Response {
    // Idempotency-Key is a UUID stored as `resolution_id`.
    let resolution_id = headers
        .get("Idempotency-Key")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<Uuid>().ok());
    let Some(resolution_id) = resolution_id else {
        return audited_resolve_refusal(
            &state,
            &actor.0,
            None,
            ErrorCode::InvalidCommand,
            ReviewReason::InvalidIdempotencyKey,
            "The Idempotency-Key header must be a UUID.",
        );
    };
    if !RESOLUTION_OUTCOMES.contains(&body.outcome.as_str()) {
        return audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InvalidCommand,
            ReviewReason::InvalidOutcome,
            "The outcome must be paid, refunded, or abandoned.",
        );
    }
    if body
        .reason
        .as_deref()
        .is_some_and(|reason| reason.len() > 500)
    {
        return audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InvalidCommand,
            ReviewReason::InvalidReason,
            "The reason must be at most 500 characters.",
        );
    }
    match (body.outcome.as_str(), &body.external_refund_reference) {
        ("refunded", Some(reference)) if plausible_refund_reference(reference) => {}
        ("refunded", _) => {
            return audited_resolve_refusal(
                &state,
                &actor.0,
                Some(resolution_id),
                ErrorCode::InvalidCommand,
                ReviewReason::InvalidRefundReference,
                "A refunded resolution requires a valid external refund reference.",
            );
        }
        (_, None) => {}
        (_, Some(_)) => {
            return audited_resolve_refusal(
                &state,
                &actor.0,
                Some(resolution_id),
                ErrorCode::InvalidCommand,
                ReviewReason::InvalidRefundReference,
                "Only a refunded resolution carries a refund reference.",
            );
        }
    }
    // (1) Authorise first (F13/F14 shape): buyer or unrelated seller -> 403
    // BEFORE the idempotency lookup.
    let (order, seller) = match listing_seller_for_order(&state.pool, order_id).await {
        Ok(Some(pair)) => pair,
        Ok(None) => {
            return audited_resolve_refusal(
                &state,
                &actor.0,
                Some(resolution_id),
                ErrorCode::NotFound,
                ReviewReason::OrderNotFound,
                "The order was not found.",
            )
        }
        Err(error) => return internal("order lookup", &error),
    };
    if seller != actor.0 {
        tracing::info!(order_id = %order_id, "rejected a non-seller bitcoin resolve attempt");
        return audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::Unauthorized,
            ReviewReason::NotOrderSeller,
            "Only the seller of this order's listing may perform this action.",
        );
    }
    // Scope (r12): Paykit Bitcoin, and USDT orders paid through the same
    // Paykit rail, with both pins persisted. Locks, PayPal, sandbox, and
    // missing-pin rows are out of scope.
    let usdt_order = is_usdt_order(&order);
    if !matches!(order.payment_method.as_deref(), Some("bitcoin" | "paykit")) && !usdt_order {
        return audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InvalidState,
            ReviewReason::ResolutionNotApplicable,
            "Bitcoin resolution applies only to bitcoin-bound orders.",
        );
    }
    let pins_present = order.paykit_request_reference.is_some()
        && order.paykit_invoice_id.is_some()
        && match order.paykit_api.as_deref() {
            Some("fork") => {
                order.paykit_stack_id.is_some() && order.paykit_stack_endpoint.is_some()
            }
            Some("upstream") => {
                order.paykit_stack_id.is_none() && order.paykit_stack_endpoint.is_none()
            }
            _ => false,
        };
    if !pins_present {
        return audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InvalidState,
            ReviewReason::MissingPin,
            "This order has no pinned paykit stack to resolve against.",
        );
    }
    // A reference is a 64-character Bitcoin reference, or on a USDT order
    // the Arbitrum transaction hash of the seller's refund, which also needs
    // the address the buyer confirmed.
    if let Some(reference) = body.external_refund_reference.as_deref() {
        let fits_the_order = if usdt_order {
            is_transaction_hash(reference)
        } else {
            valid_refund_reference(reference)
        };
        if !fits_the_order {
            return audited_resolve_refusal(
                &state,
                &actor.0,
                Some(resolution_id),
                ErrorCode::InvalidCommand,
                ReviewReason::InvalidRefundReference,
                "A refunded resolution requires a valid external refund reference.",
            );
        }
    }
    if matches!(body.outcome.as_str(), "refunded" | "paid") {
        // Both rails were paid and paykit-server named no first one: neither
        // refund nor paid resolution can verify rail finality until a rail is
        // established.
        if order.paykit_second_rail_at.is_some() && order.payment_asset.is_none() {
            return audited_resolve_refusal(
                &state,
                &actor.0,
                Some(resolution_id),
                ErrorCode::InvalidState,
                ReviewReason::RefundRailUnknown,
                "Both the Bitcoin and the USDT payment were confirmed and the payment server \
                 did not say which came first, so neither refund nor paid resolution can verify \
                 rail finality. Resolve this order as abandoned and handle each payment from \
                 your own wallet.",
            );
        }
    }
    if body.outcome == "refunded" {
        // A USDT refund is recorded in the units `received_refund_amount_minor`
        // gives; an order whose USDT terms don't convert to them, or whose
        // USD payment is less than one cent, cannot record one.
        if usdt_order && refund_destination::recordable_refund_amount_minor(&order).is_none() {
            return audited_resolve_refusal(
                &state,
                &actor.0,
                Some(resolution_id),
                ErrorCode::InvalidState,
                ReviewReason::RefundAmountUnrecordable,
                "The USDT amount received cannot be expressed in this order's currency, or \
                 is less than one cent, so it cannot be recorded as a refund here. Return the payment from your own \
                 wallet and resolve this order as abandoned.",
            );
        }
    }
    if usdt_order && body.outcome == "refunded" {
        let confirmed = match destination_confirmed(&state.pool, order_id).await {
            Ok(confirmed) => confirmed,
            Err(error) => return internal("refund destination lookup", &error),
        };
        if !confirmed {
            return audited_resolve_refusal(
                &state,
                &actor.0,
                Some(resolution_id),
                ErrorCode::InvalidState,
                ReviewReason::RefundDestinationRequired,
                "The buyer has not confirmed a refund address.",
            );
        }
    }
    // (2) Idempotency: same key + same body replays the winner; same key +
    // a different body conflicts; a different key after resolution is
    // already_resolved.
    let request_hash = resolve_request_hash(&body);
    let existing: Option<(String, Value)> = match sqlx::query_as(
        "SELECT request_hash, response FROM paykit_manual_resolutions \
         WHERE order_id = $1 AND resolution_id = $2",
    )
    .bind(order_id)
    .bind(resolution_id)
    .fetch_optional(&state.pool)
    .await
    {
        Ok(existing) => existing,
        Err(error) => return internal("resolution lookup", &error),
    };
    if let Some((stored_hash, response)) = existing {
        if stored_hash == request_hash {
            return (StatusCode::OK, Json(response)).into_response();
        }
        return audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::IdempotencyConflict,
            ReviewReason::Conflict,
            "The Idempotency-Key was already used with a different resolution.",
        );
    }
    let any_resolution: bool = match sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM paykit_manual_resolutions WHERE order_id = $1)",
    )
    .bind(order_id)
    .fetch_one(&state.pool)
    .await
    {
        Ok(exists) => exists,
        Err(error) => return internal("resolution lookup", &error),
    };
    if any_resolution {
        return audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InvalidState,
            ReviewReason::AlreadyResolved,
            "This order's payment was already resolved.",
        );
    }

    // (3) The shared CAS: the seller endpoint and the seven-day reaper
    // decide through the same predicate, so exactly one outcome exists.
    let now = state.clock.now();
    let input = ResolutionInput {
        outcome: &body.outcome,
        basis: "seller_attestation",
        resolved_by: Some(&actor.0),
        reason: body.reason.as_deref(),
        refund_reference: body.external_refund_reference.as_deref(),
        resolution_id,
        request_hash: &request_hash,
        event_actor: &actor.0,
    };
    match Box::pin(apply_manual_review_resolution(
        &state, order_id, &input, now,
    ))
    .await
    {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(ResolutionFailure::AlreadyResolved) => audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InvalidState,
            ReviewReason::AlreadyResolved,
            "This order's payment was already resolved.",
        ),
        Err(ResolutionFailure::NotInManualReview) => audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InvalidState,
            ReviewReason::NotInManualReview,
            "This order's payment is not awaiting manual resolution.",
        ),
        Err(ResolutionFailure::RefundRequired) => audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InvalidState,
            ReviewReason::RefundRequired,
            REFUND_REQUIRED_PAID_MESSAGE,
        ),
        Err(ResolutionFailure::StockUnavailable) => audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InsufficientInventory,
            ReviewReason::StockUnavailable,
            "The order's inventory can no longer be reacquired; choose refunded or abandoned.",
        ),
        Err(ResolutionFailure::MissingPin) => audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InvalidState,
            ReviewReason::MissingPin,
            "This order has no pinned paykit stack to resolve against.",
        ),
        Err(ResolutionFailure::RefundTransactionAlreadyRecorded) => audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InvalidCommand,
            ReviewReason::InvalidRefundReference,
            "This transaction is already recorded as the refund of another order.",
        ),
        Err(ResolutionFailure::RefundRailUnknown) => audited_resolve_refusal(
            &state,
            &actor.0,
            Some(resolution_id),
            ErrorCode::InvalidState,
            ReviewReason::RefundRailUnknown,
            "Both the Bitcoin and the USDT payment were confirmed and the payment server \
             did not say which came first, so neither refund nor paid resolution can verify \
             rail finality. Resolve this order as abandoned and handle each payment from \
             your own wallet.",
        ),
        Err(ResolutionFailure::Internal(context, error)) => internal(&context, &error),
    }
}

/// Everything the shared resolution path needs, caller-independent: the
/// seller endpoint passes its body and identity; the inactivity reaper
/// passes the abandoned branch with a minted key and no resolver.
pub(crate) struct ResolutionInput<'a> {
    pub outcome: &'a str,
    pub basis: &'a str,
    pub resolved_by: Option<&'a str>,
    pub reason: Option<&'a str>,
    pub refund_reference: Option<&'a str>,
    pub resolution_id: Uuid,
    pub request_hash: &'a str,
    pub event_actor: &'a str,
}

pub(crate) enum ResolutionFailure {
    /// The CAS affected zero rows because a resolution already committed.
    AlreadyResolved,
    /// The payment is not an unresolved `manual_review` row (and no
    /// resolution exists): the precondition failure, distinct from the
    /// race loss above.
    NotInManualReview,
    /// The `paid` branch could not hold or reacquire the inventory
    /// (sold-out / drop / auction late cases): named 409, nothing changed.
    StockUnavailable,
    /// `review_reason=refund_required`: Paid is disabled.
    RefundRequired,
    /// The resolution cannot emit a `paykit.resolve` without bind-time pins.
    MissingPin,
    /// Another order already recorded this Arbitrum transaction hash as its refund.
    RefundTransactionAlreadyRecorded,
    /// Unknown paid rail (dual-rail with no named first rail, or unknown
    /// `paykit_asset` denomination): neither `paid` nor `refunded` can verify
    /// rail finality under lock.
    RefundRailUnknown,
    Internal(String, String),
}

/// The shared resolution transaction (seller endpoint and seven-day
/// reaper): one CAS decides the winner; the outcome effects, audit row,
/// event, and pinned outbox row commit with it. Lock order is payment ->
/// order -> listing/inventory, the canonical order every W1.15 path takes.
pub(crate) async fn apply_manual_review_resolution(
    state: &AppState,
    order_id: Uuid,
    input: &ResolutionInput<'_>,
    now: DateTime<Utc>,
) -> Result<Value, ResolutionFailure> {
    let pool = &state.pool;
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ResolutionFailure::Internal("resolution transaction".into(), e.to_string()))?;
    let payment: Option<PaymentRow> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE order_id = $1 FOR UPDATE"
    ))
    .bind(order_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| ResolutionFailure::Internal("payment lock".into(), e.to_string()))?;
    let Some(payment) = payment else {
        return Err(ResolutionFailure::Internal(
            "payment lock".into(),
            "payment row missing".into(),
        ));
    };
    if payment.adapter != "paykit" {
        return Err(ResolutionFailure::NotInManualReview);
    }
    if payment.state != "manual_review" {
        return Err(if payment.resolution_outcome.is_some() {
            ResolutionFailure::AlreadyResolved
        } else {
            ResolutionFailure::NotInManualReview
        });
    }
    let Some(order) = fetch_order_for_update(&mut tx, order_id)
        .await
        .map_err(|e| ResolutionFailure::Internal("order lock".into(), e.to_string()))?
    else {
        return Err(ResolutionFailure::Internal(
            "order lock".into(),
            "order row missing".into(),
        ));
    };
    if input.outcome == "paid" && payment.review_reason.as_deref() == Some("refund_required") {
        let _ = tx.rollback().await;
        return Err(ResolutionFailure::RefundRequired);
    }
    if matches!(input.outcome, "paid" | "refunded")
        && ((order.paykit_second_rail_at.is_some() && order.payment_asset.is_none())
            || (order.payment_method.as_deref() == Some("paykit")
                && order.payment_asset.is_none()
                && order.paykit_asset.as_deref().is_some_and(|asset| {
                    crate::payment_attempt::PaymentAsset::from_column(asset).is_none()
                })))
    {
        let _ = tx.rollback().await;
        return Err(ResolutionFailure::RefundRailUnknown);
    }
    let exit_state = match input.outcome {
        "paid" | "refunded" => "confirmed",
        _ => "expired",
    };

    // Outcome effects (the frozen entry x outcome matrix). Evaluated before
    // stamping the payment row and `payment.confirmed` event so every written
    // timestamp matches the post-advisory-lock policy window. Any failure
    // rolls the whole transaction back cleanly.
    let (updated_order, resolved_now) = match Box::pin(apply_outcome_effects(
        &mut tx, state, &order, &payment, input, now,
    ))
    .await
    {
        Ok(outcome) => outcome,
        Err(failure) => {
            let _ = tx.rollback().await;
            return Err(failure);
        }
    };

    // The decision: exactly one UPDATE may pass this predicate, ever.
    let cas: Option<(i64,)> = sqlx::query_as(
        "UPDATE payments SET state = $2, revision = revision + 1, \
         resolution_id = $3, resolution_outcome = $4, resolution_basis = $5, \
         resolved_at = $6, resolved_by_pubky = $7, refund_reference = $8, \
         manual_review_entered_at = NULL, updated_at = $6 \
         WHERE id = $1 AND state = 'manual_review' AND resolution_outcome IS NULL \
         RETURNING revision",
    )
    .bind(payment.id)
    .bind(exit_state)
    .bind(input.resolution_id)
    .bind(input.outcome)
    .bind(input.basis)
    .bind(resolved_now)
    .bind(input.resolved_by)
    .bind(input.refund_reference)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| ResolutionFailure::Internal("resolution decision".into(), e.to_string()))?;
    let Some((payment_revision,)) = cas else {
        let _ = tx.rollback().await;
        return Err(ResolutionFailure::AlreadyResolved);
    };

    // The payment event: `payment.confirmed` for paid (the unique index
    // enforces once); `payment.resolved` for refunded and abandoned.
    let event_kind = if input.outcome == "paid" {
        "payment.confirmed"
    } else {
        "payment.resolved"
    };
    let payment_event_id = insert_event(
        &mut tx,
        input.resolution_id,
        &ids::payment_aggregate_id(payment.id),
        payment_revision,
        input.event_actor,
        event_kind,
        resolved_now,
    )
    .await
    .map_err(|e| ResolutionFailure::Internal("payment event".into(), e.to_string()))?;
    let notification_type = if input.outcome == "paid" {
        "payment_confirmed"
    } else {
        "payment_resolved"
    };
    insert_notification_intent(
        &mut tx,
        payment_event_id,
        notification_type,
        &order.buyer_pubky,
        input.event_actor,
        &ids::order_aggregate_id(order_id),
        None,
        resolved_now,
    )
    .await
    .map_err(|e| ResolutionFailure::Internal("resolution notification".into(), e.to_string()))?;

    // The immutable observed-payment snapshot: what the refund amount
    // derives from (server-stored facts, never the request body).
    let snapshot = json!({
        "observation": updated_order.paykit_observation,
        "payment_amount_minor": payment.amount_minor,
        "currency": payment.currency,
        "exponent": payment.exponent,
        "paykit_observed_sats": updated_order.paykit_observed_sats,
    });

    let response = json!({
        "ok": true,
        "order": updated_order.projection_for_actor_with_payment(input.event_actor, None),
        "resolution": {
            "order_id": order_id,
            "resolution_id": input.resolution_id,
            "outcome": input.outcome,
            "basis": input.basis,
            "resolved_at": format_timestamp(resolved_now),
            "resolved_by_pubky": input.resolved_by,
        },
    });

    sqlx::query(
        "INSERT INTO paykit_manual_resolutions (order_id, payment_id, resolution_id, outcome, \
         basis, resolved_at, resolved_by_pubky, reason, refund_reference, \
         observed_payment_snapshot, request_hash, response, event_id, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $6)",
    )
    .bind(order_id)
    .bind(payment.id)
    .bind(input.resolution_id)
    .bind(input.outcome)
    .bind(input.basis)
    .bind(resolved_now)
    .bind(input.resolved_by)
    .bind(input.reason)
    .bind(input.refund_reference)
    .bind(&snapshot)
    .bind(input.request_hash)
    .bind(&response)
    .bind(payment_event_id)
    .execute(&mut *tx)
    .await
    .map_err(|e| ResolutionFailure::Internal("resolution audit".into(), e.to_string()))?;

    let paykit_resolution = match input.outcome {
        "paid" => "paid_manually",
        "refunded" => "refunded",
        _ => "abandoned",
    };
    enqueue_resolve_row(
        &mut tx,
        &order,
        payment.id,
        payment_event_id,
        paykit_resolution,
        resolved_now,
    )
    .await?;

    tx.commit()
        .await
        .map_err(|e| ResolutionFailure::Internal("resolution commit".into(), e.to_string()))?;
    Ok(response)
}

/// The outcome's order/inventory effects, inside the caller's transaction.
/// Lock order after payment and order: drop row, then listing rows.
async fn apply_outcome_effects(
    tx: &mut Transaction<'_, Postgres>,
    state: &AppState,
    order: &OrderRow,
    payment: &PaymentRow,
    input: &ResolutionInput<'_>,
    now: DateTime<Utc>,
) -> Result<(OrderRow, DateTime<Utc>), ResolutionFailure> {
    match input.outcome {
        "paid" => {
            // The EU seller limits (legal launch plan C4, annual limit and re-confirmation): a seller
            // cannot resolve into `paid` a payment that would cross it; the
            // funds go back. Checked first so the per-seller counter lock
            // stays ahead of the listing locks the paid effects take.
            let fence_now = if let Some(modes) = state.config.region_policy().fence_modes() {
                match crate::region_fence::recheck_at_payment(tx, modes, order.id, || {
                    now.max(state.clock.now())
                })
                .await
                {
                    Ok(fence_now) => fence_now,
                    Err(failure) if crate::region_fence::is_limit_at_payment(&failure) => {
                        return Err(ResolutionFailure::RefundRequired);
                    }
                    Err(failure) => {
                        return Err(ResolutionFailure::Internal(
                            "annual limit check".into(),
                            failure.message().to_string(),
                        ));
                    }
                }
            } else {
                now.max(state.clock.now())
            };
            Box::pin(apply_paid_effects(
                tx, state, order, payment, input, fence_now,
            ))
            .await
        }
        "refunded" => {
            Box::pin(apply_refunded_effects(tx, order, payment, input, || {
                now.max(state.clock.now())
            }))
            .await
        }
        _ => {
            Box::pin(apply_abandoned_effects(tx, order, input, || {
                now.max(state.clock.now())
            }))
            .await
        }
    }
}

/// `paid`: payment confirmed with the existing confirmation effects. A
/// held order consumes its hold; a late-settled order (cancelled, stock
/// released) reacquires the same SKU quantity in lock order or fails with
/// `stock_unavailable`: the marketplace never invents inventory.
async fn apply_paid_effects(
    tx: &mut Transaction<'_, Postgres>,
    state: &AppState,
    order: &OrderRow,
    payment: &PaymentRow,
    input: &ResolutionInput<'_>,
    now: DateTime<Utc>,
) -> Result<(OrderRow, DateTime<Utc>), ResolutionFailure> {
    let sample_now = || state.clock.now().max(now);
    match order.state.as_str() {
        "pending_payment" => {
            // Verify hold presence; if absent, atomically reacquire. If an
            // auction order's winning reservation was preserved while the
            // payment waited in manual review (`expiry.rs`), lock it and
            // refresh its expiry window using post-lock time so
            // `confirm_order`'s strict post-lock expiry check permits this
            // explicit seller resolution.
            if !hold_present(tx, order).await? {
                Box::pin(reacquire_hold(tx, order, sample_now)).await?;
            } else if let Some(auction_aggregate_id) = &order.auction_aggregate_id {
                let locked: Option<(Uuid,)> = if let Some(res_id) =
                    crate::handlers::auction_reservation_id(&mut **tx, order.id)
                        .await
                        .map_err(|e| {
                            ResolutionFailure::Internal(
                                "reservation id lookup".into(),
                                e.to_string(),
                            )
                        })? {
                    sqlx::query_as(
                        "SELECT id FROM reservations \
                         WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
                           AND status = 'active' FOR UPDATE",
                    )
                    .bind(res_id)
                    .bind(auction_aggregate_id)
                    .bind(&order.buyer_pubky)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(|e| {
                        ResolutionFailure::Internal("reservation lock".into(), e.to_string())
                    })?
                } else {
                    None
                };
                if let Some((res_id,)) = locked {
                    let refresh_now = sample_now();
                    sqlx::query(
                        "UPDATE reservations SET expires_at = GREATEST(expires_at, $2), \
                         updated_at = $3 WHERE id = $1 AND status = 'active'",
                    )
                    .bind(res_id)
                    .bind(refresh_now + chrono::Duration::hours(1))
                    .bind(refresh_now)
                    .execute(&mut **tx)
                    .await
                    .map_err(|e| {
                        ResolutionFailure::Internal("reservation refresh".into(), e.to_string())
                    })?;
                }
            }
        }
        "cancelled" => {
            // Late settlement after hold expiry / late first observation:
            // reacquire, then transition from cancelled to paid.
            Box::pin(reacquire_hold(tx, order, sample_now)).await?;
        }
        _ => {
            return Err(ResolutionFailure::Internal(
                "paid effects".into(),
                format!("order in unexpected state {}", order.state),
            ));
        }
    }
    let order_for_confirm = fetch_order_for_update(tx, order.id)
        .await
        .map_err(|e| ResolutionFailure::Internal("order re-read".into(), e.to_string()))?
        .expect("order locked above");
    match Box::pin(crate::handlers::payment::confirm_order(
        tx,
        input.event_actor,
        input.resolution_id,
        payment,
        order_for_confirm,
        state.confirm_keys(),
        now,
    ))
    .await
    .map_err(|e| ResolutionFailure::Internal("confirmation effects".into(), e.to_string()))?
    {
        Ok((order, _receipt, _event, confirm_now)) => Ok((order, confirm_now)),
        Err(failure) => {
            if crate::region_fence::is_limit_at_payment(&failure) {
                Err(ResolutionFailure::RefundRequired)
            } else if failure.code() == ErrorCode::InsufficientInventory
                || failure.code() == ErrorCode::InvalidState
            {
                Err(ResolutionFailure::StockUnavailable)
            } else {
                Err(ResolutionFailure::Internal(
                    "confirmation effects".into(),
                    failure.message().to_string(),
                ))
            }
        }
    }
}

/// Whether the order's hold is intact: its own reserved stock, or the
/// active winning reservation for an auction order.
async fn hold_present(
    tx: &mut Transaction<'_, Postgres>,
    order: &OrderRow,
) -> Result<bool, ResolutionFailure> {
    if let Some(auction_aggregate_id) = &order.auction_aggregate_id {
        let Some(res_id) = crate::handlers::auction_reservation_id(&mut **tx, order.id)
            .await
            .map_err(|e| {
                ResolutionFailure::Internal("reservation id lookup".into(), e.to_string())
            })?
        else {
            return Ok(false);
        };
        let active: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM reservations \
             WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
               AND status = 'active')",
        )
        .bind(res_id)
        .bind(auction_aggregate_id)
        .bind(&order.buyer_pubky)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| ResolutionFailure::Internal("reservation check".into(), e.to_string()))?;
        Ok(active)
    } else {
        Ok(order.stock_held)
    }
}

/// Atomically reacquires the order's inventory in the canonical lock order
/// (reservations, drop row and bindings, listing rows, variant inventory rows),
/// for the late-settlement `paid` branch. Failure is always `stock_unavailable`:
/// sold-out, drop-exhausted, and auction-lapsed cases all land on the same
/// named error, as does a listing the seller deleted, or re-created after this
/// order was placed.
pub(crate) async fn reacquire_hold(
    tx: &mut Transaction<'_, Postgres>,
    order: &OrderRow,
    sample_now: impl Fn() -> DateTime<Utc>,
) -> Result<(), ResolutionFailure> {
    let locked_auction_reservation_id: Option<Uuid> =
        if let Some(auction_aggregate_id) = &order.auction_aggregate_id {
            let Some(res_id) = crate::handlers::auction_reservation_id(&mut **tx, order.id)
                .await
                .map_err(|e| {
                    ResolutionFailure::Internal("reservation id lookup".into(), e.to_string())
                })?
            else {
                return Err(ResolutionFailure::StockUnavailable);
            };
            let locked: Option<(Uuid,)> = sqlx::query_as(
                "SELECT id FROM reservations \
                 WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
                   AND status IN ('expired', 'released') FOR UPDATE",
            )
            .bind(res_id)
            .bind(auction_aggregate_id)
            .bind(&order.buyer_pubky)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| {
                ResolutionFailure::Internal("reservation reacquire lock".into(), e.to_string())
            })?;
            let Some((res_id,)) = locked else {
                return Err(ResolutionFailure::StockUnavailable);
            };
            Some(res_id)
        } else {
            None
        };

    // Drop-stamped orders lock their drop and bindings before listing rows.
    let locked_drop = if let Some(drop_aggregate_id) = &order.drop_aggregate_id {
        let units: i64 = order
            .lines
            .as_array()
            .expect("order lines are an array")
            .iter()
            .map(|line| line["quantity"].as_i64().expect("line quantity"))
            .sum();
        let Some(drop) = crate::handlers::drops::fetch_drop_for_update(tx, drop_aggregate_id)
            .await
            .map_err(|e| ResolutionFailure::Internal("drop lock".into(), e.to_string()))?
        else {
            return Err(ResolutionFailure::StockUnavailable);
        };
        // Before the listing rows below. This transaction later confirms the
        // payment, and a sell-out confirmation deactivates these bindings;
        // a tombstone releases them before it updates the listing.
        crate::handlers::drops::lock_listing_bindings(tx, drop_aggregate_id)
            .await
            .map_err(|e| ResolutionFailure::Internal("drop binding lock".into(), e.to_string()))?;
        Some((drop_aggregate_id.as_str(), drop, units))
    } else {
        None
    };

    // Lock all listing and variant rows in ascending `aggregate_id` order
    // before sampling post-lock time and applying any updates.
    let mut listing_ids: Vec<&str> = crate::handlers::order_line_listings(order).collect();
    listing_ids.sort_unstable();
    listing_ids.dedup();
    crate::handlers::lock_listings_in_order(tx, listing_ids.iter().copied())
        .await
        .map_err(|e| ResolutionFailure::Internal("listing locks".into(), e.to_string()))?;
    for aggregate_id in &listing_ids {
        let _ = crate::variant_stock::lock_rows(tx, aggregate_id)
            .await
            .map_err(|e| ResolutionFailure::Internal("variant rows".into(), e.to_string()))?;
    }

    let now = sample_now();

    if let Some((drop_aggregate_id, drop, units)) = locked_drop {
        crate::handlers::drops::apply_time_transitions(tx, drop, inputless_command_id(), now)
            .await
            .map_err(|e| ResolutionFailure::Internal("drop transition".into(), e.to_string()))?;
        let debited = sqlx::query(
            "UPDATE drops SET remaining_quantity = remaining_quantity - $2, \
             revision = revision + 1, updated_at = $3 \
             WHERE aggregate_id = $1 AND remaining_quantity >= $2",
        )
        .bind(drop_aggregate_id)
        .bind(units)
        .bind(now)
        .execute(&mut **tx)
        .await
        .map_err(|e| ResolutionFailure::Internal("drop reacquire".into(), e.to_string()))?;
        if debited.rows_affected() != 1 {
            return Err(ResolutionFailure::StockUnavailable);
        }
        sqlx::query(
            "UPDATE drop_purchases SET quantity = quantity + $3 \
             WHERE drop_aggregate_id = $1 AND buyer_pubky = $2",
        )
        .bind(drop_aggregate_id)
        .bind(&order.buyer_pubky)
        .bind(units)
        .execute(&mut **tx)
        .await
        .map_err(|e| ResolutionFailure::Internal("drop counter".into(), e.to_string()))?;
    }

    if let Some(res_id) = locked_auction_reservation_id {
        // Reacquire the lapsed/expired winning reservation and restore its
        // listing quantities; confirm_order then converts it.
        let reacquired = sqlx::query(
            "UPDATE reservations SET status = 'active', expires_at = $2, updated_at = $3 \
             WHERE id = $1 AND status IN ('expired', 'released')",
        )
        .bind(res_id)
        .bind(now + chrono::Duration::hours(1))
        .bind(now)
        .execute(&mut **tx)
        .await
        .map_err(|e| ResolutionFailure::Internal("reservation reacquire".into(), e.to_string()))?;
        if reacquired.rows_affected() != 1 {
            return Err(ResolutionFailure::StockUnavailable);
        }
    }

    // Each line: available -> reserved under the quantity guard (this also
    // covers the auction listing, whose quantities the reservation expiry
    // returned). The listing state follows the same rule as the ordinary
    // hold acquisition: fully reserved means `reserved`.
    let lines = order.lines.as_array().expect("order lines are an array");
    for line in lines {
        let aggregate_id = line["listing_aggregate_id"]
            .as_str()
            .expect("order line carries its listing aggregate id");
        let quantity = line["quantity"].as_i64().expect("line quantity");
        let live: Option<(i64, Option<chrono::DateTime<Utc>>, bool)> = sqlx::query_as(
            "SELECT available_quantity, recreated_at, made_to_order FROM listings \
             WHERE aggregate_id = $1 AND deleted_at IS NULL FOR UPDATE",
        )
        .bind(aggregate_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| ResolutionFailure::Internal("listing reacquire".into(), e.to_string()))?;
        let Some((listing_available, recreated_at, listing_made_to_order)) = live else {
            return Err(ResolutionFailure::StockUnavailable);
        };
        if recreated_at.is_some_and(|recreated| recreated > order.created_at) {
            return Err(ResolutionFailure::StockUnavailable);
        }
        let rows = crate::variant_stock::lock_rows(tx, aggregate_id)
            .await
            .map_err(|e| ResolutionFailure::Internal("variant rows".into(), e.to_string()))?;
        let Ok(row) = crate::variant_stock::resolve_held(&rows, line["variant_id"].as_str()) else {
            return Err(ResolutionFailure::StockUnavailable);
        };
        if !row.enabled || (!row.made_to_order && row.available_quantity < quantity) {
            return Err(ResolutionFailure::StockUnavailable);
        }
        let variant_id = row.variant_id.clone();
        let reacquired = crate::variant_stock::reserve(tx, aggregate_id, &variant_id, quantity)
            .await
            .map_err(|e| ResolutionFailure::Internal("variant reacquire".into(), e.to_string()))?;
        if !reacquired {
            return Err(ResolutionFailure::StockUnavailable);
        }
        let state = crate::variant_stock::state_after_claim(
            listing_available,
            quantity,
            listing_made_to_order,
        );
        sqlx::query(
            "UPDATE listings SET server_revision = server_revision + 1, state = $2, \
             updated_at = $3 WHERE aggregate_id = $1",
        )
        .bind(aggregate_id)
        .bind(state)
        .bind(now)
        .execute(&mut **tx)
        .await
        .map_err(|e| ResolutionFailure::Internal("listing reacquire".into(), e.to_string()))?;
    }

    if order.auction_aggregate_id.is_none() {
        sqlx::query("UPDATE orders SET stock_held = true, updated_at = $2 WHERE id = $1")
            .bind(order.id)
            .bind(now)
            .execute(&mut **tx)
            .await
            .map_err(|e| ResolutionFailure::Internal("order hold flag".into(), e.to_string()))?;
    }
    Ok(())
}

pub const REFUND_REQUIRED_PAID_MESSAGE: &str =
    "This payment cannot complete the order. Return the funds, then record the refund.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LateMoneyOutcome {
    CompletedOrder {
        processed_at: DateTime<Utc>,
    },
    RefundRequired {
        processed_at: DateTime<Utc>,
    },
    HeldLateSettlement {
        processed_at: DateTime<Utc>,
    },
    /// A free unit on a seller-confirmed order: the seller resolves it.
    SellerReview {
        processed_at: DateTime<Utc>,
    },
    AmountMismatch {
        processed_at: DateTime<Utc>,
    },
}

impl LateMoneyOutcome {
    /// Authoritative post-lock timestamp at which this late-money outcome was
    /// evaluated and persisted.
    pub(crate) fn processed_at(self) -> DateTime<Utc> {
        match self {
            Self::CompletedOrder { processed_at }
            | Self::RefundRequired { processed_at }
            | Self::HeldLateSettlement { processed_at }
            | Self::SellerReview { processed_at }
            | Self::AmountMismatch { processed_at } => processed_at,
        }
    }
}

/// Whether a still-payable auction order lost its winning reservation to the
/// expiry sweep (the unit is already back on the listing). Money for such an
/// order must take [`apply_late_money`]: the sweep can run between the
/// buyer's on-time payment and the worker's first sight of it, and the plain
/// confirmation refuses a lapsed hold, which used to park the payment in
/// `manual_review` with no reason.
pub(crate) async fn auction_hold_lapsed(
    tx: &mut Transaction<'_, Postgres>,
    order: &OrderRow,
) -> Result<bool, sqlx::Error> {
    let Some(auction_aggregate_id) = &order.auction_aggregate_id else {
        return Ok(false);
    };
    if order.state != "pending_payment" {
        return Ok(false);
    }
    let Some(res_id) = crate::handlers::auction_reservation_id(&mut **tx, order.id).await? else {
        return Ok(false);
    };
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM reservations \
         WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
           AND status = 'expired')",
    )
    .bind(res_id)
    .bind(auction_aggregate_id)
    .bind(&order.buyer_pubky)
    .fetch_one(&mut **tx)
    .await
}

/// Materializes an overdue (expired-but-unswept or lock-crossing) winning
/// auction reservation in canonical lock order (seller advisory lock,
/// reservations, drops and drop_purchases, listings, variant inventory),
/// returning `Ok(true)` whenever the auction hold has lapsed (either already
/// swept by `expiry::expire_due_reservations` or expired right here) so
/// verified real money follows the exact same `apply_late_money` path as when
/// the background sweep ran earlier.
///
/// Returns `Ok(false)` for non-auction orders, orders outside
/// `pending_payment` / `cancelled`, or auction orders whose active winning
/// reservation is still live on post-lock server time.
pub(crate) async fn materialize_lapsed_auction_hold(
    tx: &mut Transaction<'_, Postgres>,
    keys: crate::ConfirmKeys<'_>,
    order: &OrderRow,
    sample_now: impl Fn() -> DateTime<Utc>,
) -> Result<bool, ResolutionFailure> {
    let Some(auction_aggregate_id) = &order.auction_aggregate_id else {
        return Ok(false);
    };
    if !matches!(order.state.as_str(), "pending_payment" | "cancelled") {
        return Ok(false);
    }
    crate::region_fence::lock_seller_for_payment(tx, keys.fence, &order.seller_pubky)
        .await
        .map_err(|e| ResolutionFailure::Internal("seller lock".into(), e.to_string()))?;
    let Some(res_id) = crate::handlers::auction_reservation_id(&mut **tx, order.id)
        .await
        .map_err(|e| ResolutionFailure::Internal("reservation id lookup".into(), e.to_string()))?
    else {
        return Ok(false);
    };
    let active: Option<LockedAuctionReservation> = sqlx::query_as(
        "SELECT id, listing_aggregate_id, buyer_pubky, quantity, drop_aggregate_id, \
                variant_id, expires_at \
         FROM reservations \
         WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
           AND status = 'active' FOR UPDATE",
    )
    .bind(res_id)
    .bind(auction_aggregate_id)
    .bind(&order.buyer_pubky)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| ResolutionFailure::Internal("reservation lock".into(), e.to_string()))?;
    let post_res_now = sample_now();
    if let Some(res) = active {
        if res.expires_at > post_res_now {
            return Ok(false);
        }
        if let Some(drop_id) = &res.drop_aggregate_id {
            let _ = crate::handlers::drops::fetch_drop_for_update(tx, drop_id)
                .await
                .map_err(|e| ResolutionFailure::Internal("drop lock".into(), e.to_string()))?;
            sqlx::query(
                "SELECT 1 FROM drop_purchases \
                 WHERE drop_aggregate_id = $1 AND buyer_pubky = $2 FOR UPDATE",
            )
            .bind(drop_id)
            .bind(&res.buyer_pubky)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| ResolutionFailure::Internal("drop purchase lock".into(), e.to_string()))?;
        }
        crate::handlers::lock_listings_in_order(
            tx,
            std::iter::once(res.listing_aggregate_id.as_str()),
        )
        .await
        .map_err(|e| ResolutionFailure::Internal("listing locks".into(), e.to_string()))?;
        let _ = crate::variant_stock::lock_rows(tx, &res.listing_aggregate_id)
            .await
            .map_err(|e| ResolutionFailure::Internal("variant lock".into(), e.to_string()))?;
        let expire_now = sample_now();
        release_locked_auction_reservation(tx, &res, expire_now).await?;
        return Ok(true);
    }
    auction_hold_lapsed(tx, order)
        .await
        .map_err(|e| ResolutionFailure::Internal("auction hold check".into(), e.to_string()))
}

/// Late money observed after the hold window: one transaction, listing
/// `FOR UPDATE` via [`reacquire_hold`]. Money whose amount does not match
/// what the order asked for (`amount_mismatch`) waits in `manual_review`
/// with `review_reason=amount_mismatch`, exactly as on-time money does, and
/// is decided before any stock, limit or delivery check: it never completes
/// the order and never re-takes the unit. Of the rest, stock free completes
/// the order (`late_completion`), unless `seller_decides`: money a
/// seller-confirmed order's seller has not attested waits in `manual_review`
/// with `review_reason=late_settlement` instead, and the seller's `paid`
/// resolution completes it. Stock gone stamps `refund_required` and never
/// pays. A still-held pending order keeps the existing `manual_review` path
/// with `review_reason=late_settlement` and does not reacquire.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_late_money(
    tx: &mut Transaction<'_, Postgres>,
    keys: crate::ConfirmKeys<'_>,
    payment: &PaymentRow,
    order: &OrderRow,
    amount_mismatch: bool,
    seller_decides: bool,
    command_id: Uuid,
    event_actor: &str,
    now: DateTime<Utc>,
) -> Result<LateMoneyOutcome, ResolutionFailure> {
    // Only the seller or the seller-window reaper moves an order waiting
    // for its seller; every caller rolls back on this error.
    if order.paykit_request_state.as_deref() == Some("awaiting_seller_confirmation") {
        return Err(ResolutionFailure::Internal(
            "late money".into(),
            "the order is awaiting seller confirmation".into(),
        ));
    }
    let post_lock_now = || keys.clock.map_or(now, |clock| now.max(clock.now()));
    // Materialize any overdue unswept auction reservation in canonical lock
    // order before evaluating mismatch, delivery, annual-cap, or reacquire
    // branches so swept and unswept expired reservations behave identically
    // and an expired reservation can never remain active under manual_review.
    let _ = Box::pin(materialize_lapsed_auction_hold(
        tx,
        keys,
        order,
        post_lock_now,
    ))
    .await?;
    let now = post_lock_now();
    if amount_mismatch {
        let event_id = stamp_review_reason(
            tx,
            payment,
            "amount_mismatch",
            "manual_review",
            command_id,
            event_actor,
            now,
        )
        .await?;
        if payment.adapter == "paykit" {
            insert_bitcoin_manual_review_intent(
                tx,
                event_id,
                &order.seller_pubky,
                order.id,
                BitcoinReviewNotice::AmountMismatch,
                now,
            )
            .await
            .map_err(|e| {
                ResolutionFailure::Internal("review notification".into(), e.to_string())
            })?;
        }
        return Ok(LateMoneyOutcome::AmountMismatch { processed_at: now });
    }
    // A digital order the seller can no longer deliver takes the stock-gone
    // shape (digital delivery design §6 D3) before any other late-money
    // branch: a still-held order releases its hold, a lapsed one never
    // reacquires stock.
    let undeliverable = crate::handlers::digital_orders::unpinnable(tx, order)
        .await
        .map_err(|e| ResolutionFailure::Internal("digital pin check".into(), e.to_string()))?;
    if undeliverable {
        let (_, refunded_at) = Box::pin(refund_required(
            tx,
            payment,
            order,
            "digital delivery unavailable at payment",
            command_id,
            event_actor,
            post_lock_now,
        ))
        .await?;
        return Ok(LateMoneyOutcome::RefundRequired {
            processed_at: refunded_at,
        });
    }
    let still_held = order.state == "pending_payment" && order.stock_held;
    if still_held {
        hold_late_settlement(tx, payment, order, command_id, event_actor, now).await?;
        return Ok(LateMoneyOutcome::HeldLateSettlement { processed_at: now });
    }

    // The EU seller limits (legal launch plan C4, annual limit and re-confirmation): late money that
    // would cross it is never marked paid. It takes the refund-required
    // shape, like money whose unit is gone. Checked before the reacquire so
    // the per-seller counter lock stays ahead of the listing locks.
    let now = if let Some(modes) = keys.fence {
        match crate::region_fence::recheck_at_payment(tx, modes, order.id, post_lock_now).await {
            Ok(fence_now) => fence_now,
            Err(failure) if crate::region_fence::is_limit_at_payment(&failure) => {
                let (_, refunded_at) = Box::pin(refund_required(
                    tx,
                    payment,
                    order,
                    "seller annual limit reached",
                    command_id,
                    event_actor,
                    post_lock_now,
                ))
                .await?;
                return Ok(LateMoneyOutcome::RefundRequired {
                    processed_at: refunded_at,
                });
            }
            Err(failure) => {
                return Err(ResolutionFailure::Internal(
                    "annual limit check".into(),
                    failure.message().to_string(),
                ));
            }
        }
    } else {
        now
    };
    // A failed reacquire must leave nothing behind: the reservation flip or
    // drop debit it already made would otherwise outlive the refund path.
    // When the seller decides, the reacquire only tells a free unit from a
    // gone one and is always undone: the seller's `paid` resolution re-takes
    // the unit itself.
    let mut reacquire = sqlx::Acquire::begin(&mut **tx)
        .await
        .map_err(|e| ResolutionFailure::Internal("reacquire savepoint".into(), e.to_string()))?;
    let reacquired = Box::pin(reacquire_hold(&mut reacquire, order, || {
        post_lock_now().max(now)
    }))
    .await;
    match reacquired {
        Ok(()) if !seller_decides => reacquire.commit().await,
        _ => reacquire.rollback().await,
    }
    .map_err(|e| ResolutionFailure::Internal("reacquire savepoint".into(), e.to_string()))?;
    match reacquired {
        Ok(()) if seller_decides => {
            let review_at = post_lock_now();
            hold_late_settlement(tx, payment, order, command_id, event_actor, review_at).await?;
            Ok(LateMoneyOutcome::SellerReview {
                processed_at: review_at,
            })
        }
        Ok(()) => Box::pin(complete_late_order(
            tx,
            keys,
            payment,
            order,
            command_id,
            event_actor,
            now,
        ))
        .await
        .map(|processed_at| LateMoneyOutcome::CompletedOrder { processed_at }),
        Err(ResolutionFailure::StockUnavailable) => {
            let (_, refunded_at) = Box::pin(refund_required(
                tx,
                payment,
                order,
                "payment window elapsed",
                command_id,
                event_actor,
                post_lock_now,
            ))
            .await?;
            Ok(LateMoneyOutcome::RefundRequired {
                processed_at: refunded_at,
            })
        }
        Err(other) => Err(other),
    }
}

/// Late money that waits for the seller: payment `manual_review` with
/// `review_reason = late_settlement`, and a Paykit seller told to resolve it.
async fn hold_late_settlement(
    tx: &mut Transaction<'_, Postgres>,
    payment: &PaymentRow,
    order: &OrderRow,
    command_id: Uuid,
    event_actor: &str,
    now: DateTime<Utc>,
) -> Result<(), ResolutionFailure> {
    let event_id = stamp_review_reason(
        tx,
        payment,
        "late_settlement",
        "manual_review",
        command_id,
        event_actor,
        now,
    )
    .await?;
    if payment.adapter == "paykit" {
        insert_bitcoin_manual_review_intent(
            tx,
            event_id,
            &order.seller_pubky,
            order.id,
            BitcoinReviewNotice::LateSettlement,
            now,
        )
        .await
        .map_err(|e| ResolutionFailure::Internal("review notification".into(), e.to_string()))?;
    }
    Ok(())
}

#[derive(sqlx::FromRow)]
struct LockedAuctionReservation {
    id: Uuid,
    listing_aggregate_id: String,
    buyer_pubky: String,
    quantity: i64,
    drop_aggregate_id: Option<String>,
    variant_id: Option<String>,
    expires_at: DateTime<Utc>,
}

/// Pre-locks every reservation, drop, listing, and variant inventory row that
/// releasing `order`'s hold will mutate, in canonical lock order (reservations,
/// drops and drop_purchases, listings in ascending `aggregate_id`, then
/// `listing_variant_inventory`), so the caller can sample one authoritative
/// post-lock timestamp before writing any review, cancellation, or inventory
/// records.
async fn lock_release_rows(
    tx: &mut Transaction<'_, Postgres>,
    order: &OrderRow,
) -> Result<Option<LockedAuctionReservation>, ResolutionFailure> {
    if order.state != "pending_payment" {
        return Ok(None);
    }
    if let Some(auction_aggregate_id) = &order.auction_aggregate_id {
        let Some(res_id) = crate::handlers::auction_reservation_id(&mut **tx, order.id)
            .await
            .map_err(|e| {
                ResolutionFailure::Internal("reservation id lookup".into(), e.to_string())
            })?
        else {
            return Ok(None);
        };
        let active: Option<LockedAuctionReservation> = sqlx::query_as(
            "SELECT id, listing_aggregate_id, buyer_pubky, quantity, drop_aggregate_id, \
                    variant_id, expires_at \
             FROM reservations \
             WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
               AND status = 'active' FOR UPDATE",
        )
        .bind(res_id)
        .bind(auction_aggregate_id)
        .bind(&order.buyer_pubky)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| ResolutionFailure::Internal("reservation lock".into(), e.to_string()))?;
        if let Some(res) = active {
            if let Some(drop_id) = &res.drop_aggregate_id {
                let _ = crate::handlers::drops::fetch_drop_for_update(tx, drop_id)
                    .await
                    .map_err(|e| ResolutionFailure::Internal("drop lock".into(), e.to_string()))?;
                sqlx::query(
                    "SELECT 1 FROM drop_purchases \
                     WHERE drop_aggregate_id = $1 AND buyer_pubky = $2 FOR UPDATE",
                )
                .bind(drop_id)
                .bind(&res.buyer_pubky)
                .fetch_optional(&mut **tx)
                .await
                .map_err(|e| {
                    ResolutionFailure::Internal("drop purchase lock".into(), e.to_string())
                })?;
            }
            crate::handlers::lock_listings_in_order(
                tx,
                std::iter::once(res.listing_aggregate_id.as_str()),
            )
            .await
            .map_err(|e| ResolutionFailure::Internal("listing locks".into(), e.to_string()))?;
            let _ = crate::variant_stock::lock_rows(tx, &res.listing_aggregate_id)
                .await
                .map_err(|e| ResolutionFailure::Internal("variant lock".into(), e.to_string()))?;
            return Ok(Some(res));
        }
        return Ok(None);
    }
    if order.stock_held {
        if let Some(drop_id) = &order.drop_aggregate_id {
            let _ = crate::handlers::drops::fetch_drop_for_update(tx, drop_id)
                .await
                .map_err(|e| ResolutionFailure::Internal("drop lock".into(), e.to_string()))?;
            sqlx::query(
                "SELECT 1 FROM drop_purchases \
                 WHERE drop_aggregate_id = $1 AND buyer_pubky = $2 FOR UPDATE",
            )
            .bind(drop_id)
            .bind(&order.buyer_pubky)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| ResolutionFailure::Internal("drop purchase lock".into(), e.to_string()))?;
        }
        let mut listing_ids: Vec<&str> = crate::handlers::order_line_listings(order).collect();
        listing_ids.sort_unstable();
        listing_ids.dedup();
        crate::handlers::lock_listings_in_order(tx, listing_ids.iter().copied())
            .await
            .map_err(|e| ResolutionFailure::Internal("listing locks".into(), e.to_string()))?;
        for aggregate_id in &listing_ids {
            let _ = crate::variant_stock::lock_rows(tx, aggregate_id)
                .await
                .map_err(|e| ResolutionFailure::Internal("variant lock".into(), e.to_string()))?;
        }
    }
    Ok(None)
}

/// Releases an already-locked active auction reservation at post-lock `now`,
/// marking it `expired` (with `inventory.reservation_expired`, matching
/// `expiry::expire_due_reservations`) when `expires_at <= now` or `released`
/// otherwise, so a subsequent reservation sweep is a guaranteed no-op.
async fn release_locked_auction_reservation(
    tx: &mut Transaction<'_, Postgres>,
    res: &LockedAuctionReservation,
    now: DateTime<Utc>,
) -> Result<(), ResolutionFailure> {
    let expired = res.expires_at <= now;
    let next_status = if expired { "expired" } else { "released" };
    let flipped = sqlx::query(
        "UPDATE reservations SET status = $2, updated_at = $3 \
         WHERE id = $1 AND status = 'active'",
    )
    .bind(res.id)
    .bind(next_status)
    .bind(now)
    .execute(&mut **tx)
    .await
    .map_err(|e| ResolutionFailure::Internal("reservation release".into(), e.to_string()))?;
    if flipped.rows_affected() != 1 {
        return Ok(());
    }
    if let Some(drop_id) = &res.drop_aggregate_id {
        let credited = crate::handlers::drops::credit_drop_release(
            tx,
            drop_id,
            &res.buyer_pubky,
            res.quantity,
            now,
        )
        .await
        .map_err(|e| ResolutionFailure::Internal("drop credit".into(), e.to_string()))?;
        if !credited {
            return Err(ResolutionFailure::Internal(
                "drop credit".into(),
                "expired reservation could not credit drop".into(),
            ));
        }
    }
    let rows = crate::variant_stock::lock_rows(tx, &res.listing_aggregate_id)
        .await
        .map_err(|e| ResolutionFailure::Internal("variant lock".into(), e.to_string()))?;
    let row = crate::variant_stock::resolve_held(&rows, res.variant_id.as_deref()).map_err(
        |refusal| {
            ResolutionFailure::Internal(
                "variant release".into(),
                refusal.held_failure().message().to_string(),
            )
        },
    )?;
    if !crate::variant_stock::release(
        tx,
        &res.listing_aggregate_id,
        &row.variant_id,
        res.quantity,
        crate::variant_stock::Held::Reserved,
    )
    .await
    .map_err(|e| ResolutionFailure::Internal("hold release".into(), e.to_string()))?
    {
        return Err(ResolutionFailure::Internal(
            "hold release".into(),
            "auction reservation is no longer held by its listing".into(),
        ));
    }
    let (new_revision,): (i64,) = sqlx::query_as(&format!(
        "UPDATE listings SET server_revision = server_revision + 1, state = {}, \
         updated_at = $2 WHERE aggregate_id = $1 RETURNING server_revision",
        crate::variant_stock::STATE_FROM_TOTALS_SQL
    ))
    .bind(&res.listing_aggregate_id)
    .bind(now)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| ResolutionFailure::Internal("listing release update".into(), e.to_string()))?;
    if expired {
        sqlx::query(
            "INSERT INTO events (id, command_id, aggregate_id, revision, actor_pubky, kind, \
             occurred_at) VALUES ($1, $2, $3, $4, $5, 'inventory.reservation_expired', $6)",
        )
        .bind(Uuid::new_v4())
        .bind(res.id)
        .bind(&res.listing_aggregate_id)
        .bind(new_revision)
        .bind(&res.buyer_pubky)
        .bind(now)
        .execute(&mut **tx)
        .await
        .map_err(|e| {
            ResolutionFailure::Internal("reservation expiry event".into(), e.to_string())
        })?;
    }
    Ok(())
}

/// The #50 stock-gone shape: payment `manual_review` with
/// `review_reason = refund_required`, a pending order cancelled with any
/// hold it still holds released, both parties notified, no receipt. Shared
/// by late money whose unit is gone, expired-unswept auction holds, and a
/// digital order that cannot be delivered when its money arrives.
///
/// Acquires all required reservation, drop, listing, and variant inventory
/// locks before evaluating `sample_now()`, stamps every record with that
/// single authoritative post-lock timestamp, and returns `(event_id, now)`.
pub(crate) async fn refund_required(
    tx: &mut Transaction<'_, Postgres>,
    payment: &PaymentRow,
    order: &OrderRow,
    cancellation_reason: &str,
    command_id: Uuid,
    event_actor: &str,
    sample_now: impl FnOnce() -> DateTime<Utc>,
) -> Result<(Uuid, DateTime<Utc>), ResolutionFailure> {
    let locked_reservation = lock_release_rows(tx, order).await?;
    let now = sample_now();
    if order.state == "pending_payment" {
        if let Some(res) = locked_reservation.as_ref() {
            release_locked_auction_reservation(tx, res, now).await?;
        } else if order.stock_held && order.auction_aggregate_id.is_none() {
            crate::handlers::cancellation::credit_order_drop(tx, order, now)
                .await
                .map_err(|e| ResolutionFailure::Internal("drop credit".into(), e.to_string()))?
                .map_err(|failure| {
                    ResolutionFailure::Internal("drop credit".into(), failure.message().to_string())
                })?;
            release_lines(tx, order, HeldQuantity::Reserved, now)
                .await
                .map_err(|e| ResolutionFailure::Internal("hold release".into(), e.to_string()))?
                .map_err(|failure| {
                    ResolutionFailure::Internal(
                        "hold release".into(),
                        failure.message().to_string(),
                    )
                })?;
        }
    }
    let event_id = stamp_review_reason(
        tx,
        payment,
        "refund_required",
        "manual_review",
        command_id,
        event_actor,
        now,
    )
    .await?;
    if order.state == "pending_payment" {
        // Same revision-bumping path as `expire_held_order`: the event
        // revision is the `RETURNING` value, never in-memory
        // `order.revision + 1` against an unbumped row.
        let cas: Option<(i64,)> = sqlx::query_as(
            "UPDATE orders SET state = 'cancelled', revision = revision + 1, \
             cancellation_reason = $3, stock_held = false, \
             hold_expires_at = NULL, updated_at = $2 \
             WHERE id = $1 AND state = 'pending_payment' RETURNING revision",
        )
        .bind(order.id)
        .bind(now)
        .bind(cancellation_reason)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| ResolutionFailure::Internal("late cancel".into(), e.to_string()))?;
        if let Some((order_revision,)) = cas {
            insert_event(
                tx,
                command_id,
                &ids::order_aggregate_id(order.id),
                order_revision,
                event_actor,
                "order.cancelled",
                now,
            )
            .await
            .map_err(|e| ResolutionFailure::Internal("late cancel event".into(), e.to_string()))?;
        }
    }
    for recipient in [&order.buyer_pubky, &order.seller_pubky] {
        insert_notification_intent(
            tx,
            event_id,
            "payment_refund_required",
            recipient,
            event_actor,
            &ids::order_aggregate_id(order.id),
            None,
            now,
        )
        .await
        .map_err(|e| ResolutionFailure::Internal("refund notification".into(), e.to_string()))?;
    }
    Ok((event_id, now))
}

async fn complete_late_order(
    tx: &mut Transaction<'_, Postgres>,
    keys: crate::ConfirmKeys<'_>,
    payment: &PaymentRow,
    order: &OrderRow,
    command_id: Uuid,
    event_actor: &str,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, ResolutionFailure> {
    let order_for_confirm = fetch_order_for_update(tx, order.id)
        .await
        .map_err(|e| ResolutionFailure::Internal("late order re-read".into(), e.to_string()))?
        .ok_or_else(|| {
            ResolutionFailure::Internal("late order re-read".into(), "order missing".into())
        })?;
    let (confirmed, confirm_now) = match Box::pin(crate::handlers::payment::confirm_order(
        tx,
        event_actor,
        command_id,
        payment,
        order_for_confirm,
        keys,
        now,
    ))
    .await
    .map_err(|e| ResolutionFailure::Internal("late confirmation".into(), e.to_string()))?
    {
        Ok((confirmed, _receipt, _event, confirm_now)) => (confirmed, confirm_now),
        Err(failure) => {
            return Err(ResolutionFailure::Internal(
                "late confirmation".into(),
                failure.message().to_string(),
            ));
        }
    };
    let cas: Option<(i64,)> = sqlx::query_as(
        "UPDATE payments SET state = 'confirmed', revision = revision + 1, \
         review_reason = NULL, updated_at = $2 \
         WHERE id = $1 AND state IN ('expired', 'awaiting_entitlement', 'manual_review') \
         AND resolution_outcome IS NULL RETURNING revision",
    )
    .bind(payment.id)
    .bind(confirm_now)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| ResolutionFailure::Internal("late payment confirm".into(), e.to_string()))?;
    let Some((revision,)) = cas else {
        return Err(ResolutionFailure::Internal(
            "late payment confirm".into(),
            "payment could not enter confirmed".into(),
        ));
    };
    let event_id = insert_event(
        tx,
        command_id,
        &ids::payment_aggregate_id(payment.id),
        revision,
        event_actor,
        "payment.confirmed",
        confirm_now,
    )
    .await
    .map_err(|e| ResolutionFailure::Internal("late confirm event".into(), e.to_string()))?;
    for recipient in [&confirmed.buyer_pubky, &confirmed.seller_pubky] {
        insert_notification_intent(
            tx,
            event_id,
            "payment_confirmed",
            recipient,
            event_actor,
            &ids::order_aggregate_id(confirmed.id),
            None,
            confirm_now,
        )
        .await
        .map_err(|e| {
            ResolutionFailure::Internal("late confirm notification".into(), e.to_string())
        })?;
    }
    Ok(confirm_now)
}

async fn stamp_review_reason(
    tx: &mut Transaction<'_, Postgres>,
    payment: &PaymentRow,
    reason: &str,
    target_state: &str,
    command_id: Uuid,
    event_actor: &str,
    now: DateTime<Utc>,
) -> Result<Uuid, ResolutionFailure> {
    let cas: Option<(i64,)> = sqlx::query_as(
        "UPDATE payments SET state = $2, revision = revision + 1, review_reason = $3, \
         manual_review_entered_at = CASE WHEN $2 = 'manual_review' THEN $4 ELSE manual_review_entered_at END, \
         updated_at = $4 \
         WHERE id = $1 AND state IN ('expired', 'awaiting_entitlement', 'manual_review', 'detected') \
         AND resolution_outcome IS NULL RETURNING revision",
    )
    .bind(payment.id)
    .bind(target_state)
    .bind(reason)
    .bind(now)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| ResolutionFailure::Internal("stamp review_reason".into(), e.to_string()))?;
    let Some((revision,)) = cas else {
        return Err(ResolutionFailure::Internal(
            "stamp review_reason".into(),
            "payment could not enter review".into(),
        ));
    };
    insert_event(
        tx,
        command_id,
        &ids::payment_aggregate_id(payment.id),
        revision,
        event_actor,
        "payment.manual_review",
        now,
    )
    .await
    .map_err(|e| ResolutionFailure::Internal("review event".into(), e.to_string()))
}

/// A drop transition needs a command id for its event; reacquisition emits
/// none of its own, so a fresh id keeps the transition event traceable.
fn inputless_command_id() -> Uuid {
    Uuid::new_v4()
}

/// `refunded`: payment confirmed with `resolution_outcome='refunded'`, the
/// order moves to `refunded_external` with the validated reference
/// recorded, and the hold releases per the frozen matrix.
async fn apply_refunded_effects(
    tx: &mut Transaction<'_, Postgres>,
    order: &OrderRow,
    _payment: &PaymentRow,
    input: &ResolutionInput<'_>,
    sample_now: impl FnOnce() -> DateTime<Utc>,
) -> Result<(OrderRow, DateTime<Utc>), ResolutionFailure> {
    let (current, now) = if order.state == "pending_payment" {
        cancel_held_order(
            tx,
            order,
            input,
            "refunded by the seller after manual review",
            sample_now,
        )
        .await?
    } else {
        (order.clone(), sample_now())
    };
    if current.state != "cancelled" {
        return Err(ResolutionFailure::Internal(
            "refund effects".into(),
            format!("order in unexpected state {}", current.state),
        ));
    }
    // A Bitcoin refund is the frozen observed amount in sats. A USDT refund
    // is the USDT amount received in order units, sent to the address the
    // buyer confirmed, which is copied into the record.
    let usdt_destination = if is_usdt_order(order) {
        let destination = refund_destination::fetch(tx, order.id)
            .await
            .map_err(|e| ResolutionFailure::Internal("refund destination".into(), e.to_string()))?
            .ok_or_else(|| {
                ResolutionFailure::Internal(
                    "refund destination".into(),
                    "the buyer has not confirmed a refund address".into(),
                )
            })?;
        let Some(tx_hash) = input.refund_reference else {
            return Err(ResolutionFailure::Internal(
                "refund reference".into(),
                "USDT manual-review refund is missing a transaction hash".into(),
            ));
        };
        let unique = refund_destination::claim_unique_usdt_refund_tx(tx, order.id, tx_hash)
            .await
            .map_err(|e| {
                ResolutionFailure::Internal("refund hash uniqueness".into(), e.to_string())
            })?;
        if !unique {
            return Err(ResolutionFailure::RefundTransactionAlreadyRecorded);
        }
        Some(destination)
    } else {
        None
    };
    let amount_minor = if usdt_destination.is_some() {
        refund_destination::recordable_refund_amount_minor(order)
    } else {
        order.paykit_observed_sats
    };
    let Some(amount_minor) = amount_minor else {
        return Err(ResolutionFailure::Internal(
            "refund requires manual confirmation".into(),
            if usdt_destination.is_some() {
                "the order's USDT amount does not convert to a positive amount in order units"
                    .into()
            } else {
                "the Paykit observed amount has not been frozen".into()
            },
        ));
    };
    let unit = match &usdt_destination {
        Some(_) if order.currency != "USD" => RefundUnit::Usdt0,
        Some(_) => RefundUnit::Order,
        None => RefundUnit::Sat,
    };
    let mut external_refund = json!({
        "amount_minor": amount_minor,
        "amount_unit": unit.as_str(),
        "transaction_id": input.refund_reference,
        "recorded_at": format_timestamp(now),
    });
    if let Some(destination) = &usdt_destination {
        external_refund["destination_address"] = json!(destination.address);
    }
    let updated: OrderRow = sqlx::query_as(&format!(
        "UPDATE orders SET revision = revision + 1, state = 'refunded_external', \
         external_refund = $3, updated_at = $4 WHERE id = $1 AND revision = $2 \
         RETURNING {ORDER_COLUMNS}"
    ))
    .bind(order.id)
    .bind(current.revision)
    .bind(&external_refund)
    .bind(now)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| ResolutionFailure::Internal("refund record".into(), e.to_string()))?;
    let event_id = insert_event(
        tx,
        input.resolution_id,
        &ids::order_aggregate_id(order.id),
        updated.revision,
        input.event_actor,
        "refund.recorded_external",
        now,
    )
    .await
    .map_err(|e| ResolutionFailure::Internal("refund event".into(), e.to_string()))?;
    insert_notification_intent(
        tx,
        event_id,
        "refund_recorded",
        &order.buyer_pubky,
        input.event_actor,
        &ids::order_aggregate_id(order.id),
        None,
        now,
    )
    .await
    .map_err(|e| ResolutionFailure::Internal("refund notification".into(), e.to_string()))?;
    Ok((updated, now))
}

/// `abandoned`: payment expired, the order cancels and releases its hold
/// (or stays cancelled/released), Paykit records `closed` via the pinned
/// resolve row.
async fn apply_abandoned_effects(
    tx: &mut Transaction<'_, Postgres>,
    order: &OrderRow,
    input: &ResolutionInput<'_>,
    sample_now: impl FnOnce() -> DateTime<Utc>,
) -> Result<(OrderRow, DateTime<Utc>), ResolutionFailure> {
    match order.state.as_str() {
        "pending_payment" => {
            cancel_held_order(tx, order, input, "closed after manual review", sample_now).await
        }
        "cancelled" => Ok((order.clone(), sample_now())),
        _ => Err(ResolutionFailure::Internal(
            "abandon effects".into(),
            format!("order in unexpected state {}", order.state),
        )),
    }
}

/// Cancels a held `pending_payment` order inside the caller's transaction:
/// locks the reservation, drop, listing, and variant rows first, samples one
/// authoritative post-lock timestamp, then credits any drop, releases the
/// hold, and writes the cancellation event.
async fn cancel_held_order(
    tx: &mut Transaction<'_, Postgres>,
    order: &OrderRow,
    input: &ResolutionInput<'_>,
    reason: &str,
    sample_now: impl FnOnce() -> DateTime<Utc>,
) -> Result<(OrderRow, DateTime<Utc>), ResolutionFailure> {
    if order.state != "pending_payment" {
        return Err(ResolutionFailure::Internal(
            "cancel effects".into(),
            "order is not pending payment".into(),
        ));
    }
    let _locked_reservation = lock_release_rows(tx, order).await?;
    let now = sample_now();
    if order.auction_aggregate_id.is_some() {
        crate::handlers::cancellation::release_reserved_hold(tx, order, now)
            .await
            .map_err(|e| ResolutionFailure::Internal("reservation release".into(), e.to_string()))?
            .map_err(|failure| {
                ResolutionFailure::Internal(
                    "reservation release".into(),
                    failure.message().to_string(),
                )
            })?;
    } else if order.stock_held {
        crate::handlers::cancellation::credit_order_drop(tx, order, now)
            .await
            .map_err(|e| ResolutionFailure::Internal("drop credit".into(), e.to_string()))?
            .map_err(|failure| {
                ResolutionFailure::Internal("drop credit".into(), failure.message().to_string())
            })?;
        release_lines(tx, order, HeldQuantity::Reserved, now)
            .await
            .map_err(|e| ResolutionFailure::Internal("hold release".into(), e.to_string()))?
            .map_err(|failure| {
                ResolutionFailure::Internal("hold release".into(), failure.message().to_string())
            })?;
    }
    let updated: OrderRow = sqlx::query_as(&format!(
        "UPDATE orders SET revision = revision + 1, state = 'cancelled', \
         cancellation_reason = $3, stock_held = false, hold_expires_at = NULL, updated_at = $4 \
         WHERE id = $1 AND revision = $2 RETURNING {ORDER_COLUMNS}"
    ))
    .bind(order.id)
    .bind(order.revision)
    .bind(reason)
    .bind(now)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| ResolutionFailure::Internal("order cancel".into(), e.to_string()))?;
    let event_id = insert_event(
        tx,
        input.resolution_id,
        &ids::order_aggregate_id(order.id),
        updated.revision,
        input.event_actor,
        "order.cancelled",
        now,
    )
    .await
    .map_err(|e| ResolutionFailure::Internal("cancel event".into(), e.to_string()))?;
    insert_notification_intent(
        tx,
        event_id,
        "order_cancelled",
        &order.buyer_pubky,
        input.event_actor,
        &ids::order_aggregate_id(order.id),
        None,
        now,
    )
    .await
    .map_err(|e| ResolutionFailure::Internal("cancel notification".into(), e.to_string()))?;
    Ok((updated, now))
}

// ---------------------------------------------------------------------------
// The 24-hour seller-confirmation window reaper
// ---------------------------------------------------------------------------

/// Maximum keyset batches per pass for seller-confirmation and manual-review
/// sweeps so failing or waiting rows cannot starve newer orders behind them.
const REVIEW_SWEEP_BATCH_SIZE: i64 = 100;
const REVIEW_SWEEP_MAX_BATCHES: u32 = 20;

/// Routes every elapsed seller-confirmation window to `manual_review`: one
/// conditional UPDATE predicated on `awaiting_seller_confirmation` (first
/// committer wins against a seller confirm; a losing pass changes nothing),
/// then the payment CAS with the entry stamp. The hold is PRESERVED, and the
/// seven-day inactivity clock and two-business-day SLA start here.
pub async fn route_due_seller_confirmation_windows(
    state: &AppState,
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    let pool = &state.pool;
    let mut routed = 0u64;
    let mut cursor: Option<(DateTime<Utc>, Uuid)> = None;
    for _ in 0..REVIEW_SWEEP_MAX_BATCHES {
        let due: Vec<(Uuid, DateTime<Utc>)> = sqlx::query_as(
            "SELECT id, paykit_seller_confirmation_deadline FROM orders \
             WHERE paykit_request_state = 'awaiting_seller_confirmation' \
             AND paykit_seller_confirmation_deadline IS NOT NULL \
             AND paykit_seller_confirmation_deadline <= $1 \
             AND ($2::timestamptz IS NULL \
                  OR (paykit_seller_confirmation_deadline, id) > ($2, $3)) \
             ORDER BY paykit_seller_confirmation_deadline, id LIMIT $4",
        )
        .bind(now)
        .bind(cursor.map(|(deadline, _)| deadline))
        .bind(cursor.map(|(_, id)| id))
        .bind(REVIEW_SWEEP_BATCH_SIZE)
        .fetch_all(pool)
        .await?;
        let fetched = due.len() as i64;
        if let Some((last_id, last_deadline)) = due.last().copied() {
            cursor = Some((last_deadline, last_id));
        }
        for (order_id, _) in due {
            match route_one_seller_confirmation_window(state, order_id, now).await {
                Ok(true) => routed += 1,
                Ok(false) => {}
                Err(error) => {
                    tracing::error!(
                        order_id = %order_id,
                        error = %error,
                        "seller-window routing failed for one order; continuing the batch"
                    );
                }
            }
        }
        if fetched < REVIEW_SWEEP_BATCH_SIZE {
            break;
        }
    }
    Ok(routed)
}

async fn route_one_seller_confirmation_window(
    state: &AppState,
    order_id: Uuid,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let pool = &state.pool;
    let mut tx = pool.begin().await?;
    // Canonical lock order: payment first, then the order CAS.
    let payment: Option<(Uuid, String)> =
        sqlx::query_as("SELECT id, buyer_pubky FROM payments WHERE order_id = $1 FOR UPDATE")
            .bind(order_id)
            .fetch_optional(&mut *tx)
            .await?;
    let Some((payment_id, buyer_pubky)) = payment else {
        anyhow::bail!("order {order_id} has no payment row");
    };
    // The decision: one conditional UPDATE predicated on the state. The
    // seller-confirm CAS is the same predicate, so first committer wins.
    let won = sqlx::query(
        "UPDATE orders SET paykit_request_state = 'confirmed', \
         paykit_seller_confirmation_entered_at = NULL, \
         paykit_seller_confirmation_deadline = NULL, hold_expires_at = NULL, \
         paykit_observed_sats = COALESCE(paykit_observed_sats, \
             (paykit_observation->>'observed_sats')::bigint), updated_at = $2 \
         WHERE id = $1 AND paykit_request_state = 'awaiting_seller_confirmation'",
    )
    .bind(order_id)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    if won.rows_affected() != 1 {
        tx.rollback().await?;
        return Ok(false);
    }
    let cas: Option<(i64,)> = sqlx::query_as(
        "UPDATE payments SET state = 'manual_review', revision = revision + 1, \
         manual_review_entered_at = $2, updated_at = $2 \
         WHERE id = $1 AND state = 'awaiting_entitlement' RETURNING revision",
    )
    .bind(payment_id)
    .bind(now)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((payment_revision,)) = cas else {
        anyhow::bail!(
            "order {order_id} won the seller-window CAS but its payment was not awaiting_entitlement"
        );
    };
    let event_id = insert_event(
        &mut tx,
        Uuid::new_v4(),
        &ids::payment_aggregate_id(payment_id),
        payment_revision,
        &buyer_pubky,
        "payment.manual_review",
        now,
    )
    .await?;
    // The seller must act; the buyer's item stays held.
    let seller_pubky: (String,) = sqlx::query_as("SELECT seller_pubky FROM orders WHERE id = $1")
        .bind(order_id)
        .fetch_one(&mut *tx)
        .await?;
    insert_bitcoin_manual_review_intent(
        &mut tx,
        event_id,
        &seller_pubky.0,
        order_id,
        BitcoinReviewNotice::SellerConfirmationWindowElapsed,
        now,
    )
    .await?;
    tx.commit().await?;
    tracing::info!(
        order_id = %order_id,
        "seller-confirmation window elapsed; routed the payment to manual_review (hold preserved)"
    );
    Ok(true)
}

// ---------------------------------------------------------------------------
// The manual-review watch: two-business-day SLA alerts + seven-day reaper
// ---------------------------------------------------------------------------

/// One pass over unresolved Paykit `manual_review` payments: fires the
/// two-business-day seller-response SLA alert exactly once per entry, then
/// applies the seven-day inactivity `abandoned` branch through the SAME
/// CAS the seller's resolve endpoint uses. Returns (sla_alerts, abandoned).
pub async fn watch_manual_reviews(
    state: &AppState,
    now: DateTime<Utc>,
) -> anyhow::Result<(u64, u64)> {
    let pool = &state.pool;
    // Eligible scope: the orders the seller's resolve endpoint accepts (Paykit
    // Bitcoin, and USDT by method or by the asset paid, with the same pins:
    // request reference, invoice id, and the stack pair on the fork only),
    // Paykit adapter, unresolved, and actually due for either the 2-business-day
    // SLA alert (bounded below by 2 calendar days) or 7-day abandonment.
    // Paginated by keyset cursor so already-alerted or failing rows never
    // starve newer orders.
    let sla_calendar_cutoff = now - chrono::Duration::days(SELLER_RESPONSE_SLA_BUSINESS_DAYS);
    let abandon_cutoff = now - chrono::Duration::days(MANUAL_REVIEW_INACTIVITY_DAYS);
    let mut alerts = 0u64;
    let mut abandoned = 0u64;
    let mut cursor: Option<(DateTime<Utc>, Uuid)> = None;
    for _ in 0..REVIEW_SWEEP_MAX_BATCHES {
        let rows: Vec<(Uuid, DateTime<Utc>, Option<DateTime<Utc>>)> = sqlx::query_as(
            "SELECT p.order_id, p.manual_review_entered_at, p.manual_review_sla_alerted_at \
             FROM payments p JOIN orders o ON o.id = p.order_id \
             WHERE p.adapter = 'paykit' \
             AND (o.payment_method IN ('bitcoin', 'paykit', 'usdt') OR o.payment_asset = 'USDT') \
             AND p.state = 'manual_review' AND p.resolution_outcome IS NULL \
             AND p.manual_review_entered_at IS NOT NULL \
             AND ((p.manual_review_sla_alerted_at IS NULL \
                   AND p.manual_review_entered_at <= $1) \
                  OR p.manual_review_entered_at <= $2) \
             AND o.paykit_request_reference IS NOT NULL AND o.paykit_invoice_id IS NOT NULL \
             AND ((o.paykit_api = 'fork' AND o.paykit_stack_id IS NOT NULL \
                   AND o.paykit_stack_endpoint IS NOT NULL) \
                  OR (o.paykit_api = 'upstream' \
                      AND o.paykit_stack_id IS NULL AND o.paykit_stack_endpoint IS NULL)) \
             AND ($3::timestamptz IS NULL \
                  OR (p.manual_review_entered_at, p.order_id) > ($3, $4)) \
             ORDER BY p.manual_review_entered_at, p.order_id LIMIT $5",
        )
        .bind(sla_calendar_cutoff)
        .bind(abandon_cutoff)
        .bind(cursor.map(|(entered_at, _)| entered_at))
        .bind(cursor.map(|(_, order_id)| order_id))
        .bind(REVIEW_SWEEP_BATCH_SIZE)
        .fetch_all(pool)
        .await?;
        let fetched = rows.len() as i64;
        if let Some((last_order_id, last_entered_at, _)) = rows.last().copied() {
            cursor = Some((last_entered_at, last_order_id));
        }
        for (order_id, entered_at, sla_alerted_at) in rows {
            // The SLA: alert on breach, once, and remind the seller that the
            // decision is still theirs. It never transitions authority.
            if sla_alerted_at.is_none()
                && now >= add_business_days(entered_at, SELLER_RESPONSE_SLA_BUSINESS_DAYS)
            {
                let mut tx = pool.begin().await?;
                let stamped: Option<(Uuid, i64, String)> = sqlx::query_as(
                    "UPDATE payments SET manual_review_sla_alerted_at = $2, \
                     revision = revision + 1, updated_at = $2 \
                     WHERE order_id = $1 AND state = 'manual_review' \
                     AND manual_review_sla_alerted_at IS NULL \
                     RETURNING id, revision, seller_pubky",
                )
                .bind(order_id)
                .bind(now)
                .fetch_optional(&mut *tx)
                .await?;
                if let Some((payment_id, revision, seller_pubky)) = stamped {
                    let event_id = insert_event(
                        &mut tx,
                        Uuid::new_v4(),
                        &ids::payment_aggregate_id(payment_id),
                        revision,
                        SYSTEM_ACTOR,
                        "payment.manual_review_overdue",
                        now,
                    )
                    .await?;
                    insert_bitcoin_manual_review_intent(
                        &mut tx,
                        event_id,
                        &seller_pubky,
                        order_id,
                        BitcoinReviewNotice::SellerResponseOverdue,
                        now,
                    )
                    .await?;
                    tx.commit().await?;
                    tracing::error!(
                        order_id = %order_id,
                        "ALERT seller-response SLA breached: a Paykit payment has waited in \
                         manual_review for two business days without a seller resolution"
                    );
                    alerts += 1;
                }
            }
            if entered_at > abandon_cutoff {
                continue;
            }
            let resolution_id = Uuid::new_v4();
            let request_hash = blake3::hash(b"seller_unresponsive:abandoned")
                .to_hex()
                .to_string();
            let input = ResolutionInput {
                outcome: "abandoned",
                basis: "seller_unresponsive",
                resolved_by: None,
                reason: Some("The seller did not respond within seven days."),
                refund_reference: None,
                resolution_id,
                request_hash: &request_hash,
                event_actor: SYSTEM_ACTOR,
            };
            match Box::pin(apply_manual_review_resolution(state, order_id, &input, now)).await {
                Ok(_) => {
                    abandoned += 1;
                    tracing::info!(
                        order_id = %order_id,
                        "seven days without a seller response; recorded seller_unresponsive abandoned"
                    );
                }
                Err(ResolutionFailure::AlreadyResolved)
                | Err(ResolutionFailure::NotInManualReview) => {
                    // The seller resolved it between the scan and the CAS:
                    // first committer won, the reaper changes nothing.
                }
                Err(failure) => {
                    tracing::error!(
                        order_id = %order_id,
                        failure = ?std::mem::discriminant(&failure),
                        "inactivity abandonment failed for one order; continuing the batch"
                    );
                }
            }
        }
        if fetched < REVIEW_SWEEP_BATCH_SIZE {
            break;
        }
    }
    Ok((alerts, abandoned))
}
