//! Return commands (`return.request`, `return.approve`, `return.cancel`,
//! `return.receive`)
//! and the return resolution (`refund.record_external`), ported from the
//! TypeScript prototype engine. `return.request` follows the listing's return
//! policy frozen on the order ([`crate::return_policy`]).
//!
//! `refund.record_external` records independently supplied seller evidence
//! of a refund executed outside this service (an external transaction id).
//! A USDT refund's transaction is read on Arbitrum when an RPC is configured
//! ([`crate::refund_chain`]): what the buyer received is stored with it.
//! The service never claims to spend, custody, escrow, release, or refund
//! funds (ADR-0019 §7); it records the evidence and advances the order to
//! `refunded_external`.

use chrono::{DateTime, Utc};
use marketplace_domain::commands::{
    OrderActionPayload, RecordExternalRefundPayload, RequestReturnPayload,
};
use marketplace_domain::state_machines::{can_transition, order_machine, return_machine};
use marketplace_domain::{Command, ErrorCode};
use serde_json::json;
use sqlx::{Postgres, Transaction};

use crate::clock::format_timestamp;
use crate::handlers::{fetch_order_for_update, finish_order_action, guard_order_action};
use crate::model::OrderRow;
use crate::queries::ORDER_COLUMNS;
use crate::refund_chain::{RefundChain, RefundChainOutcome};
use crate::refund_destination::{
    self, is_transaction_hash, is_usdt_order, RefundTerms, RefundUnit,
};
use crate::result::{CommandFailure, HandlerResult};
use crate::return_policy::{self, ReturnPolicy, ReturnRefusal};

pub const REASON_REFUND_DESTINATION_REQUIRED: &str = "refund_destination_required";
pub const REASON_INVALID_REFUND_REFERENCE: &str = "invalid_refund_reference";
pub const REASON_RETURN_NOT_CANCELLABLE: &str = "return_not_cancellable";
pub const REASON_REFUND_TRANSACTION_NOT_FOUND: &str = "refund_transaction_not_found";
pub const REASON_REFUND_TRANSACTION_REVERTED: &str = "refund_transaction_reverted";
pub const REASON_REFUND_TRANSACTION_WRONG_RECIPIENT: &str = "refund_transaction_wrong_recipient";
pub const REASON_REFUND_TRANSACTION_ALREADY_RECORDED: &str = "refund_transaction_already_recorded";
pub const REASON_REFUND_UNIT_MISMATCH: &str = "refund_unit_mismatch";
pub const REASON_REFUND_UNIT_REQUIRED: &str = "refund_unit_required";
pub const REASON_RETURNS_NOT_ACCEPTED: &str = "returns_not_accepted";
pub const REASON_RETURN_WINDOW_CLOSED: &str = "return_window_closed";

/// When the order reached the buyer: the pickup handover's server instant,
/// or the shipment's `delivered_at`. `None` when neither is recorded.
async fn delivered_at(
    tx: &mut Transaction<'_, Postgres>,
    order: &OrderRow,
) -> Result<Option<DateTime<Utc>>, sqlx::Error> {
    if order.fulfillment == "pickup" {
        return sqlx::query_scalar("SELECT confirmed_at FROM pickup_handovers WHERE order_id = $1")
            .bind(order.id)
            .fetch_optional(&mut **tx)
            .await;
    }
    Ok(order
        .shipment
        .as_ref()
        .and_then(|shipment| shipment["delivered_at"].as_str())
        .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
        .map(|instant| instant.with_timezone(&Utc)))
}

pub async fn request(
    tx: &mut Transaction<'_, Postgres>,
    actor: &str,
    command: &Command,
    payload: &RequestReturnPayload,
    now: DateTime<Utc>,
) -> Result<HandlerResult, sqlx::Error> {
    let Some(order) = fetch_order_for_update(tx, payload.order_id).await? else {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::NotFound,
            ErrorCode::NotFound,
            "The order was not found.",
        )));
    };
    if let Some(failure) = guard_order_action(actor, command, &order) {
        return Ok(Err(failure));
    }
    if order.buyer_pubky != actor {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::Unauthorized,
            ErrorCode::Unauthorized,
            "Only the buyer may request a return.",
        )));
    }
    if order.fulfillment == "digital" {
        return Ok(Err(CommandFailure::refused_with_reason(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            "Digital purchases cannot be returned.",
            "returns_unavailable_for_digital",
        )));
    }
    if !matches!(order.state.as_str(), "delivered" | "completed")
        || payload.requested_amount_minor > order.total_minor
    {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            "The order is not eligible for this return amount.",
        )));
    }
    // The listing's return policy, frozen on the order at its payment start:
    // a final-sale order takes no return, and none after the return window.
    let policy = order
        .return_policy
        .as_ref()
        .and_then(ReturnPolicy::from_json);
    let delivered_at = delivered_at(tx, &order).await?;
    match return_policy::check_request(policy, delivered_at, now) {
        Ok(()) => {}
        Err(ReturnRefusal::FinalSale) => {
            return Ok(Err(CommandFailure::refused_with_reason(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "This item was sold as final sale: the seller doesn't accept returns.",
                REASON_RETURNS_NOT_ACCEPTED,
            )));
        }
        Err(ReturnRefusal::WindowClosed) => {
            return Ok(Err(CommandFailure::refused_with_reason(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "The return window for this order has closed.",
                REASON_RETURN_WINDOW_CLOSED,
            )));
        }
    }
    debug_assert!(can_transition(
        &order_machine(),
        &order.state,
        "return_requested"
    ));

    let return_request = json!({
        "state": "requested",
        "reason": payload.reason,
        "requested_amount_minor": payload.requested_amount_minor,
        // Where `return.cancel` sends the order back to.
        "requested_from": order.state,
        "requested_at": format_timestamp(now),
        "updated_at": format_timestamp(now),
    });
    let updated: OrderRow = sqlx::query_as(&format!(
        "UPDATE orders SET revision = revision + 1, state = 'return_requested', \
         return_request = $3, updated_at = $4 WHERE id = $1 AND revision = $2 \
         RETURNING {ORDER_COLUMNS}"
    ))
    .bind(order.id)
    .bind(order.revision)
    .bind(&return_request)
    .bind(now)
    .fetch_one(&mut **tx)
    .await?;

    let recipient = updated.seller_pubky.clone();
    finish_order_action(
        tx,
        actor,
        command,
        &updated,
        "return.requested",
        ("return_updated", &recipient),
        now,
    )
    .await
}

pub async fn approve(
    tx: &mut Transaction<'_, Postgres>,
    actor: &str,
    command: &Command,
    payload: &OrderActionPayload,
    now: DateTime<Utc>,
) -> Result<HandlerResult, sqlx::Error> {
    advance_return(
        tx,
        actor,
        command,
        payload,
        None,
        ReturnStep {
            from_order_state: "return_requested",
            to_order_state: "return_approved",
            to_return_state: "approved",
            invalid_message: "No return is pending approval.",
            event_kind: "return.approved",
            annotation: None,
        },
        now,
    )
    .await
}

/// Whether the order reached `completed` before its return was requested.
async fn completed_before(
    tx: &mut Transaction<'_, Postgres>,
    order: &OrderRow,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM events WHERE aggregate_id = $1 \
         AND kind IN ('order.completed', 'review.created'))",
    )
    .bind(marketplace_domain::ids::order_aggregate_id(order.id))
    .fetch_one(&mut **tx)
    .await
}

/// `return.cancel`: the buyer withdraws a return the seller has not acted on
/// yet. The order goes back to the state the request came from (`delivered`
/// or `completed`; for a request made before that was recorded, `completed`
/// when the order had completed, else `delivered`)
/// and the return is cleared, so the buyer may request one again while the
/// policy allows. The seller is notified.
pub async fn cancel(
    tx: &mut Transaction<'_, Postgres>,
    actor: &str,
    command: &Command,
    payload: &OrderActionPayload,
    now: DateTime<Utc>,
) -> Result<HandlerResult, sqlx::Error> {
    let Some(order) = fetch_order_for_update(tx, payload.order_id).await? else {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::NotFound,
            ErrorCode::NotFound,
            "The order was not found.",
        )));
    };
    if let Some(failure) = guard_order_action(actor, command, &order) {
        return Ok(Err(failure));
    }
    if order.buyer_pubky != actor {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::Unauthorized,
            ErrorCode::Unauthorized,
            "Only the buyer may cancel this return.",
        )));
    }
    let Some(return_request) = order
        .return_request
        .as_ref()
        .filter(|_| order.state == "return_requested")
    else {
        return Ok(Err(CommandFailure::refused_with_reason(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            "The seller has already acted on this return.",
            REASON_RETURN_NOT_CANCELLABLE,
        )));
    };
    let back_to = match return_request["requested_from"].as_str() {
        Some("completed") => "completed",
        Some(_) => "delivered",
        // A request made before `requested_from` was recorded: the order had
        // completed if the sweep (`order.completed`) or a review
        // (`review.created`) completed it, so it goes back there instead of
        // being completed, and notified, a second time.
        None if completed_before(tx, &order).await? => "completed",
        None => "delivered",
    };
    debug_assert!(can_transition(&order_machine(), &order.state, back_to));

    let updated: OrderRow = sqlx::query_as(&format!(
        "UPDATE orders SET revision = revision + 1, state = $3, return_request = NULL, \
         updated_at = $4 WHERE id = $1 AND revision = $2 RETURNING {ORDER_COLUMNS}"
    ))
    .bind(order.id)
    .bind(order.revision)
    .bind(back_to)
    .bind(now)
    .fetch_one(&mut **tx)
    .await?;

    let recipient = updated.seller_pubky.clone();
    finish_order_action(
        tx,
        actor,
        command,
        &updated,
        "return.cancelled",
        ("return_updated", &recipient),
        now,
    )
    .await
}

/// `return.receive`: the seller has the goods back, which completes the return.
/// The attestor annotates the order's `order_ref` with `returned` (the refund,
/// when the seller records one, annotates it with `refunded`).
pub async fn receive(
    tx: &mut Transaction<'_, Postgres>,
    actor: &str,
    command: &Command,
    payload: &OrderActionPayload,
    attestor: Option<&crate::attestor::Attestor>,
    now: DateTime<Utc>,
) -> Result<HandlerResult, sqlx::Error> {
    advance_return(
        tx,
        actor,
        command,
        payload,
        attestor,
        ReturnStep {
            from_order_state: "return_approved",
            to_order_state: "return_received",
            to_return_state: "received",
            invalid_message: "The return is not approved.",
            event_kind: "return.received",
            annotation: Some("returned"),
        },
        now,
    )
    .await
}

struct ReturnStep {
    from_order_state: &'static str,
    to_order_state: &'static str,
    to_return_state: &'static str,
    invalid_message: &'static str,
    event_kind: &'static str,
    /// The attestor outcome the step records against the order's `order_ref`.
    annotation: Option<&'static str>,
}

/// Seller-driven return progression shared by approve and receive: the order
/// state and the return sub-state advance together under the canonical
/// order and return machines, and the buyer is notified.
async fn advance_return(
    tx: &mut Transaction<'_, Postgres>,
    actor: &str,
    command: &Command,
    payload: &OrderActionPayload,
    attestor: Option<&crate::attestor::Attestor>,
    step: ReturnStep,
    now: DateTime<Utc>,
) -> Result<HandlerResult, sqlx::Error> {
    let Some(order) = fetch_order_for_update(tx, payload.order_id).await? else {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::NotFound,
            ErrorCode::NotFound,
            "The order was not found.",
        )));
    };
    if let Some(failure) = guard_order_action(actor, command, &order) {
        return Ok(Err(failure));
    }
    if order.seller_pubky != actor {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::Unauthorized,
            ErrorCode::Unauthorized,
            if step.to_return_state == "approved" {
                "Only the seller may approve this return."
            } else {
                "Only the seller may receive this return."
            },
        )));
    }
    let Some(mut return_request) = order
        .return_request
        .clone()
        .filter(|_| order.state == step.from_order_state)
    else {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            step.invalid_message,
        )));
    };
    debug_assert!(can_transition(
        &order_machine(),
        &order.state,
        step.to_order_state
    ));
    debug_assert!(can_transition(
        &return_machine(),
        return_request["state"]
            .as_str()
            .expect("return has a state"),
        step.to_return_state
    ));

    return_request["state"] = json!(step.to_return_state);
    return_request["updated_at"] = json!(format_timestamp(now));
    let updated: OrderRow = sqlx::query_as(&format!(
        "UPDATE orders SET revision = revision + 1, state = $3, return_request = $4, \
         updated_at = $5 WHERE id = $1 AND revision = $2 RETURNING {ORDER_COLUMNS}"
    ))
    .bind(order.id)
    .bind(order.revision)
    .bind(step.to_order_state)
    .bind(&return_request)
    .bind(now)
    .fetch_one(&mut **tx)
    .await?;

    if let (Some(outcome), Some(attestor)) = (step.annotation, attestor) {
        crate::handlers::attestation::insert_annotation(
            tx, attestor, updated.id, outcome, None, now,
        )
        .await?;
    }

    let recipient = updated.buyer_pubky.clone();
    finish_order_action(
        tx,
        actor,
        command,
        &updated,
        step.event_kind,
        ("return_updated", &recipient),
        now,
    )
    .await
}

/// Refuses a refund amount whose unit is not the one the order records its
/// refunds in. A client that names no unit predates sats refunds: it enters
/// the order total's units, which are not sats on a fiat-priced order paid
/// on the Bitcoin rail, so that amount is refused rather than misread.
fn unit_refusal(
    order: &OrderRow,
    terms: &RefundTerms,
    named: Option<&str>,
) -> Option<CommandFailure> {
    match named.map(RefundUnit::parse) {
        Some(Some(unit)) if unit == terms.unit => None,
        Some(_) => Some(CommandFailure::refused_with_reason(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            "The refund amount is in another unit than this order's refunds; reload the order.",
            REASON_REFUND_UNIT_MISMATCH,
        )),
        None if terms.unit == RefundUnit::Sat
            && !refund_destination::priced_in_sats(&order.currency, order.exponent) =>
        {
            Some(CommandFailure::refused_with_reason(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "This order's refund is recorded in sats; reload the order.",
                REASON_REFUND_UNIT_REQUIRED,
            ))
        }
        None => None,
    }
}

/// Result of pre-transaction Arbitrum refund verification for a USDT order,
/// paired with the buyer refund address checked so the transaction can verify
/// the address did not change before committing without running RPC inside `tx`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefundChainPrefetch {
    pub destination_address: String,
    pub outcome: RefundChainOutcome,
}

/// Runs `RefundChain::check` BEFORE `record_external_refund` opens its
/// Postgres transaction so a slow Arbitrum RPC never holds a database
/// connection or advisory lock. Only dials RPC when the pre-check finds a
/// refundable USDT order owned by `actor` with a valid transaction hash and a
/// confirmed refund destination.
pub async fn prefetch_refund_chain_check(
    pool: &sqlx::PgPool,
    actor: &str,
    command: &Command,
    payload: &RecordExternalRefundPayload,
    refund_chain: &dyn RefundChain,
) -> Result<Option<RefundChainPrefetch>, sqlx::Error> {
    if !is_transaction_hash(&payload.transaction_id) {
        return Ok(None);
    }
    let order: Option<OrderRow> =
        sqlx::query_as(&format!("SELECT {ORDER_COLUMNS} FROM orders WHERE id = $1"))
            .bind(payload.order_id)
            .fetch_optional(pool)
            .await?;
    let Some(order) = order else {
        return Ok(None);
    };
    if guard_order_action(actor, command, &order).is_some()
        || order.seller_pubky != actor
        || !is_usdt_order(&order)
    {
        return Ok(None);
    }
    let refundable_state = matches!(order.state.as_str(), "return_received" | "cancelled")
        || (order.fulfillment == "digital"
            && matches!(order.state.as_str(), "delivered" | "completed"));
    let terms = refund_destination::refund_terms(&order);
    if !refundable_state
        || unit_refusal(&order, &terms, payload.amount_unit.as_deref()).is_some()
        || payload.amount_minor > terms.cap_minor
    {
        return Ok(None);
    }
    let destination: Option<String> =
        sqlx::query_scalar("SELECT address FROM order_refund_destinations WHERE order_id = $1")
            .bind(order.id)
            .fetch_optional(pool)
            .await?;
    let Some(destination_address) = destination else {
        return Ok(None);
    };
    let recorded_on_other_order: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM orders WHERE id <> $1 \
         AND external_refund IS NOT NULL AND external_refund ? 'transaction_id' \
         AND lower(external_refund->>'transaction_id') = lower($2))",
    )
    .bind(order.id)
    .bind(&payload.transaction_id)
    .fetch_one(pool)
    .await?;
    if recorded_on_other_order {
        return Ok(None);
    }
    let recorded_on_attempt_resolution: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM paykit_attempt_resolutions \
         WHERE refund_tx_hash IS NOT NULL \
           AND lower(refund_tx_hash) = lower($1))",
    )
    .bind(&payload.transaction_id)
    .fetch_one(pool)
    .await?;
    if recorded_on_attempt_resolution {
        return Ok(None);
    }
    // No Postgres transaction or connection is held across this RPC call.
    let outcome = refund_chain
        .check(&payload.transaction_id, &destination_address)
        .await;
    Ok(Some(RefundChainPrefetch {
        destination_address,
        outcome,
    }))
}

#[allow(clippy::too_many_arguments)]
pub async fn record_external_refund(
    tx: &mut Transaction<'_, Postgres>,
    actor: &str,
    command: &Command,
    payload: &RecordExternalRefundPayload,
    attestor: Option<&crate::attestor::Attestor>,
    refund_chain_configured: bool,
    prefetched_chain: Option<&RefundChainPrefetch>,
    now: DateTime<Utc>,
) -> Result<HandlerResult, sqlx::Error> {
    let Some(order) = fetch_order_for_update(tx, payload.order_id).await? else {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::NotFound,
            ErrorCode::NotFound,
            "The order was not found.",
        )));
    };
    if let Some(failure) = guard_order_action(actor, command, &order) {
        return Ok(Err(failure));
    }
    if order.seller_pubky != actor {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::Unauthorized,
            ErrorCode::Unauthorized,
            "Only the seller may record a refund.",
        )));
    }
    // An `external_refund` recorded from PayPal refund notifications is a
    // running partial sum: the seller may close the order with a record
    // that covers at least what PayPal already returned. Any other existing
    // record refuses a second one.
    let recorded_minor = match order.external_refund.as_ref() {
        None => Some(0),
        Some(existing) => {
            let gateway: Option<(String,)> = sqlx::query_as(
                "SELECT refund_txn_id FROM order_gateway_refunds \
                 WHERE order_id = $1 AND refund_txn_id = $2",
            )
            .bind(order.id)
            .bind(existing["transaction_id"].as_str().unwrap_or_default())
            .fetch_optional(&mut **tx)
            .await?;
            gateway.and(existing["amount_minor"].as_i64())
        }
    };
    // A digital order never enters the return states: the seller's refund
    // after delivery is recorded straight from `delivered` or `completed`
    // (digital delivery design §3.6, §6 E9).
    let refundable_state = matches!(order.state.as_str(), "return_received" | "cancelled")
        || (order.fulfillment == "digital"
            && matches!(order.state.as_str(), "delivered" | "completed"));
    let terms = refund_destination::refund_terms(&order);
    if refundable_state {
        if let Some(refusal) = unit_refusal(&order, &terms, payload.amount_unit.as_deref()) {
            return Ok(Err(refusal));
        }
    }
    if !refundable_state
        || payload.amount_minor > terms.cap_minor
        || recorded_minor.is_none_or(|recorded| payload.amount_minor < recorded)
    {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            "The external refund cannot be recorded.",
        )));
    }
    // A USDT refund goes to the address the buyer confirmed and is evidenced
    // by its Arbitrum transaction hash. The address is copied into the
    // record, so a later change cannot rewrite what was recorded.
    let usdt_destination = if is_usdt_order(&order) {
        let Some(destination) = refund_destination::fetch(tx, order.id).await? else {
            return Ok(Err(CommandFailure::refused_with_reason(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "The buyer has not confirmed a refund address.",
                REASON_REFUND_DESTINATION_REQUIRED,
            )));
        };
        if !is_transaction_hash(&payload.transaction_id) {
            return Ok(Err(CommandFailure::refused_with_reason(
                crate::refusal_audit::RefusalKind::InvalidCommand,
                ErrorCode::InvalidCommand,
                "A USDT refund needs the Arbitrum transaction hash.",
                REASON_INVALID_REFUND_REFERENCE,
            )));
        }
        Some(destination)
    } else {
        let trimmed = payload.transaction_id.trim();
        if trimmed == refund_destination::ZERO_BARE_TRANSACTION_HASH
            || trimmed.eq_ignore_ascii_case(refund_destination::ZERO_TRANSACTION_HASH)
        {
            return Ok(Err(CommandFailure::refused_with_reason(
                crate::refusal_audit::RefusalKind::InvalidCommand,
                ErrorCode::InvalidCommand,
                "A refund transaction reference cannot be an all-zero hash.",
                REASON_INVALID_REFUND_REFERENCE,
            )));
        }
        None
    };
    // One Arbitrum transaction is evidence for one order's refund: a hash
    // already recorded on another order would read as checked there too.
    if usdt_destination.is_some()
        && !refund_destination::claim_unique_usdt_refund_tx(tx, order.id, &payload.transaction_id)
            .await?
    {
        return Ok(Err(CommandFailure::refused_with_reason(
            crate::refusal_audit::RefusalKind::InvalidCommand,
            ErrorCode::InvalidCommand,
            "This transaction is already recorded as the refund of another order.",
            REASON_REFUND_TRANSACTION_ALREADY_RECORDED,
        )));
    }
    // With an Arbitrum RPC configured, the transaction must have sent USDT to
    // that address; the record keeps what the buyer actually received. The
    // check itself runs outside this transaction via `prefetch_refund_chain_check`.
    let received_units = match (refund_chain_configured, &usdt_destination) {
        (true, Some(destination)) => {
            let refusal = |message: &'static str, reason: &'static str| {
                Ok(Err(CommandFailure::refused_with_reason(
                    crate::refusal_audit::RefusalKind::InvalidCommand,
                    ErrorCode::InvalidCommand,
                    message,
                    reason,
                )))
            };
            let Some(prefetched) =
                prefetched_chain.filter(|p| p.destination_address == destination.address)
            else {
                return Ok(Err(CommandFailure::refused(
                    crate::refusal_audit::RefusalKind::InvalidState,
                    ErrorCode::InvalidState,
                    "The refund verification state changed before commit; retry recording the refund.",
                )));
            };
            match prefetched.outcome {
                RefundChainOutcome::Transferred { units } if units > 0 => Some(units),
                RefundChainOutcome::Transferred { .. } => {
                    return refusal(
                        "This transaction sent no USDT to the buyer's refund address.",
                        REASON_REFUND_TRANSACTION_WRONG_RECIPIENT,
                    );
                }
                RefundChainOutcome::NotFound => {
                    return refusal(
                        "Arbitrum doesn't show this transaction yet.",
                        REASON_REFUND_TRANSACTION_NOT_FOUND,
                    );
                }
                RefundChainOutcome::Reverted => {
                    return refusal(
                        "This transaction failed on Arbitrum.",
                        REASON_REFUND_TRANSACTION_REVERTED,
                    );
                }
                RefundChainOutcome::Unavailable => None,
            }
        }
        _ => None,
    };
    debug_assert!(can_transition(
        &order_machine(),
        &order.state,
        "refunded_external"
    ));

    let mut external_refund = json!({
        "amount_minor": payload.amount_minor,
        "amount_unit": terms.unit.as_str(),
        "transaction_id": payload.transaction_id,
        "recorded_at": format_timestamp(now),
    });
    if let Some(destination) = &usdt_destination {
        external_refund["destination_address"] = json!(destination.address);
    }
    if let Some(units) = received_units {
        external_refund["received_units"] = json!(units);
        external_refund["checked_at"] = json!(format_timestamp(now));
    }
    let return_request = order.return_request.clone().map(|mut request| {
        request["state"] = json!("refunded");
        request["updated_at"] = json!(format_timestamp(now));
        request
    });
    let updated: OrderRow = sqlx::query_as(&format!(
        "UPDATE orders SET revision = revision + 1, state = 'refunded_external', \
         external_refund = $3, return_request = $4, updated_at = $5 \
         WHERE id = $1 AND revision = $2 RETURNING {ORDER_COLUMNS}"
    ))
    .bind(order.id)
    .bind(order.revision)
    .bind(&external_refund)
    .bind(&return_request)
    .bind(now)
    .fetch_one(&mut **tx)
    .await?;

    // Attestor annotation (ADR 0024 §5): the refund annotates the
    // order_ref; the attestation itself is never revoked.
    if let Some(attestor) = attestor {
        crate::handlers::attestation::insert_annotation(
            tx, attestor, updated.id, "refunded", None, now,
        )
        .await?;
    }

    let recipient = updated.buyer_pubky.clone();
    finish_order_action(
        tx,
        actor,
        command,
        &updated,
        "refund.recorded_external",
        ("refund_recorded", &recipient),
        now,
    )
    .await
}
