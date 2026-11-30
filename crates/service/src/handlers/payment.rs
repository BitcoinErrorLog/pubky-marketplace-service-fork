//! `payment.sandbox_advance`, ported from the TypeScript prototype engine.
//!
//! The sandbox payment adapter records state transitions the buyer drives
//! explicitly; the service never observes, holds, or moves funds (ADR-0019
//! §7). Confirmation is the transition that issues the durable receipt,
//! moves the order to `paid`, converts the held inventory from reserved to
//! sold, and marks the winning auction reservation converted — the
//! `payment_confirmation` triggers declared in the state machine contract.

use chrono::{DateTime, Utc};
use marketplace_domain::commands::{AdvanceSandboxPaymentPayload, SandboxPaymentTarget};
use marketplace_domain::state_machines::{
    can_transition, listing_machine, order_machine, payment_machine,
};
use marketplace_domain::{ids, Command, ErrorCode};
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::clock::format_timestamp;
use crate::executor::insert_event;
use crate::handlers::{
    fetch_listing_for_update, fetch_order_for_update, fetch_order_reviews,
    insert_notification_intent, order_json_with_reviews,
};
use crate::homeserver::HomeserverListingClient;
use crate::model::{money_json, OrderRow, PaymentRow, ReceiptRow};
use crate::queries::{ORDER_COLUMNS, PAYMENT_COLUMNS};
use crate::result::{CommandFailure, HandlerResult, HandlerSuccess};
use crate::seller_terms::{TermsNotRead, TermsRead};

/// The checks [`advance`] makes on the payment row before it touches the
/// order.
fn advance_refusal(
    actor: &str,
    command: &Command,
    payload: &AdvanceSandboxPaymentPayload,
    payment: &PaymentRow,
) -> Option<CommandFailure> {
    if payment.buyer_pubky != actor {
        return Some(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::Unauthorized,
            ErrorCode::Unauthorized,
            "Only the buyer may advance a sandbox payment.",
        ));
    }
    // A payment correlated to a Locks lifecycle is advanced exclusively by
    // server-side verification (ADR-0019 §7): no client claim — including
    // this explicitly sandbox-only command — may advance it.
    if payment.adapter != "sandbox" {
        return Some(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            "A Locks-correlated payment advances only by server-side verification.",
        ));
    }
    if command.aggregate_id != ids::payment_aggregate_id(payment.id) {
        return Some(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidCommand,
            ErrorCode::InvalidCommand,
            "The payment aggregate id is invalid.",
        ));
    }
    if command.expected_revision != payment.revision {
        return Some(CommandFailure::refused_with_revision(
            crate::refusal_audit::RefusalKind::RevisionConflict,
            ErrorCode::RevisionConflict,
            "The payment revision is stale.",
            payment.revision,
        ));
    }
    // The prototype's transition table is a strict subset of the payment
    // machine (the machine also carries the server-driven payment window).
    let allowed = match payment.state.as_str() {
        "awaiting_entitlement" => ["detected", "confirmed", "expired", "manual_review"].as_slice(),
        "detected" => ["confirmed", "manual_review"].as_slice(),
        _ => [].as_slice(),
    };
    if !allowed.contains(&payload.target.as_str()) {
        return Some(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            "The sandbox payment transition is invalid.",
        ));
    }
    if payload.target == SandboxPaymentTarget::Confirmed && payload.confirmations < 1 {
        return Some(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidCommand,
            ErrorCode::InvalidCommand,
            "Confirmed payment requires at least one confirmation.",
        ));
    }
    None
}

/// The seller's terms a `payment.sandbox_advance` that starts its payment
/// freezes, read before its transaction; [`TermsRead::NotRead`] for an
/// advance that does not start one or that [`advance`] refuses first, so
/// only the payment's buyer makes the service read the seller's records.
pub async fn terms_read(
    pool: &PgPool,
    homeserver: Option<&dyn HomeserverListingClient>,
    actor: &str,
    command: &Command,
    payload: &AdvanceSandboxPaymentPayload,
) -> Result<TermsRead, sqlx::Error> {
    let payment: Option<PaymentRow> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE id = $1"
    ))
    .bind(payload.payment_id)
    .fetch_optional(pool)
    .await?;
    match payment {
        Some(payment)
            if payment.state == "awaiting_entitlement"
                && advance_refusal(actor, command, payload, &payment).is_none() =>
        {
            crate::seller_terms::read_for_order(pool, homeserver, payment.order_id, actor).await
        }
        _ => Ok(TermsRead::not_read(homeserver.is_some())),
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn advance(
    tx: &mut Transaction<'_, Postgres>,
    actor: &str,
    command: &Command,
    payload: &AdvanceSandboxPaymentPayload,
    sandbox_payment_window_seconds: i64,
    terms: &TermsRead,
    keys: crate::ConfirmKeys<'_>,
    now: DateTime<Utc>,
) -> Result<HandlerResult, sqlx::Error> {
    let payment: Option<PaymentRow> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE id = $1 FOR UPDATE"
    ))
    .bind(payload.payment_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(payment) = payment else {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::NotFound,
            ErrorCode::NotFound,
            "The sandbox payment was not found.",
        )));
    };
    if let Some(failure) = advance_refusal(actor, command, payload, &payment) {
        return Ok(Err(failure));
    }
    let target = payload.target.as_str();
    debug_assert!(can_transition(&payment_machine(), &payment.state, target));
    let Some(order) = fetch_order_for_update(tx, payment.order_id).await? else {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvariantViolation,
            ErrorCode::InvariantViolation,
            "Payment order is missing.",
        )));
    };
    // The sandbox lock point: the first transition out of
    // awaiting_entitlement is the payment start, so it acquires the order's
    // inventory hold (or re-arms a drop claim's window) before anything
    // else moves.
    let mut now = keys.clock.map_or(now, |clock| now.max(clock.now()));
    let order = if payment.state == "awaiting_entitlement" {
        if let Err(TermsNotRead) =
            crate::seller_terms::capture_for_order(tx, terms, order.id, &order.seller_pubky, now)
                .await?
        {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::UpstreamUnavailable,
                ErrorCode::UpstreamUnavailable,
                crate::seller_terms::TERMS_NOT_READ,
            )));
        }
        // The annual limit at payment start, before any listing lock so the
        // per-seller counter lock stays first (`docs/lock-order.md`).
        if let (Some(modes), SandboxPaymentTarget::Confirmed) = (keys.fence, payload.target) {
            match crate::region_fence::recheck_at_payment(tx, modes, order.id, || {
                keys.clock.map_or(now, crate::clock::Clock::now)
            })
            .await
            {
                Ok(fence_now) => now = fence_now,
                Err(failure) => return Ok(Err(failure)),
            }
        }
        match Box::pin(crate::handlers::holds::acquire_payment_hold(
            tx,
            order,
            sandbox_payment_window_seconds,
            crate::handlers::holds::HOLD_SOURCE_SANDBOX,
            || keys.clock.map_or(now, crate::clock::Clock::now),
        ))
        .await?
        {
            Ok(order) => order,
            Err(failure) => return Ok(Err(failure)),
        }
    } else {
        order
    };

    // A digital order whose deliverable is gone takes the refund-required
    // shape on the sandbox exactly as on the money rails (§6 D3): no
    // receipt, the hold released, the payment in review.
    if payload.target == SandboxPaymentTarget::Confirmed
        && crate::handlers::digital_orders::unpinnable(tx, &order).await?
    {
        let (event_id, _) = Box::pin(crate::bitcoin_review::refund_required(
            tx,
            &payment,
            &order,
            "digital delivery unavailable at payment",
            command.command_id,
            actor,
            || keys.clock.map_or(now, |clock| now.max(clock.now())),
        ))
        .await
        .map_err(|failure| {
            sqlx::Error::Protocol(format!(
                "sandbox refund route failed: {:?}",
                std::mem::discriminant(&failure)
            ))
        })?;
        let payment: PaymentRow = sqlx::query_as(&format!(
            "SELECT {PAYMENT_COLUMNS} FROM payments WHERE id = $1"
        ))
        .bind(payment.id)
        .fetch_one(&mut **tx)
        .await?;
        let order = fetch_order_for_update(tx, payment.order_id)
            .await?
            .expect("order locked above");
        let reviews = fetch_order_reviews(tx, order.id).await?;
        return Ok(Ok(HandlerSuccess {
            revision: payment.revision,
            event_ids: vec![event_id],
            result: json!({
                "kind": "payment",
                "payment": payment.projection(),
                "order": order_json_with_reviews(&order, &reviews, actor),
                "receipt": Value::Null,
            }),
        }));
    }

    let (updated_payment, updated_order, receipt, event_ids) =
        if payload.target == SandboxPaymentTarget::Confirmed {
            let (confirmed_order, receipt, receipt_event_id, confirm_now) = match Box::pin(
                confirm_order(tx, actor, command.command_id, &payment, order, keys, now),
            )
            .await?
            {
                Ok(confirmed) => confirmed,
                Err(failure) => return Ok(Err(failure)),
            };
            let updated_payment: PaymentRow = sqlx::query_as(&format!(
                "UPDATE payments SET revision = revision + 1, state = $2, confirmations = $3, \
                 manual_review_entered_at = NULL, updated_at = $4 WHERE id = $1 \
                 RETURNING {PAYMENT_COLUMNS}"
            ))
            .bind(payment.id)
            .bind(target)
            .bind(i32::try_from(payload.confirmations).expect("confirmations validated to 0..=6"))
            .bind(confirm_now)
            .fetch_one(&mut **tx)
            .await?;
            let payment_event_id = insert_event(
                tx,
                command.command_id,
                &command.aggregate_id,
                updated_payment.revision,
                actor,
                "payment.confirmed",
                confirm_now,
            )
            .await?;
            insert_notification_intent(
                tx,
                payment_event_id,
                "payment_confirmed",
                &confirmed_order.seller_pubky,
                actor,
                &ids::order_aggregate_id(confirmed_order.id),
                None,
                confirm_now,
            )
            .await?;
            (
                updated_payment,
                confirmed_order,
                Some(receipt),
                vec![payment_event_id, receipt_event_id],
            )
        } else {
            let event_now = keys.clock.map_or(now, crate::clock::Clock::now);
            let updated_payment: PaymentRow = sqlx::query_as(&format!(
                "UPDATE payments SET revision = revision + 1, state = $2, confirmations = $3, \
                 manual_review_entered_at = CASE WHEN $2 = 'manual_review' THEN $4 ELSE NULL END, \
                 updated_at = $4 WHERE id = $1 RETURNING {PAYMENT_COLUMNS}"
            ))
            .bind(payment.id)
            .bind(target)
            .bind(i32::try_from(payload.confirmations).expect("confirmations validated to 0..=6"))
            .bind(event_now)
            .fetch_one(&mut **tx)
            .await?;
            let payment_event_id = insert_event(
                tx,
                command.command_id,
                &command.aggregate_id,
                updated_payment.revision,
                actor,
                &format!("payment.{target}"),
                event_now,
            )
            .await?;
            (updated_payment, order, None, vec![payment_event_id])
        };

    let reviews = fetch_order_reviews(tx, updated_order.id).await?;
    Ok(Ok(HandlerSuccess {
        revision: updated_payment.revision,
        event_ids,
        result: json!({
            "kind": "payment",
            "payment": updated_payment.projection(),
            "order": order_json_with_reviews(&updated_order, &reviews, actor),
            "receipt": receipt.as_ref().map(ReceiptRow::view).unwrap_or(Value::Null),
        }),
    }))
}

/// Typed refusal reason emitted when an auction order's winning reservation
/// has reached or passed `expires_at` on post-lock server time.
pub const REASON_AUCTION_WINDOW_ENDED: &str = "auction_window_ended";

/// Applies the confirmation effects: the order moves to `paid` with its
/// receipt issued exactly once, the held inventory converts from reserved
/// to sold, the winning auction reservation (when one exists) is marked
/// converted, and a drop-stamped order receives its edition under the drop
/// row lock (ADR-0026 layer 2). Shared by the sandbox command and the
/// worker's Locks/paykit verification (`command_id` is the sandbox command
/// id or the correlation id, for event traceability).
///
/// Pickup orders additionally pin their terms IN THIS RECEIPT TRANSACTION
/// (§A3): per pickup line, the details version shown at payment and a
/// sealed snapshot of it (AAD = order id ‖ line index ‖ version), plus the
/// adapter confirming the payment (`payment.adapter` — `"sandbox"` for
/// `payment.sandbox_advance`, the worker's rail otherwise). Because every
/// confirmation path calls this one function, sandbox confirmations pin
/// exactly like worker-confirmed payments.
pub(crate) async fn confirm_order(
    tx: &mut Transaction<'_, Postgres>,
    actor: &str,
    command_id: Uuid,
    payment: &PaymentRow,
    order: OrderRow,
    keys: crate::ConfirmKeys<'_>,
    now: DateTime<Utc>,
) -> Result<Result<(OrderRow, ReceiptRow, Uuid, DateTime<Utc>), CommandFailure>, sqlx::Error> {
    if !can_transition(&order_machine(), &order.state, "paid") {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            "The order can no longer be paid.",
        )));
    }
    // The EU seller's annual limit (legal launch plan C4): a payment that
    // would cross 29 sales or EUR 2,000 is not marked paid. The per-seller
    // counter lock comes first (`docs/lock-order.md`: payments, orders,
    // seller advisory lock 6381, reservations, drops, listings, variants),
    // preventing AB/BA deadlocks against `apply_late_money` and
    // `apply_paid_effects`.
    let mut now = if let Some(modes) = keys.fence {
        match crate::region_fence::recheck_at_payment(tx, modes, order.id, || {
            keys.clock.map_or(now, |clock| now.max(clock.now()))
        })
        .await
        {
            Ok(fence_now) => fence_now,
            Err(failure) => return Ok(Err(failure)),
        }
    } else {
        keys.clock.map_or(now, |clock| now.max(clock.now()))
    };

    // Lock this auction order's own winning reservation (identified by the
    // `command_id` on its `order.created` event) in canonical order and sample
    // post-lock time before allowing direct conversion: an expired-but-unswept
    // reservation or one whose lock wait crossed `expires_at` must never
    // convert directly, and a separate `inventory.reserve` by the same buyer
    // on the same listing can never be substituted for it.
    let mut locked_auction_reservation: Option<(Uuid, DateTime<Utc>)> = None;
    if let Some(auction_aggregate_id) = &order.auction_aggregate_id {
        let active: Option<(Uuid, DateTime<Utc>)> = if let Some(res_id) =
            crate::handlers::auction_reservation_id(&mut **tx, order.id).await?
        {
            sqlx::query_as(
                "SELECT id, expires_at FROM reservations \
                     WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
                       AND status = 'active' FOR UPDATE",
            )
            .bind(res_id)
            .bind(auction_aggregate_id)
            .bind(&order.buyer_pubky)
            .fetch_optional(&mut **tx)
            .await?
        } else {
            None
        };
        now = keys.clock.map_or(now, |clock| now.max(clock.now()));
        let Some((reservation_id, expires_at)) = active else {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "The reserved inventory for this order is no longer held.",
            )));
        };
        if expires_at <= now {
            return Ok(Err(CommandFailure::refused_with_reason(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "Your window to pay for this auction has ended.",
                REASON_AUCTION_WINDOW_ENDED,
            )));
        }
        locked_auction_reservation = Some((reservation_id, expires_at));
    }

    // The money rails route an undeliverable digital order to the refund
    // path before calling this (§6 D3); every other caller is refused
    // here, before any write, so no receipt is ever issued for it.
    if crate::handlers::digital_orders::unpinnable(tx, &order).await? {
        return Ok(Err(CommandFailure::refused_with_reason(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            "The seller's digital delivery is not set up.",
            crate::handlers::digital::REASON_NOT_READY,
        )));
    }

    // Every confirming path passes a payment lock point first by
    // construction ("only a payment locks an item"), so a non-auction order
    // that does not hold stock here is an invariant violation, never a race
    // to tolerate. Auction orders hold through their winning reservation,
    // locked and verified live above.
    if order.auction_aggregate_id.is_none() && !order.stock_held {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvariantViolation,
            ErrorCode::InvariantViolation,
            "The reserved inventory for this order is no longer held.",
        )));
    }

    // Acquire all drop, listing, and variant inventory locks in canonical
    // order before sampling the final authoritative confirmation timestamp
    // and performing any mutation, so waiting on inventory rows cannot cross
    // `expires_at` or write a stale pre-lock timestamp.
    if let Some(drop_aggregate_id) = &order.drop_aggregate_id {
        if crate::handlers::drops::fetch_drop_for_update(tx, drop_aggregate_id)
            .await?
            .is_some()
        {
            crate::handlers::drops::lock_listing_bindings(tx, drop_aggregate_id).await?;
        }
    }
    let mut listing_ids: Vec<&str> = crate::handlers::order_line_listings(&order).collect();
    listing_ids.sort_unstable();
    listing_ids.dedup();
    crate::handlers::lock_listings_in_order(tx, listing_ids.iter().copied()).await?;
    for aggregate_id in &listing_ids {
        let _ = crate::variant_stock::lock_rows(tx, aggregate_id).await?;
    }
    now = keys.clock.map_or(now, |clock| now.max(clock.now()));
    if let Some((_, expires_at)) = locked_auction_reservation {
        if expires_at <= now {
            return Ok(Err(CommandFailure::refused_with_reason(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "Your window to pay for this auction has ended.",
                REASON_AUCTION_WINDOW_ENDED,
            )));
        }
    }

    if let Some((reservation_id, _)) = locked_auction_reservation {
        let converted = sqlx::query(
            "UPDATE reservations SET status = 'converted', updated_at = $2 \
             WHERE id = $1 AND status = 'active'",
        )
        .bind(reservation_id)
        .bind(now)
        .execute(&mut **tx)
        .await?;
        if converted.rows_affected() != 1 {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "The reserved inventory for this order is no longer held.",
            )));
        }
    }

    // Editions (ADR-0026 layer 2): the drop row lock is taken BEFORE the
    // listing row locks below (the shared lock order). The new paid count
    // is this order's edition — assigned only here, under the drop lock,
    // exactly once per order, so editions are 1-based and gapless over paid
    // orders. Reaching the total ends the drop sold out and notifies the
    // seller.
    let edition = match &order.drop_aggregate_id {
        Some(drop_aggregate_id) => {
            match crate::handlers::drops::record_paid_unit(
                tx,
                drop_aggregate_id,
                actor,
                command_id,
                now,
            )
            .await?
            {
                Ok(edition) => {
                    Some(i32::try_from(edition).expect("drop totals are at most 1000000"))
                }
                Err(failure) => return Ok(Err(failure)),
            }
        }
        None => None,
    };

    // Move each line's quantity from reserved to sold under the quantity
    // balance constraint; the listing machine declares reserved -> sold for
    // exactly this payment confirmation.
    crate::handlers::lock_listings_in_order(tx, crate::handlers::order_line_listings(&order))
        .await?;
    let lines = order.lines.as_array().expect("order lines are an array");
    for line in lines {
        let aggregate_id = line["listing_aggregate_id"]
            .as_str()
            .expect("order line carries its listing aggregate id");
        let quantity = line["quantity"]
            .as_i64()
            .expect("order line carries its quantity");
        let Some(listing) = fetch_listing_for_update(tx, aggregate_id).await? else {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvariantViolation,
                ErrorCode::InvariantViolation,
                "An order line's listing is missing.",
            )));
        };
        let rows = crate::variant_stock::lock_rows(tx, aggregate_id).await?;
        let reserved_here = crate::variant_stock::resolve_held(&rows, line["variant_id"].as_str())
            .ok()
            .filter(|row| row.reserved_quantity >= quantity);
        let Some(row) = reserved_here else {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "The reserved inventory for this order is no longer held.",
            )));
        };
        let new_state = crate::variant_stock::listing_state(
            listing.available_quantity,
            listing.reserved_quantity - quantity,
            listing.made_to_order,
        );
        debug_assert!(can_transition(
            &listing_machine(),
            &listing.state,
            new_state
        ));
        if !crate::variant_stock::confirm_sale(tx, aggregate_id, &row.variant_id, quantity).await? {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "The reserved inventory for this order is no longer held.",
            )));
        }
        sqlx::query(
            "UPDATE listings SET server_revision = server_revision + 1, state = $2, \
             updated_at = $3 WHERE aggregate_id = $1",
        )
        .bind(aggregate_id)
        .bind(new_state)
        .bind(now)
        .execute(&mut **tx)
        .await?;
    }

    // The receipt hash covers the canonical snake_case receipt payload in
    // fixed field order, BLAKE3 like the prototype engine. A bitcoin-bound
    // order's recorded total is the paykit total (price + nonce, §B.11.3):
    // the figure the marketplace charged, displayed and recorded.
    // An order settled in USDT records the USDT0 amount that was paid.
    let (receipt_total, receipt_currency, receipt_exponent) = match (
        order.payment_asset.as_deref(),
        order.payment_amount_minor,
        order.payment_exponent,
    ) {
        (Some("USDT"), Some(amount), Some(exponent)) => (amount, "USDT", i32::from(exponent)),
        _ if order.paykit_total_sats.is_some() => (
            order.paykit_total_sats.unwrap_or(order.total_minor),
            "SAT",
            0,
        ),
        _ => (order.total_minor, order.currency.as_str(), order.exponent),
    };
    let receipt_id = Uuid::new_v4();
    let total = money_json(receipt_total, receipt_currency, receipt_exponent);
    let merchandise_total = money_json(order.total_minor, &order.currency, order.exponent);
    let canonical = serde_json::to_vec(&json!({
        "order_id": order.id,
        "payment_id": payment.id,
        "total": total,
        "merchandise_total": merchandise_total,
        "issued_at": format_timestamp(now),
    }))
    .expect("receipt payload serializes infallibly");
    let content_hash = blake3::hash(&canonical).to_hex().to_string();
    let receipt: ReceiptRow = sqlx::query_as(
        "INSERT INTO receipts (id, order_id, payment_id, issuer_pubky, recipient_pubky, \
         total_minor, currency, exponent, merchandise_total_minor, merchandise_currency, \
         merchandise_exponent, content_hash, issued_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
         RETURNING id, order_id, payment_id, issuer_pubky, recipient_pubky, total_minor, \
         currency, exponent, merchandise_total_minor, merchandise_currency, \
         merchandise_exponent, content_hash, issued_at",
    )
    .bind(receipt_id)
    .bind(order.id)
    .bind(payment.id)
    .bind(&order.seller_pubky)
    .bind(&order.buyer_pubky)
    .bind(receipt_total)
    .bind(receipt_currency)
    .bind(receipt_exponent)
    .bind(order.total_minor)
    .bind(&order.currency)
    .bind(order.exponent)
    .bind(&content_hash)
    .bind(now)
    .fetch_one(&mut **tx)
    .await?;

    // The pickup pin rides the receipt transaction: the immutable per-line
    // terms snapshot is written (or not, when the listing had no details)
    // exactly once, in the same transaction as the receipt insert.
    let pinned_lines = if order.fulfillment == "pickup" {
        crate::handlers::pickup::pin_pickup_lines(
            tx,
            order.id,
            &order.lines,
            &payment.adapter,
            keys.pickup,
            now,
        )
        .await?
    } else {
        order.lines.clone()
    };
    // Digital instant lines pin in the same transaction; an order whose
    // every line is instant is delivered at once (§3.6).
    let is_digital = order.fulfillment == "digital";
    if is_digital {
        crate::handlers::digital_orders::pin_digital_lines(
            tx,
            &order,
            &payment.adapter,
            keys.digital,
            now,
        )
        .await?;
    }
    // Who releases the instant lines is frozen with the receipt: the payment
    // itself under `DIGITAL_RELEASE=payment`, the seller afterwards under
    // `seller`, so a later change to the switch never moves a paid order.
    let has_instant = crate::handlers::digital_orders::has_instant_lines(&order);
    let release_now = keys.digital_release == crate::config::DigitalRelease::Payment;
    let delivered_now =
        is_digital && release_now && crate::handlers::digital_orders::all_lines_instant(&order);
    let confirmed_state = if delivered_now { "delivered" } else { "paid" };

    // The hold clears with the conversion: the stock is sold now, so no
    // window can release it and no cancellation path treats it as reserved.
    let updated_order: OrderRow = sqlx::query_as(&format!(
        "UPDATE orders SET revision = revision + 1, state = $6, receipt_id = $2, \
         edition = $3, stock_held = false, hold_expires_at = NULL, lines = $5, updated_at = $4, \
         digital_delivered_at = CASE WHEN $6 = 'delivered' THEN $4 ELSE digital_delivered_at END, \
         digital_release = CASE WHEN $7 THEN $8 ELSE digital_release END, \
         digital_released_at = CASE WHEN $7 AND $9 THEN $4 ELSE digital_released_at END \
         WHERE id = $1 RETURNING {ORDER_COLUMNS}"
    ))
    .bind(order.id)
    .bind(receipt_id)
    .bind(edition)
    .bind(now)
    .bind(&pinned_lines)
    .bind(confirmed_state)
    .bind(has_instant)
    .bind(keys.digital_release.as_str())
    .bind(release_now)
    .fetch_one(&mut **tx)
    .await?;
    let receipt_event_id = insert_event(
        tx,
        command_id,
        &ids::order_aggregate_id(order.id),
        updated_order.revision,
        actor,
        "receipt.issued",
        now,
    )
    .await?;
    if delivered_now {
        insert_notification_intent(
            tx,
            receipt_event_id,
            "order_delivered",
            &updated_order.buyer_pubky,
            actor,
            &ids::order_aggregate_id(updated_order.id),
            None,
            now,
        )
        .await?;
    }

    Ok(Ok((updated_order, receipt, receipt_event_id, now)))
}
