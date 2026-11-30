use chrono::{DateTime, Utc};
use marketplace_domain::commands::{Command, FulfillmentMethod, OfferCheckoutPayload};
use marketplace_domain::{ids, ErrorCode};
use serde_json::json;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::clock::Clock;
use crate::executor::insert_event;
use crate::handlers::offers::OFFER_COLUMNS;
use crate::handlers::{fetch_listing_for_update, insert_notification_intent};
use crate::model::OfferRow;
use crate::result::{CommandFailure, HandlerResult, HandlerSuccess};

#[derive(sqlx::FromRow)]
struct AwardReservation {
    listing_aggregate_id: String,
    buyer_pubky: String,
    quantity: i64,
    status: String,
    expires_at: DateTime<Utc>,
    offer_award_id: Option<Uuid>,
    variant_id: Option<String>,
}

/// Resolves an accepted `offer.checkout` command's currency locally before any
/// moderation, lifecycle, or region-fence homeserver reads run, preserving
/// buyer authorization, aggregate-id, revision, state, and award-window
/// precedence. The locked check in [`handle`] stays authoritative under
/// `FOR UPDATE`.
pub(crate) async fn checkout_currency_refusal(
    pool: &sqlx::PgPool,
    clock: &dyn crate::clock::Clock,
    fx: crate::fx::FxFeedAdmission,
    actor: &str,
    command: &Command,
    payload: &OfferCheckoutPayload,
) -> Result<Option<CommandFailure>, sqlx::Error> {
    let offer: Option<OfferRow> =
        sqlx::query_as(&format!("SELECT {OFFER_COLUMNS} FROM offers WHERE id = $1"))
            .bind(payload.offer_id)
            .fetch_optional(pool)
            .await?;
    let Some(offer) = offer else {
        return Ok(None);
    };
    let now = clock.now();
    if command.aggregate_id != ids::offer_aggregate_id(offer.id)
        || actor != offer.buyer_pubky
        || offer.state == "converted"
        || command.expected_revision != offer.revision
        || offer.expiry_reason.as_deref() == Some("award_window")
        || offer.state != "accepted"
        || offer
            .award_expires_at
            .is_none_or(|deadline| now >= deadline)
    {
        return Ok(None);
    }
    let offer_currency = offer
        .accepted_currency
        .as_deref()
        .unwrap_or(&offer.currency);
    Ok(crate::handlers::fx_currency_refusal(
        fx,
        offer_currency,
        "payload.offer_id",
    ))
}

#[allow(clippy::too_many_arguments)]
pub async fn handle(
    tx: &mut Transaction<'_, Postgres>,
    actor: &str,
    command: &Command,
    payload: &OfferCheckoutPayload,
    clock: &dyn Clock,
    hold_window_seconds: i64,
    require_encrypted_delivery: bool,
    fx: crate::fx::FxFeedAdmission,
    fence: &crate::region_fence::FencePlan,
) -> Result<HandlerResult, sqlx::Error> {
    // The EU fence's per-seller counter lock comes before every other lock
    // of this transaction (`docs/lock-order.md`).
    crate::region_fence::lock_sellers(tx, fence).await?;
    let offer: Option<OfferRow> = sqlx::query_as(&format!(
        "SELECT {OFFER_COLUMNS} FROM offers WHERE id = $1 FOR UPDATE"
    ))
    .bind(payload.offer_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(offer) = offer else {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::Unauthorized,
            ErrorCode::Unauthorized,
            "Only the accepted offer's buyer may place this order.",
        )));
    };
    if command.aggregate_id != ids::offer_aggregate_id(offer.id) {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidCommand,
            ErrorCode::InvalidCommand,
            "The offer checkout input is invalid.",
        )));
    }
    if actor != offer.buyer_pubky {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::Unauthorized,
            ErrorCode::Unauthorized,
            "Only the accepted offer's buyer may place this order.",
        )));
    }
    if offer.state == "converted" {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::AwardAlreadyConverted,
            ErrorCode::AwardAlreadyConverted,
            "This accepted offer has already been converted to an order.",
        )));
    }
    if command.expected_revision != offer.revision {
        return Ok(Err(CommandFailure::refused_with_revision(
            crate::refusal_audit::RefusalKind::RevisionConflict,
            ErrorCode::RevisionConflict,
            "The offer revision is stale.",
            offer.revision,
        )));
    }
    let lock_now = clock.now();
    if offer.expiry_reason.as_deref() == Some("award_window")
        || (offer.state == "accepted"
            && offer
                .award_expires_at
                .is_none_or(|deadline| lock_now >= deadline))
    {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::AwardExpired,
            ErrorCode::AwardExpired,
            "This accepted offer's checkout window has expired. Nothing was ordered.",
        )));
    }
    if offer.state != "accepted" {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            "Only an accepted offer can enter offer checkout.",
        )));
    }
    let offer_currency = offer
        .accepted_currency
        .as_deref()
        .unwrap_or(&offer.currency);
    if let Some(refusal) =
        crate::handlers::fx_currency_refusal(fx, offer_currency, "payload.offer_id")
    {
        return Ok(Err(refusal));
    }
    if offer.accepted_variant_id.as_deref() != Some(&payload.variant_id) {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::AwardVariantMismatch,
            ErrorCode::AwardVariantMismatch,
            "The checkout variant does not match the accepted offer.",
        )));
    }
    if offer.award_id != Some(payload.award_id)
        || offer.accepted_listing_aggregate_id.as_deref() != Some(&payload.listing_aggregate_id)
        || offer.accepted_listing_revision != Some(payload.listing_revision)
        || offer.accepted_listing_record_sha256.as_deref() != Some(&payload.listing_record_sha256)
    {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::AwardListingChanged,
            ErrorCode::AwardListingChanged,
            "The listing snapshot does not match the offer terms.",
        )));
    }
    if offer.accepted_quantity != Some(payload.quantity) {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::AwardQuantityMismatch,
            ErrorCode::AwardQuantityMismatch,
            "The checkout quantity does not match the accepted offer.",
        )));
    }

    let reservation_id = offer
        .reservation_id
        .ok_or_else(|| sqlx::Error::Protocol("accepted offer has no reservation".to_string()))?;
    let reservation: Option<AwardReservation> = sqlx::query_as(
        "SELECT listing_aggregate_id, buyer_pubky, quantity, status, expires_at, offer_award_id, \
             variant_id FROM reservations WHERE id = $1 FOR UPDATE",
    )
    .bind(reservation_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(reservation) = reservation else {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::AwardHoldMissing,
            ErrorCode::AwardHoldMissing,
            "The inventory reserved for this accepted offer is no longer held.",
        )));
    };
    let lock_now = clock.now();
    if reservation.status != "active" || reservation.expires_at <= lock_now {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::AwardExpired,
            ErrorCode::AwardExpired,
            "This accepted offer's checkout window has expired. Nothing was ordered.",
        )));
    }
    let Some(listing) = fetch_listing_for_update(tx, &reservation.listing_aggregate_id).await?
    else {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::AwardHoldMissing,
            ErrorCode::AwardHoldMissing,
            "The inventory reserved for this accepted offer is no longer held.",
        )));
    };
    if !listing.accepts_commitment_created_at(offer.created_at) {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::NotFound,
            ErrorCode::NotFound,
            "The offer listing is unavailable.",
        )));
    }
    let rows = crate::variant_stock::lock_rows(tx, &listing.aggregate_id).await?;
    let lock_now = clock.now();
    if reservation.expires_at <= lock_now {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::AwardExpired,
            ErrorCode::AwardExpired,
            "This accepted offer's checkout window has expired. Nothing was ordered.",
        )));
    }
    let still_reserved =
        crate::variant_stock::resolve_held(&rows, reservation.variant_id.as_deref())
            .is_ok_and(|row| row.reserved_quantity >= reservation.quantity);
    if reservation.buyer_pubky != offer.buyer_pubky
        || reservation.listing_aggregate_id != payload.listing_aggregate_id
        || reservation.quantity != payload.quantity
        || reservation.offer_award_id != Some(payload.award_id)
        || !still_reserved
    {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::AwardHoldMissing,
            ErrorCode::AwardHoldMissing,
            "The inventory reserved for this accepted offer is no longer held.",
        )));
    }
    // The award settles through the fulfillment the buyer chose, validated
    // against the methods the ACCEPTED snapshot published — the same snapshot
    // that priced its shipping — never the mutable listing row, which can
    // diverge from it or change after acceptance. A disallowed choice is a
    // typed refusal, never a silent fall back.
    let fulfillment = payload.fulfillment.unwrap_or(FulfillmentMethod::Shipping);
    if !offer
        .award_fulfillment_methods()
        .iter()
        .any(|accepted| accepted == fulfillment.as_str())
    {
        return Ok(Err(CommandFailure::refused_with_reason(
            crate::refusal_audit::RefusalKind::InvalidState,
            ErrorCode::InvalidState,
            "The accepted offer does not include the chosen fulfillment method.",
            "fulfillment_not_published",
        )));
    }
    let pickup = fulfillment == FulfillmentMethod::Pickup;
    let sealed = match crate::handlers::delivery_envelope::match_offer_envelope(
        payload.delivery_address.is_some(),
        payload.delivery_address_envelope.as_ref(),
        require_encrypted_delivery,
    ) {
        Ok(sealed) => sealed,
        Err(failure) => return Ok(Err(failure)),
    };
    let delivery_address = match (
        &payload.delivery_address,
        &payload.delivery_address_envelope,
        pickup,
    ) {
        (Some(address), None, false) => {
            Some(serde_json::to_value(address).expect("address serializes"))
        }
        (None, Some(_), false) | (None, None, true) => None,
        (_, _, true) => {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidCommand,
                ErrorCode::InvalidCommand,
                "A checkout with no shipped group must not carry a delivery address.",
            )));
        }
        (None, None, false) => {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidCommand,
                ErrorCode::InvalidCommand,
                "A delivery address is required when any checkout group ships.",
            )));
        }
        (Some(_), Some(_), false) => {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidCommand,
                ErrorCode::InvalidCommand,
                "Send the delivery address or its envelope, not both.",
            )));
        }
    };

    // A shipped award was priced for the destination the offer named, or for
    // none; the order ships to that country, and a destination the offer
    // never named is not accepted here, where no shop limit is read.
    // Pickup ships nowhere.
    let destination_country = if pickup {
        None
    } else {
        match (&offer.destination_country, &payload.destination_country) {
            (Some(offered), Some(presented)) if offered == presented => Some(offered.clone()),
            (Some(_), _) | (None, Some(_)) => {
                return Ok(Err(CommandFailure::refused_with_reason(
                    crate::refusal_audit::RefusalKind::InvalidCommand,
                    ErrorCode::InvalidCommand,
                    "The destination country must be the one the offer was priced for.",
                    crate::shipping::REASON_DESTINATION_MISMATCH,
                )));
            }
            (None, None) => None,
        }
    };
    let shipping_quotes = if pickup {
        None
    } else {
        offer.accepted_shipping_quotes.clone()
    };

    let order_id = Uuid::new_v4();
    let payment_id = Uuid::new_v4();
    let subtotal = offer
        .accepted_subtotal_minor
        .ok_or_else(|| sqlx::Error::Protocol("accepted offer has no subtotal".to_string()))?;
    // A pickup order's shipping is zero, never charged and refunded later
    // (§A2): the buyer pays the accepted merchandise subtotal only.
    let (shipping, total) = if pickup {
        (0, subtotal)
    } else {
        (
            offer.accepted_shipping_minor.unwrap_or(0),
            offer
                .accepted_total_minor
                .ok_or_else(|| sqlx::Error::Protocol("accepted offer has no total".to_string()))?,
        )
    };
    let currency = offer
        .accepted_currency
        .as_deref()
        .unwrap_or(&offer.currency);
    let exponent = offer.accepted_exponent.unwrap_or(offer.exponent);
    let lines = json!([{
        "listing_aggregate_id": offer.accepted_listing_aggregate_id,
        "listing_revision": offer.accepted_listing_revision,
        "title": offer.accepted_listing_title,
        "quantity": reservation.quantity,
        "unit_price": {"amount_minor": offer.accepted_unit_price_minor, "currency": currency, "exponent": exponent},
        "subtotal": {"amount_minor": subtotal, "currency": currency, "exponent": exponent},
        "shipping": {"amount_minor": shipping, "currency": currency, "exponent": exponent},
        "priced_from": "offer",
        "offer_id": offer.id,
        "award_id": payload.award_id,
        "variant_id": payload.variant_id,
        "fulfillment": fulfillment.as_str()
    }]);
    let hold_expires_at = lock_now + chrono::Duration::seconds(hold_window_seconds);
    if let Err(failure) = crate::region_fence::check_new_order(
        tx,
        fence,
        &offer.seller_pubky,
        crate::region_fence::NewOrder {
            total_minor: total,
            currency,
            exponent,
        },
        lock_now,
    )
    .await
    {
        return Ok(Err(failure));
    }
    let converted_reservation: Option<Uuid> = sqlx::query_scalar(
        "UPDATE reservations SET status = 'converted', updated_at = $2 \
         WHERE id = $1 AND status = 'active' RETURNING id",
    )
    .bind(reservation_id)
    .bind(lock_now)
    .fetch_optional(&mut **tx)
    .await?;
    if converted_reservation.is_none() {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::AwardHoldMissing,
            ErrorCode::AwardHoldMissing,
            "The inventory reserved for this accepted offer is no longer held.",
        )));
    }
    sqlx::query(
        "INSERT INTO orders (id, checkout_command_id, offer_award_id, priced_from, \
         buyer_pubky, seller_pubky, revision, state, lines, delivery_address, subtotal_minor, \
         shipping_minor, total_minor, currency, exponent, payment_id, \
         stock_held, hold_expires_at, fulfillment, created_at, updated_at, \
         delivery_address_envelope, delivery_key_id, buyer_country, destination_country, \
         shipping_quotes) \
         VALUES ($1, $2, $3, 'offer', $4, $5, 1, 'pending_payment', $6, $7, $8, $9, $10, \
         $11, $12, $13, TRUE, $14, $16, $15, $15, $17, $18, $19, $20, $21)",
    )
    .bind(order_id)
    .bind(command.command_id)
    .bind(payload.award_id)
    .bind(actor)
    .bind(&offer.seller_pubky)
    .bind(&lines)
    .bind(&delivery_address)
    .bind(subtotal)
    .bind(shipping)
    .bind(total)
    .bind(currency)
    .bind(exponent)
    .bind(payment_id)
    .bind(hold_expires_at)
    .bind(lock_now)
    .bind(fulfillment.as_str())
    .bind(sealed.as_ref().map(|stored| stored.bytes.as_slice()))
    .bind(sealed.as_ref().map(|stored| stored.key_id.as_str()))
    .bind(&payload.buyer_country)
    .bind(&destination_country)
    .bind(&shipping_quotes)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "INSERT INTO payments (id, order_id, buyer_pubky, seller_pubky, revision, adapter, \
         state, confirmations, amount_minor, currency, exponent, \
         merchandise_amount_minor, merchandise_currency, merchandise_exponent, \
         created_at, updated_at) \
         VALUES ($1, $2, $3, $4, 1, 'sandbox', 'awaiting_entitlement', 0, $5, $6, $7, \
                 $5, $6, $7, $8, $8)",
    )
    .bind(payment_id)
    .bind(order_id)
    .bind(actor)
    .bind(&offer.seller_pubky)
    .bind(total)
    .bind(currency)
    .bind(exponent)
    .bind(lock_now)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "UPDATE offers SET state = 'converted', revision = revision + 1, \
         converted_order_id = $2, converted_at = $3, updated_at = $3 WHERE id = $1",
    )
    .bind(offer.id)
    .bind(order_id)
    .bind(lock_now)
    .execute(&mut **tx)
    .await?;
    let event_id = insert_event(
        tx,
        command.command_id,
        &offer.aggregate_id,
        offer.revision + 1,
        actor,
        "offer.converted",
        lock_now,
    )
    .await?;
    let order_event_id = insert_event(
        tx,
        command.command_id,
        &ids::order_aggregate_id(order_id),
        1,
        actor,
        "order.created",
        lock_now,
    )
    .await?;
    insert_notification_intent(
        tx,
        order_event_id,
        "order_created",
        &offer.seller_pubky,
        actor,
        &ids::order_aggregate_id(order_id),
        None,
        lock_now,
    )
    .await?;
    let mut result = json!({
        "kind": "order",
        "order": {
            "id": order_id,
            "priced_from": "offer",
            "offer_award_id": payload.award_id,
            "lines": lines,
            "subtotal": {"amount_minor": subtotal, "currency": currency, "exponent": exponent},
            "shipping": {"amount_minor": shipping, "currency": currency, "exponent": exponent},
            "total": {"amount_minor": total, "currency": currency, "exponent": exponent},
            "payment_id": payment_id,
            "stock_held": true,
            "hold_expires_at": hold_expires_at,
        }
    });
    if let Some(country) = &destination_country {
        result["order"]["destination_country"] = json!(country);
    }
    if let Some(quotes) = &shipping_quotes {
        result["order"]["shipping_quotes"] = quotes.clone();
    }
    Ok(Ok(HandlerSuccess {
        revision: offer.revision + 1,
        event_ids: vec![event_id, order_event_id],
        result,
    }))
}
