//! Role-scoped read projections.
//!
//! Every endpoint requires the same Bearer session as `/v1/commands` and
//! enforces object-level participation in the SQL `WHERE` clause: the
//! authenticated actor is bound as a query parameter, so a non-participant's
//! query can never match another user's rows. Single-object endpoints return
//! 404 for absent *and* non-participant rows, so they do not reveal whether
//! an aggregate exists.
//!
//! Redaction (ADR-0019 §8): projections never carry private delivery
//! details (`orders.delivery_address`) or the Locks bundle correlation,
//! which exists only encrypted in `payment_locks_correlations` and has no
//! serialization path at all; see [`crate::model::OrderRow::projection`]
//! and [`crate::model::PaymentRow::projection`]. Offer messages are
//! negotiation content between exactly the two offer participants, and the
//! projection is readable by exactly those two participants — the same
//! audience the command results already return them to.
//!
//! Pagination: list endpoints accept `?limit=` between 1 and
//! [`MAX_LIMIT`] (default [`DEFAULT_LIMIT`]); anything else is rejected
//! with 422 `INVALID_COMMAND`. Ordering is newest-first and stable:
//! `created_at DESC, id DESC`.

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use chrono::{DateTime, Utc};
use marketplace_domain::ErrorCode;
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth::Actor;
use crate::clock::format_timestamp;
use crate::handlers::auction::personal_minimum_next_bid;
use crate::handlers::{
    drops::DROP_COLUMNS, offers::OFFER_COLUMNS, AUCTION_RESERVE_COLUMNS, LISTING_COLUMNS,
    REVIEW_COLUMNS,
};
use crate::model::{
    AuctionReserveRow, AuctionState, DropRow, ListingRow, NotificationRow, OfferRow, OrderRow,
    PaymentRow, ReceiptRow, ReviewRow,
};
use crate::moderation_decisions;
use crate::AppState;

pub const DEFAULT_LIMIT: i64 = 50;
pub const MAX_LIMIT: i64 = 200;

pub const ORDER_COLUMNS: &str =
    "id, auction_aggregate_id, drop_aggregate_id, buyer_pubky, seller_pubky, \
     (EXISTS (SELECT 1 FROM seller_payment_configs AS seller_config \
       WHERE seller_config.seller_pubky = orders.seller_pubky \
       AND (seller_config.bitcoin_enabled \
         OR seller_config.paypal_merchant_email IS NOT NULL)) \
      OR EXISTS (SELECT 1 FROM seller_accepted_payment_options AS seller_option \
       WHERE seller_option.seller_pubky = orders.seller_pubky \
       AND seller_option.enabled)) AS seller_has_rail, revision, \
     state, lines, delivery_address, checkout_command_id, delivery_address_envelope, \
     delivery_key_id, subtotal_minor, shipping_minor, destination_country, shipping_quotes, total_minor, \
     currency, exponent, payment_id, receipt_id, edition, \
     cancellation_reason, stock_held, hold_expires_at, hold_source, \
     shipment, delivery_assumed, delivery_assume_days, auto_complete_days, return_policy, return_request, external_refund, payment_method, fiat_checkout_url, \
     payment_reported_at, fiat_transaction_ref, fiat_verified_by, payment_reversed_at, payment_reversal_cancelled_at, gateway_refund_review_at, \
     EXISTS (SELECT 1 FROM gateway_refund_inbox AS refund_inbox \
       WHERE refund_inbox.order_id = orders.id AND refund_inbox.resolved_at IS NULL) \
       AS gateway_refund_unmatched, shipping_label, paykit_request_reference, paykit_request_state, \
     paykit_delivery_state, \
     paykit_last_checked_at, paykit_last_check_completed_at, paykit_invoice_id, paykit_api, paykit_payment_reference, \
     paykit_operation_id, paykit_payment_window_seconds, paykit_asset, \
     paykit_stack_id, paykit_stack_endpoint, \
     paykit_total_sats, paykit_expires_at, paykit_prepare_expires_at, paykit_allocation_mode, \
     bitcoin_quote_rate, bitcoin_quote_source, bitcoin_quote_fetched_at, bitcoin_quoted_sats, \
     bitcoin_quote_expires_at, bitcoin_quote_currency, bitcoin_quote_exponent, \
     bitcoin_quote_spread_bps, paykit_observed_sats, \
     paykit_address_fingerprint, paykit_bind_attempt, paykit_activation_state, \
     paykit_observation, paykit_seller_confirmation_entered_at, \
     paykit_seller_confirmation_deadline, \
     fulfillment, first_revealed_at, created_at, updated_at, offer_award_id, priced_from, \
     payment_asset, payment_network, payment_amount_minor, payment_exponent, \
     payment_quote_basis, paykit_amount_minor, paykit_accepted_assets, \
     paykit_payment_amounts, payment_finality, payment_finality_at, payment_finality_fence, \
     paykit_second_rail_at, usd_conversion_pair, usd_conversion_source, \
     usd_conversion_usd_rate, usd_conversion_currency_rate, usd_conversion_fetched_at, \
     usd_conversion_cents, payment_confirmation, gateway_payment_seen_at, digital_release, \
     digital_released_at";

pub const PAYMENT_COLUMNS: &str = "id, order_id, buyer_pubky, seller_pubky, revision, adapter, \
     state, confirmations, amount_minor, currency, exponent, \
     merchandise_amount_minor, merchandise_currency, merchandise_exponent, \
     manual_review_entered_at, manual_review_sla_alerted_at, \
     resolution_id, resolution_outcome, resolution_basis, resolved_at, resolved_by_pubky, \
     refund_reference, review_reason, created_at, updated_at";

pub async fn seller_has_rail(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    seller_pubky: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM seller_payment_configs \
         WHERE seller_pubky = $1 \
         AND (bitcoin_enabled \
           OR paypal_merchant_email IS NOT NULL)) \
         OR EXISTS (SELECT 1 FROM seller_accepted_payment_options \
         WHERE seller_pubky = $1 AND enabled)",
    )
    .bind(seller_pubky)
    .fetch_one(&mut **tx)
    .await
}

/// The notification columns plus `order_fulfillment`: the fulfillment of the
/// order the notification is about, read at query time so rows written
/// before the field existed carry it too. It is read only when the recipient
/// is a party to that order; other aggregates, and malformed order ids, read
/// NULL (the guarded CASE never casts a non-UUID).
pub const NOTIFICATION_COLUMNS: &str = "n.id, n.recipient_pubky, n.actor_pubky, n.type, \
     n.aggregate_id, n.amount, n.created_at, n.read_at, n.review_reason, \
     (SELECT o.fulfillment FROM orders o \
      WHERE o.id = CASE WHEN n.aggregate_id ~ \
        '^order:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' \
        THEN substring(n.aggregate_id FROM 7)::uuid END \
      AND (o.buyer_pubky = n.recipient_pubky OR o.seller_pubky = n.recipient_pubky)) \
     AS order_fulfillment";

pub const RECEIPT_COLUMNS: &str = "id, order_id, payment_id, issuer_pubky, recipient_pubky, \
     total_minor, currency, exponent, merchandise_total_minor, merchandise_currency, \
     merchandise_exponent, content_hash, issued_at";

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    limit: Option<i64>,
}

impl ListQuery {
    /// The validated page size: 1..=[`MAX_LIMIT`], default [`DEFAULT_LIMIT`];
    /// `None` for an out-of-range value.
    fn limit(&self) -> Option<i64> {
        match self.limit {
            None => Some(DEFAULT_LIMIT),
            Some(limit) if (1..=MAX_LIMIT).contains(&limit) => Some(limit),
            Some(_) => None,
        }
    }
}

fn invalid_limit() -> Response {
    query_error(
        ErrorCode::InvalidCommand,
        &format!("The limit must be between 1 and {MAX_LIMIT}."),
    )
}

fn query_error(code: ErrorCode, message: &str) -> Response {
    (
        StatusCode::from_u16(code.http_status()).expect("error codes map to valid statuses"),
        Json(json!({ "ok": false, "error": { "code": code, "message": message } })),
    )
        .into_response()
}

fn internal_error(context: &str, error: &sqlx::Error) -> Response {
    tracing::error!(error = %error, "{context} query failed");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({
            "ok": false,
            "error": { "code": "INTERNAL", "message": "The projection could not be read." },
        })),
    )
        .into_response()
}

/// `GET /v1/orders/{id}/review-attestation`: the actor's own stored purchase
/// attestation for the order's first line (ADR 0024 §4), the one a
/// single-listing review publishes. Issuance is deterministic per (order,
/// reviewer, listing), so this re-fetch is idempotent — no consumption
/// semantics. 404 covers absent orders, foreign orders, and orders whose
/// first line the actor has not reviewed, indistinguishably.
pub async fn get_review_attestation(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<Uuid>,
) -> Response {
    let (order, attestations, window) =
        match participant_review_attestations(&state, &actor, id).await {
            Ok(Some(found)) => found,
            Ok(None) => {
                return query_error(ErrorCode::NotFound, "The review attestation was not found.")
            }
            Err(error) => return internal_error("review attestation", &error),
        };
    if let Some(pending) = pending_attestations(&attestations, &window) {
        return pending;
    }
    let first_line = crate::handlers::reviews::order_listings(&order)
        .into_iter()
        .next();
    match attestations
        .into_iter()
        .find(|(listing, _)| Some(listing) == first_line.as_ref())
    {
        Some((_, attestation)) => (
            StatusCode::OK,
            Json(json!({
                "attestation": { "jws": attestation["jws"], "claims": attestation["claims"] }
            })),
        )
            .into_response(),
        None => query_error(ErrorCode::NotFound, "The review attestation was not found."),
    }
}

/// `GET /v1/orders/{id}/review-attestations`: every purchase attestation
/// issued to the caller for the order, one per reviewed listing in line
/// order, each `{ listing_id, jws, claims }`. Participants only; absent and
/// foreign orders are both 404, and a participant with no attestation gets
/// an empty list.
pub async fn get_review_attestations(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<Uuid>,
) -> Response {
    match participant_review_attestations(&state, &actor, id).await {
        Ok(Some((_, attestations, window))) => {
            if let Some(pending) = pending_attestations(&attestations, &window) {
                return pending;
            }
            (
                StatusCode::OK,
                Json(json!({
                    "attestations": attestations
                        .into_iter()
                        .map(|(_, attestation)| attestation)
                        .collect::<Vec<_>>(),
                })),
            )
                .into_response()
        }
        Ok(None) => query_error(ErrorCode::NotFound, "The order was not found."),
        Err(error) => internal_error("review attestations", &error),
    }
}

/// The answer of both attestation routes while the caller's attestations are
/// withheld by the order's double-blind window: `{ status: "pending",
/// releaseAt }`. `None` when nothing is withheld, or when the caller has no
/// attestation to withhold, so the route answers as it always did.
fn pending_attestations(
    attestations: &[(crate::handlers::reviews::OrderListing, Value)],
    window: &crate::review_release::ReviewWindow,
) -> Option<Response> {
    let release_at = window.pending_until()?;
    if attestations.is_empty() {
        return None;
    }
    Some(
        (
            StatusCode::OK,
            Json(json!({
                "status": "pending",
                "releaseAt": crate::clock::format_timestamp(release_at),
            })),
        )
            .into_response(),
    )
}

/// The order and the caller's review attestations for it in line order, or
/// `None` when the caller is not a participant of an existing order.
async fn participant_review_attestations(
    state: &AppState,
    actor: &Actor,
    order_id: Uuid,
) -> Result<
    Option<(
        OrderRow,
        Vec<(crate::handlers::reviews::OrderListing, Value)>,
        crate::review_release::ReviewWindow,
    )>,
    sqlx::Error,
> {
    let order: Option<OrderRow> = sqlx::query_as(&format!(
        "SELECT {ORDER_COLUMNS} FROM orders \
         WHERE id = $1 AND (buyer_pubky = $2 OR seller_pubky = $2)"
    ))
    .bind(order_id)
    .bind(&actor.0)
    .fetch_optional(&state.pool)
    .await?;
    let Some(order) = order else {
        return Ok(None);
    };
    let attestations =
        crate::handlers::reviews::fetch_attestations(&state.pool, &order, &actor.0).await?;
    let window = crate::review_release::read_window(&state.pool, order.id).await?;
    Ok(Some((order, attestations, window)))
}

/// `GET /v1/sellers/{pubky}/band-consent`: the seller's standing amount-band
/// preference (ratified D2). Readable by any authenticated user — it is a
/// disclosure preference, not private order data — so the buyer's client can
/// honestly decide whether to surface the per-review band opt-in. Absent row
/// means "not consented".
pub async fn get_band_consent(
    State(state): State<AppState>,
    Extension(_actor): Extension<Actor>,
    Path(seller_pubky): Path<String>,
) -> Response {
    if !marketplace_domain::pubky::is_valid_pubky(&seller_pubky) {
        return query_error(ErrorCode::InvalidCommand, "The seller pubky is invalid.");
    }
    let row: Result<Option<(bool,)>, sqlx::Error> = sqlx::query_as(
        "SELECT allows_amount_band FROM attestation_band_consents WHERE seller_pubky = $1",
    )
    .bind(&seller_pubky)
    .fetch_optional(&state.pool)
    .await;
    match row {
        Ok(row) => (
            StatusCode::OK,
            Json(json!({
                "seller_pubky": seller_pubky,
                "allows_amount_band": row.map(|(allows,)| allows).unwrap_or(false),
            })),
        )
            .into_response(),
        Err(error) => internal_error("band consent", &error),
    }
}

/// `GET /v1/listings/{aggregate_id}`: the listing/inventory projection,
/// readable by any authenticated user (public catalog data). Exposes no
/// buyer identity beyond the auction's current leader, which the auction
/// state already makes visible to every bidder. An auction bidder additionally
/// receives only their own proxy maximum and the minimum next maximum accepted
/// for that bidder; this field is absent for other viewers. A tombstoned
/// listing is not found.
pub async fn get_listing(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(aggregate_id): Path<String>,
) -> Response {
    let listing: Result<Option<ListingRow>, sqlx::Error> = sqlx::query_as(&format!(
        "SELECT {LISTING_COLUMNS} FROM listings WHERE aggregate_id = $1 AND deleted_at IS NULL"
    ))
    .bind(&aggregate_id)
    .fetch_optional(&state.pool)
    .await;
    match listing {
        Ok(Some(listing)) => {
            let own_bid: Result<Option<(i64, String, i32)>, sqlx::Error> = sqlx::query_as(
                "SELECT maximum_amount_minor, currency, exponent FROM bids \
                 WHERE listing_aggregate_id = $1 AND bidder_pubky = $2 \
                 ORDER BY maximum_amount_minor DESC LIMIT 1",
            )
            .bind(&aggregate_id)
            .bind(&actor.0)
            .fetch_optional(&state.pool)
            .await;
            let own_bid = match own_bid {
                Ok(own_bid) => own_bid,
                Err(error) => return internal_error("listing viewer bid", &error),
            };
            let viewer_bid = match (own_bid, listing.auction.as_ref()) {
                (Some((maximum_minor, currency, exponent)), Some(auction_value)) => {
                    match AuctionState::from_value(auction_value) {
                        Ok(auction) => {
                            let minimum_minor = personal_minimum_next_bid(
                                auction.current_price.amount_minor,
                                auction.minimum_increment.amount_minor,
                                maximum_minor,
                                auction.bid_count,
                            );
                            Some(json!({
                                "maximum_amount": crate::model::money_json(
                                    maximum_minor,
                                    &currency,
                                    exponent,
                                ),
                                "minimum_next_bid": crate::model::money_json(
                                    minimum_minor,
                                    &currency,
                                    exponent,
                                ),
                            }))
                        }
                        Err(_) => return internal_projection_error("listing"),
                    }
                }
                _ => None,
            };
            let reserve: Result<Option<AuctionReserveRow>, sqlx::Error> = sqlx::query_as(&format!(
                "SELECT {AUCTION_RESERVE_COLUMNS} FROM listing_auction_reserves \
                     WHERE listing_aggregate_id = $1"
            ))
            .bind(&aggregate_id)
            .fetch_optional(&state.pool)
            .await;
            let reserve = match reserve {
                Ok(reserve) => reserve,
                Err(error) => return internal_error("listing reserve", &error),
            };
            match listing.projection_for_actor_with_auction(&actor.0, reserve.as_ref(), viewer_bid)
            {
                Ok(view) => (StatusCode::OK, Json(view)).into_response(),
                Err(_) => internal_projection_error("listing"),
            }
        }
        Ok(None) => query_error(ErrorCode::NotFound, "The listing was not found."),
        Err(error) => internal_error("listing", &error),
    }
}

/// `GET /v1/listings/{aggregate_id}/bids`: the auction's bid history as the
/// visible price progression — sequence, bidder, the visible price right
/// after each bid, and when. Any authenticated user may read it (the same
/// audience that can bid), which is what makes the one-winner algorithm
/// auditable from outside. Deliberately ABSENT: every bidder's proxy
/// maximum, which stays secret forever; bids recorded before the visible
/// price existed show `visible_amount: null` rather than an invented figure.
pub async fn list_listing_bids(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(aggregate_id): Path<String>,
) -> Response {
    let listing: Result<Option<ListingRow>, sqlx::Error> = sqlx::query_as(&format!(
        "SELECT {LISTING_COLUMNS} FROM listings WHERE aggregate_id = $1"
    ))
    .bind(&aggregate_id)
    .fetch_optional(&state.pool)
    .await;
    let listing = match listing {
        Ok(Some(listing)) => listing,
        Ok(None) => return query_error(ErrorCode::NotFound, "The listing was not found."),
        Err(error) => return internal_error("listing", &error),
    };
    // A deleted auction's history stays auditable by the parties to it — the
    // seller and its bidders — and is gone for everyone else.
    if listing.is_deleted() && actor.0 != listing.seller_pubky {
        let bidder: Result<bool, sqlx::Error> = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM bids WHERE listing_aggregate_id = $1 AND bidder_pubky = $2)",
        )
        .bind(&aggregate_id)
        .bind(&actor.0)
        .fetch_one(&state.pool)
        .await;
        match bidder {
            Ok(true) => {}
            Ok(false) => return query_error(ErrorCode::NotFound, "The listing was not found."),
            Err(error) => return internal_error("listing bidder", &error),
        }
    }
    type BidHistoryRow = (i64, String, Option<i64>, String, i32, DateTime<Utc>);
    let rows: Result<Vec<BidHistoryRow>, sqlx::Error> = sqlx::query_as(
        "SELECT sequence, bidder_pubky, visible_amount_minor, currency, exponent, created_at \
         FROM bids WHERE listing_aggregate_id = $1 ORDER BY sequence",
    )
    .bind(&aggregate_id)
    .fetch_all(&state.pool)
    .await;
    match rows {
        Ok(rows) => {
            let bids: Vec<Value> = rows
                .into_iter()
                .map(
                    |(sequence, bidder_pubky, visible_amount_minor, currency, exponent, at)| {
                        json!({
                            "sequence": sequence,
                            "bidder_pubky": bidder_pubky,
                            "visible_amount": visible_amount_minor
                                .map(|amount| crate::model::money_json(amount, &currency, exponent)),
                            "created_at": crate::clock::format_timestamp(at),
                        })
                    },
                )
                .collect();
            let auction = match listing.auction.as_ref() {
                Some(value) => match AuctionState::from_value(value) {
                    Ok(auction) => auction.to_value(),
                    Err(_) => return internal_projection_error("bid history"),
                },
                None => Value::Null,
            };
            let body = json!({
                "bids": bids,
                "auction": auction,
                // Clients correct their countdown against the service
                // clock — the only clock auctions run on.
                "server_time": crate::clock::format_timestamp(state.clock.now()),
            });
            if crate::reserve_secrecy::ensure_reserve_free(&body).is_err() {
                return internal_projection_error("bid history");
            }
            (StatusCode::OK, Json(body)).into_response()
        }
        Err(error) => internal_error("bid history", &error),
    }
}

fn internal_projection_error(context: &str) -> Response {
    tracing::error!("{context} projection state is inconsistent");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({
            "ok": false,
            "error": { "code": "INTERNAL", "message": "The projection could not be read." },
        })),
    )
        .into_response()
}

/// `GET /v1/offers`: offers where the caller is buyer or seller, never
/// another user's.
pub async fn list_offers(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Query(query): Query<ListQuery>,
) -> Response {
    let Some(limit) = query.limit() else {
        return invalid_limit();
    };
    let offers: Result<Vec<OfferRow>, sqlx::Error> = sqlx::query_as(&format!(
        "SELECT {OFFER_COLUMNS} FROM offers WHERE buyer_pubky = $1 OR seller_pubky = $1 \
         ORDER BY created_at DESC, id DESC LIMIT $2"
    ))
    .bind(&actor.0)
    .bind(limit)
    .fetch_all(&state.pool)
    .await;
    match offers {
        Ok(offers) => {
            let now = state.clock.now();
            let views: Vec<Value> = offers.iter().map(|offer| offer.view(now)).collect();
            (StatusCode::OK, Json(json!({ "offers": views }))).into_response()
        }
        Err(error) => internal_error("offers", &error),
    }
}

/// Attaches the order's payment projection when it exists ("each with its
/// payment if present") and its reviews. `receipt_id` points at the durable
/// receipt served by `GET /v1/receipts/{id}`.
fn order_with_payment(
    order: &OrderRow,
    payment: Option<&PaymentRow>,
    reviews: &[&ReviewRow],
    actor: &str,
    single_order: bool,
) -> Value {
    let mut view = if single_order && actor == order.seller_pubky {
        order.seller_single_projection_for_actor_with_payment(
            actor,
            payment.map(|payment| payment.state.as_str()),
        )
    } else {
        order
            .projection_for_actor_with_payment(actor, payment.map(|payment| payment.state.as_str()))
    };
    if let Some(payment) = payment {
        let synthesize_legacy =
            order.paykit_total_sats.is_none() || matches!(payment.currency.as_str(), "SAT" | "BTC");
        view["payment"] =
            payment.projection_for_actor_with_legacy_merchandise(actor, synthesize_legacy);
    }
    view["reviews"] = ReviewRow::views_for(reviews.iter().copied(), actor);
    view
}

/// `GET /v1/orders`: orders where the caller is buyer or seller, each with
/// its payment projection.
pub async fn list_orders(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Query(query): Query<ListQuery>,
) -> Response {
    let Some(limit) = query.limit() else {
        return invalid_limit();
    };
    let orders: Vec<OrderRow> = match sqlx::query_as(&format!(
        "SELECT {ORDER_COLUMNS} FROM orders WHERE buyer_pubky = $1 OR seller_pubky = $1 \
         ORDER BY created_at DESC, id DESC LIMIT $2"
    ))
    .bind(&actor.0)
    .bind(limit)
    .fetch_all(&state.pool)
    .await
    {
        Ok(orders) => orders,
        Err(error) => return internal_error("orders", &error),
    };
    let order_ids: Vec<Uuid> = orders.iter().map(|order| order.id).collect();
    let payments: Vec<PaymentRow> = match sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE order_id = ANY($1)"
    ))
    .bind(&order_ids)
    .fetch_all(&state.pool)
    .await
    {
        Ok(payments) => payments,
        Err(error) => return internal_error("payments", &error),
    };
    let reviews: Vec<ReviewRow> = match sqlx::query_as(&format!(
        "SELECT {REVIEW_COLUMNS} FROM reviews WHERE order_id = ANY($1) ORDER BY created_at, id"
    ))
    .bind(&order_ids)
    .fetch_all(&state.pool)
    .await
    {
        Ok(reviews) => reviews,
        Err(error) => return internal_error("reviews", &error),
    };
    let mut views: Vec<Value> = orders
        .iter()
        .map(|order| {
            let payment = payments.iter().find(|payment| payment.order_id == order.id);
            let order_reviews: Vec<&ReviewRow> = reviews
                .iter()
                .filter(|review| review.order_id == order.id)
                .collect();
            order_with_payment(order, payment, &order_reviews, &actor.0, false)
        })
        .collect();
    if let Err(error) = attach_pickup_terms_flags(&state.pool, &orders, &mut views).await {
        return internal_error("pickup terms flags", &error);
    }
    if let Err(error) =
        crate::refund_destination::attach_to_views(&state.pool, &orders, &mut views).await
    {
        return internal_error("refund destinations", &error);
    }
    (StatusCode::OK, Json(json!({ "orders": views }))).into_response()
}

/// Stamps the "meeting point updated since you ordered" flag (§A3) onto
/// order views: true when the current details version exceeds a line's
/// `version_at_payment` or the details were cleared. The reveal itself
/// keeps serving the pinned snapshot. Shipped orders and unpaid orders
/// always read false.
async fn attach_pickup_terms_flags(
    pool: &sqlx::PgPool,
    orders: &[OrderRow],
    views: &mut [Value],
) -> Result<(), sqlx::Error> {
    let flags = crate::handlers::pickup::pickup_terms_changed_flags(pool, orders).await?;
    for view in views {
        let changed = view["id"]
            .as_str()
            .and_then(|id| Uuid::parse_str(id).ok())
            .and_then(|id| flags.get(&id).copied())
            .unwrap_or(false);
        view["pickup_terms_changed"] = json!(changed);
    }
    Ok(())
}

/// `GET /v1/orders/{id}`: a single order with its payment projection.
/// Participants only; absent and foreign orders are both 404.
pub async fn get_order(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<Uuid>,
) -> Response {
    let order: Result<Option<OrderRow>, sqlx::Error> = sqlx::query_as(&format!(
        "SELECT {ORDER_COLUMNS} FROM orders \
         WHERE id = $1 AND (buyer_pubky = $2 OR seller_pubky = $2)"
    ))
    .bind(id)
    .bind(&actor.0)
    .fetch_optional(&state.pool)
    .await;
    let order = match order {
        Ok(Some(order)) => order,
        Ok(None) => return query_error(ErrorCode::NotFound, "The order was not found."),
        Err(error) => return internal_error("order", &error),
    };
    let payment: Result<Option<PaymentRow>, sqlx::Error> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE order_id = $1"
    ))
    .bind(order.id)
    .fetch_optional(&state.pool)
    .await;
    let payment = match payment {
        Ok(payment) => payment,
        Err(error) => return internal_error("payment", &error),
    };
    let reviews: Result<Vec<ReviewRow>, sqlx::Error> = sqlx::query_as(&format!(
        "SELECT {REVIEW_COLUMNS} FROM reviews WHERE order_id = $1 ORDER BY created_at, id"
    ))
    .bind(order.id)
    .fetch_all(&state.pool)
    .await;
    match reviews {
        Ok(reviews) => {
            let order_reviews: Vec<&ReviewRow> = reviews.iter().collect();
            let mut view =
                order_with_payment(&order, payment.as_ref(), &order_reviews, &actor.0, true);
            let orders = [order];
            let mut views = [view];
            if let Err(error) = attach_pickup_terms_flags(&state.pool, &orders, &mut views).await {
                return internal_error("pickup terms flags", &error);
            }
            if let Err(error) =
                crate::refund_destination::attach_to_views(&state.pool, &orders, &mut views).await
            {
                return internal_error("refund destinations", &error);
            }
            view = views.into_iter().next().expect("one view");
            (StatusCode::OK, Json(view)).into_response()
        }
        Err(error) => internal_error("reviews", &error),
    }
}

/// `GET /v1/receipts/{id}`: a single receipt, readable only by its issuer
/// (the seller) and recipient (the buyer); absent and foreign receipts are
/// both 404.
pub async fn get_receipt(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<Uuid>,
) -> Response {
    let receipt: Result<Option<ReceiptRow>, sqlx::Error> = sqlx::query_as(&format!(
        "SELECT {RECEIPT_COLUMNS} FROM receipts \
         WHERE id = $1 AND (issuer_pubky = $2 OR recipient_pubky = $2)"
    ))
    .bind(id)
    .bind(&actor.0)
    .fetch_optional(&state.pool)
    .await;
    match receipt {
        Ok(Some(receipt)) => {
            let paykit_total_sats: Result<Option<i64>, sqlx::Error> =
                sqlx::query_scalar("SELECT paykit_total_sats FROM orders WHERE id = $1")
                    .bind(receipt.order_id)
                    .fetch_one(&state.pool)
                    .await;
            match paykit_total_sats {
                Ok(paykit_total_sats) => {
                    let synthesize_legacy = paykit_total_sats.is_none()
                        || matches!(receipt.currency.as_str(), "SAT" | "BTC");
                    (
                        StatusCode::OK,
                        Json(receipt.view_with_legacy_merchandise(synthesize_legacy)),
                    )
                        .into_response()
                }
                Err(error) => internal_error("receipt order", &error),
            }
        }
        Ok(None) => query_error(ErrorCode::NotFound, "The receipt was not found."),
        Err(error) => internal_error("receipt", &error),
    }
}

/// One row loaded for receipt attestation issuance: the receipt's identity
/// and stored creation instant plus its order's participants and totals —
/// every input the claims derive from.
type ReceiptAttestationRow = (
    Uuid,
    Uuid,
    DateTime<Utc>,
    String,
    String,
    i64,
    String,
    i32,
    Option<i64>,
    Option<String>,
    Option<i32>,
    i64,
    String,
    i32,
);

/// `GET /v1/receipts/{id}/attestation`: a compact JWS signed by the
/// attestor, attesting the receipt's facts (participants, order and receipt
/// ids, totals, `paid_at`) so the portable receipt document a buyer or
/// seller publishes on their own homeserver stays verifiable after this
/// operator disappears ("credible exit for orders"). Readable by exactly
/// the order's buyer and seller; absent and foreign receipts are both 404,
/// exactly like `GET /v1/receipts/{id}`.
///
/// Every claim derives from stored rows (the receipt's creation instant,
/// the order's totals) — never from the current time — so the JWS is
/// deterministic: repeated calls return the byte-identical token and
/// nothing is stored. Without a configured attestor the fetch is 404, the
/// same observable outcome the review-attestation re-fetch has on an
/// attestor-less deployment.
pub async fn get_receipt_attestation(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<Uuid>,
) -> Response {
    let row: Result<Option<ReceiptAttestationRow>, sqlx::Error> = sqlx::query_as(
        "SELECT r.id, r.order_id, r.issued_at, o.buyer_pubky, o.seller_pubky, \
         r.total_minor, r.currency, r.exponent, r.merchandise_total_minor, \
         r.merchandise_currency, r.merchandise_exponent, \
         o.total_minor, o.currency, o.exponent \
         FROM receipts r JOIN orders o ON o.id = r.order_id \
         WHERE r.id = $1 AND (o.buyer_pubky = $2 OR o.seller_pubky = $2)",
    )
    .bind(id)
    .bind(&actor.0)
    .fetch_optional(&state.pool)
    .await;
    let (
        receipt_id,
        order_id,
        issued_at,
        buyer,
        seller,
        total_minor,
        currency,
        exponent,
        merchandise_total_minor,
        merchandise_currency,
        merchandise_exponent,
        order_total_minor,
        order_currency,
        order_exponent,
    ) = match row {
        Ok(Some(row)) => row,
        Ok(None) => return query_error(ErrorCode::NotFound, "The receipt was not found."),
        Err(error) => return internal_error("receipt attestation", &error),
    };
    let Some(attestor) = state.attestor.as_ref() else {
        return query_error(
            ErrorCode::NotFound,
            "The receipt attestation was not found.",
        );
    };
    let issued = if let (
        Some(merchandise_total_minor),
        Some(merchandise_currency),
        Some(merchandise_exponent),
    ) = (
        merchandise_total_minor,
        merchandise_currency.as_deref(),
        merchandise_exponent,
    ) {
        attestor.issue_receipt_attestation_v2(
            order_id,
            receipt_id,
            &buyer,
            &seller,
            crate::model::money_json(total_minor, &currency, exponent),
            crate::model::money_json(
                merchandise_total_minor,
                merchandise_currency,
                merchandise_exponent,
            ),
            issued_at,
        )
    } else {
        attestor.issue_receipt_attestation(
            order_id,
            receipt_id,
            &buyer,
            &seller,
            order_total_minor,
            &order_currency,
            i64::from(order_exponent),
            issued_at,
        )
    };
    (
        StatusCode::OK,
        Json(json!({
            "receipt_attestation": { "jws": issued.jws, "claims": issued.claims },
        })),
    )
        .into_response()
}

/// One row loaded for drop edition attestation issuance: the receipt's
/// identity and stored creation instant, the order's participants and
/// edition, and the drop's aggregate id and total — every input the claims
/// derive from. The `drops` join means only drop-stamped orders match.
type EditionAttestationRow = (Uuid, DateTime<Utc>, String, String, i32, String, i64);

/// `GET /v1/receipts/{id}/edition-attestation`: a compact JWS signed by the
/// attestor, attesting which numbered edition of a drop this paid order
/// received (`edition` of `of`). Mirrors `GET /v1/receipts/{id}/attestation`
/// exactly: readable by the order's buyer and seller only, and every claim
/// derives from stored rows (the receipt's creation instant, the order's
/// edition, the drop's total) — never from the current time — so the JWS is
/// deterministic and nothing is stored.
///
/// Absent receipts, foreign receipts, non-drop orders (no
/// `drop_aggregate_id`/`edition`), and attestor-less deployments are all
/// 404 with the same body as `GET /v1/receipts/{id}`, indistinguishably.
pub async fn get_edition_attestation(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<Uuid>,
) -> Response {
    let row: Result<Option<EditionAttestationRow>, sqlx::Error> = sqlx::query_as(
        "SELECT r.id, r.issued_at, o.buyer_pubky, o.seller_pubky, o.edition, \
         o.drop_aggregate_id, d.total_quantity \
         FROM receipts r \
         JOIN orders o ON o.id = r.order_id \
         JOIN drops d ON d.aggregate_id = o.drop_aggregate_id \
         WHERE r.id = $1 AND (o.buyer_pubky = $2 OR o.seller_pubky = $2) \
           AND o.edition IS NOT NULL",
    )
    .bind(id)
    .bind(&actor.0)
    .fetch_optional(&state.pool)
    .await;
    let (receipt_id, issued_at, buyer, seller, edition, drop_aggregate_id, total_quantity) =
        match row {
            Ok(Some(row)) => row,
            Ok(None) => return query_error(ErrorCode::NotFound, "The receipt was not found."),
            Err(error) => return internal_error("edition attestation", &error),
        };
    let Some(attestor) = state.attestor.as_ref() else {
        return query_error(ErrorCode::NotFound, "The receipt was not found.");
    };
    // The claim carries the DROP ID (the seller's record identifier), parsed
    // from the aggregate id's `drop:{seller}_{drop_id}` shape; the seller in
    // that shape is the drop owner, which is the order's seller.
    let drop_id = drop_aggregate_id
        .strip_prefix(&format!("drop:{seller}_"))
        .expect("drop aggregate ids have the drop:{seller}_{drop_id} shape");
    let issued = attestor.issue_drop_edition_attestation(
        receipt_id,
        &buyer,
        &seller,
        drop_id,
        i64::from(edition),
        total_quantity,
        issued_at,
    );
    (
        StatusCode::OK,
        Json(json!({
            "edition_attestation": { "jws": issued.jws, "claims": issued.claims },
        })),
    )
        .into_response()
}

/// The banded remaining-stock disclosure for `stock_display = 'bands'`:
/// `last_few` at or below 5% of the total (with a minimum threshold of one
/// unit, so small drops still reach the band), `low` at or below 25%, and
/// `plenty` above that. Exact integer comparisons — no floating point.
fn remaining_band(remaining: i64, total: i64) -> &'static str {
    if remaining <= (total / 20).max(1) {
        "last_few"
    } else if remaining * 4 <= total {
        "low"
    } else {
        "plenty"
    }
}

/// `GET /v0/drops/{seller_pubky}/{drop_id}`: the public drop projection —
/// no session, like the public seller payment-config route. Stock-display
/// redaction is applied SERVER-side: `exact` exposes `remaining`, `bands`
/// exposes only `remaining_band` ([`remaining_band`]), `hidden` exposes
/// neither — an exact count never leaves the service under bands/hidden.
///
/// The read takes no row lock unless a scheduled transition is due
/// ([`read_public_drop`]), so a public read never shows `announced` after
/// `starts_at`. `server_time` is the service clock now, in the canonical wire
/// timestamp format — clients correct their countdowns from it instead of
/// trusting local clocks.
///
/// A `200` carries [`PUBLIC_DROP_CACHE_CONTROL`]; a `404` or `500` carries
/// `no-store`, so a client that syncs the drop after a miss sees it on the
/// next read.
pub async fn get_public_drop(
    State(state): State<AppState>,
    Path((seller_pubky, drop_id)): Path<(String, String)>,
) -> Response {
    let (drop, now) = match read_public_drop(&state, &seller_pubky, &drop_id).await {
        Ok(Some(read)) => read,
        Ok(None) => {
            return with_cache_control(
                query_error(ErrorCode::NotFound, "The drop was not found."),
                "no-store",
            )
        }
        Err(error) => return with_cache_control(internal_error("public drop", &error), "no-store"),
    };

    let (remaining, band) = match drop.stock_display.as_str() {
        "exact" => (json!(drop.remaining_quantity), Value::Null),
        "bands" => (
            Value::Null,
            json!(remaining_band(drop.remaining_quantity, drop.total_quantity)),
        ),
        _ => (Value::Null, Value::Null),
    };
    let response = (
        StatusCode::OK,
        Json(json!({
            "drop": {
                "seller_pubky": drop.seller_pubky,
                "drop_id": drop.drop_id,
                "aggregate_id": drop.aggregate_id,
                "state": drop.state,
                "format": drop.format,
                "starts_at": format_timestamp(drop.starts_at),
                "ends_at": drop.ends_at.map(format_timestamp),
                "stock_display": drop.stock_display,
                "total_quantity": drop.total_quantity,
                "per_buyer_limit": drop.per_buyer_limit,
                "remaining": remaining,
                "remaining_band": band,
                "revision": drop.revision,
                "server_time": format_timestamp(now),
            },
        })),
    )
        .into_response();
    with_cache_control(response, PUBLIC_DROP_CACHE_CONTROL)
}

/// One second: a cached copy skews a client countdown by up to `max-age`
/// (`server_time`), and the Shop polls every 2 s around `starts_at`.
const PUBLIC_DROP_CACHE_CONTROL: &str = "public, max-age=1";

/// Reads the public drop without a row lock, so steady-state reads do not
/// queue behind checkout on the same drop. Only when a scheduled transition
/// is due (announced past `starts_at`, or live past `ends_at`) does it re-read
/// the row `FOR UPDATE` and apply the transition from that locked row, so a
/// read that races the sweep or another read finds it already applied and
/// writes nothing. It reads the clock once the unlocked read has its pool
/// connection and row, and the locked path reads it again once the lock is
/// granted; each returns its instant with the row as the server time. Lock
/// order: the drop row, then (inside the transition) its `drop_listings`
/// bindings.
async fn read_public_drop(
    state: &AppState,
    seller_pubky: &str,
    drop_id: &str,
) -> Result<Option<(DropRow, DateTime<Utc>)>, sqlx::Error> {
    let drop: Option<DropRow> = sqlx::query_as(&format!(
        "SELECT {DROP_COLUMNS} FROM drops WHERE seller_pubky = $1 AND drop_id = $2"
    ))
    .bind(seller_pubky)
    .bind(drop_id)
    .fetch_optional(&state.pool)
    .await?;
    let now = state.clock.now();
    let Some(drop) = drop else {
        return Ok(None);
    };
    if !crate::handlers::drops::transition_due(&drop, now) {
        return Ok(Some((drop, now)));
    }

    let mut tx = state.pool.begin().await?;
    let Some(locked) =
        crate::handlers::drops::fetch_drop_for_update(&mut tx, &drop.aggregate_id).await?
    else {
        return Ok(None);
    };
    let now = state.clock.now();
    let drop = crate::handlers::drops::apply_time_transitions(&mut tx, locked, Uuid::new_v4(), now)
        .await?;
    tx.commit().await?;
    Ok(Some((drop, now)))
}

fn with_cache_control(mut response: Response, value: &'static str) -> Response {
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static(value),
    );
    response
}

/// `GET /v0/listings/{seller_pubky}/{listing_id}/availability`: public, no
/// bearer. Answers only the listing's stock state (`available`, `reserved` or
/// `sold`) and the server time, so a viewer without a session can still see
/// that another buyer holds the item. It carries no quantity, buyer, order or
/// hold deadline. A listing that is unknown or tombstoned is 404. A per-client
/// token bucket answers 429 with `Retry-After`.
pub async fn get_public_listing_availability(
    State(state): State<AppState>,
    Path((seller_pubky, listing_id)): Path<(String, String)>,
    request: axum::extract::Request,
) -> Response {
    let peer = request
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|axum::extract::ConnectInfo(address)| address.ip());
    let now = state.clock.now();
    if let Err(retry_after) = state
        .listing_availability
        .admit(request.headers(), peer, now)
    {
        let mut response = (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({
                "ok": false,
                "error": { "code": "rate_limited", "message": "The request rate limit was exceeded." },
            })),
        )
            .into_response();
        response.headers_mut().insert(
            axum::http::header::RETRY_AFTER,
            axum::http::HeaderValue::from_str(&retry_after.to_string())
                .expect("retry-after is a safe integer"),
        );
        response.headers_mut().insert(
            axum::http::header::CACHE_CONTROL,
            axum::http::HeaderValue::from_static("no-store"),
        );
        return response;
    }
    type AvailabilityRow = (String, String, Option<Value>, bool);
    let row: Result<Option<AvailabilityRow>, sqlx::Error> = sqlx::query_as(
        "SELECT aggregate_id, state, variant_availability, made_to_order FROM listings \
         WHERE seller_pubky = $1 AND listing_id = $2 AND deleted_at IS NULL",
    )
    .bind(&seller_pubky)
    .bind(&listing_id)
    .fetch_optional(&state.pool)
    .await;
    match row {
        Ok(Some((aggregate_id, listing_state, variant_availability, made_to_order))) => {
            let mut body = json!({
                "aggregate_id": aggregate_id,
                "state": listing_state,
                "server_time": format_timestamp(now),
            });
            // Made to order: the listing never sells out, so a reader must
            // not take a stock count of zero in its record as sold out.
            if made_to_order {
                body["made_to_order"] = json!(true);
            }
            // A listing that tracks stock per variant says which variants
            // are sold out, never how many units are left.
            if let Some(Value::Array(variants)) = variant_availability {
                body["variants"] = Value::Array(
                    variants
                        .iter()
                        .map(|variant| {
                            let mut entry = json!({
                                "variant_id": variant["variant_id"],
                                "sold_out": variant["sold_out"],
                            });
                            if variant["made_to_order"] == json!(true) {
                                entry["made_to_order"] = json!(true);
                            }
                            entry
                        })
                        .collect(),
                );
            }
            let mut response = (StatusCode::OK, Json(body)).into_response();
            response.headers_mut().insert(
                axum::http::header::CACHE_CONTROL,
                axum::http::HeaderValue::from_static(
                    crate::listing_availability::CACHE_CONTROL_VALUE,
                ),
            );
            response
        }
        Ok(None) => {
            let mut response = query_error(ErrorCode::NotFound, "The listing was not found.");
            response.headers_mut().insert(
                axum::http::header::CACHE_CONTROL,
                axum::http::HeaderValue::from_static("no-store"),
            );
            response
        }
        Err(error) => {
            let mut response = internal_error("listing availability", &error);
            response.headers_mut().insert(
                axum::http::header::CACHE_CONTROL,
                axum::http::HeaderValue::from_static("no-store"),
            );
            response
        }
    }
}

/// `GET /v1/drops/{aggregate_id}`: the seller's own drop projection — the
/// full facts (exact remaining, paid count, distinct buyer count, schedule,
/// caps, listing ids, revision) plus `server_time`. Scoped to exactly the
/// seller: absent and foreign drops are both 404, like the other
/// single-object endpoints, so the read does not reveal whether an
/// aggregate exists.
pub async fn get_drop(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(aggregate_id): Path<String>,
) -> Response {
    let drop: Result<Option<DropRow>, sqlx::Error> = sqlx::query_as(&format!(
        "SELECT {DROP_COLUMNS} FROM drops WHERE aggregate_id = $1 AND seller_pubky = $2"
    ))
    .bind(&aggregate_id)
    .bind(&actor.0)
    .fetch_optional(&state.pool)
    .await;
    let drop = match drop {
        Ok(Some(drop)) => drop,
        Ok(None) => return query_error(ErrorCode::NotFound, "The drop was not found."),
        Err(error) => return internal_error("drop", &error),
    };
    // Buyers currently accounted at least one held or paid unit; a buyer
    // whose holds all lapsed no longer counts.
    let buyer_count: Result<(i64,), sqlx::Error> = sqlx::query_as(
        "SELECT COUNT(*) FROM drop_purchases WHERE drop_aggregate_id = $1 AND quantity > 0",
    )
    .bind(&aggregate_id)
    .fetch_one(&state.pool)
    .await;
    let (buyer_count,) = match buyer_count {
        Ok(count) => count,
        Err(error) => return internal_error("drop buyers", &error),
    };
    let mut view = drop.view();
    view["buyer_count"] = json!(buyer_count);
    view["server_time"] = json!(format_timestamp(state.clock.now()));
    (StatusCode::OK, Json(json!({ "drop": view }))).into_response()
}

/// `GET /v1/drops/{aggregate_id}/me`: the buyer ready-check — any
/// authenticated user reads their own per-drop counters: units currently
/// held or paid (`purchased`), the drop's per-buyer limit, and the
/// allowance left. Zeros purchased when the buyer has no counter row.
pub async fn get_drop_ready_check(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(aggregate_id): Path<String>,
) -> Response {
    let row: Result<Option<(i64, i64)>, sqlx::Error> = sqlx::query_as(
        "SELECT d.per_buyer_limit, COALESCE(p.quantity, 0)::BIGINT FROM drops d \
         LEFT JOIN drop_purchases p \
           ON p.drop_aggregate_id = d.aggregate_id AND p.buyer_pubky = $2 \
         WHERE d.aggregate_id = $1",
    )
    .bind(&aggregate_id)
    .bind(&actor.0)
    .fetch_optional(&state.pool)
    .await;
    match row {
        Ok(Some((per_buyer_limit, purchased))) => (
            StatusCode::OK,
            Json(json!({
                "purchased": purchased,
                "per_buyer_limit": per_buyer_limit,
                "remaining_allowance": per_buyer_limit - purchased,
            })),
        )
            .into_response(),
        Ok(None) => query_error(ErrorCode::NotFound, "The drop was not found."),
        Err(error) => internal_error("drop ready-check", &error),
    }
}

/// `GET /v1/payments/{id}`: a single payment projection, participants only;
/// absent and foreign payments are both 404.
pub async fn get_payment(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<Uuid>,
) -> Response {
    let payment: Result<Option<PaymentRow>, sqlx::Error> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments \
         WHERE id = $1 AND (buyer_pubky = $2 OR seller_pubky = $2)"
    ))
    .bind(id)
    .bind(&actor.0)
    .fetch_optional(&state.pool)
    .await;
    match payment {
        Ok(Some(payment)) => {
            (StatusCode::OK, Json(payment.projection_for_actor(&actor.0))).into_response()
        }
        Ok(None) => query_error(ErrorCode::NotFound, "The payment was not found."),
        Err(error) => internal_error("payment", &error),
    }
}

/// `GET /v1/notifications`: notifications delivered to the caller, never
/// another recipient's.
pub async fn list_notifications(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Query(query): Query<ListQuery>,
) -> Response {
    let Some(limit) = query.limit() else {
        return invalid_limit();
    };
    let notifications: Result<Vec<NotificationRow>, sqlx::Error> = sqlx::query_as(&format!(
        "SELECT {NOTIFICATION_COLUMNS} FROM notifications n WHERE n.recipient_pubky = $1 \
         ORDER BY n.created_at DESC, n.id DESC LIMIT $2"
    ))
    .bind(&actor.0)
    .bind(limit)
    .fetch_all(&state.pool)
    .await;
    let notifications = match notifications {
        Ok(notifications) => notifications,
        Err(error) => return internal_error("notifications", &error),
    };
    let decision_ids: Vec<Uuid> = notifications
        .iter()
        .filter(|row| row.notification_type == moderation_decisions::NOTIFICATION_TYPE)
        .filter_map(|row| moderation_decisions::decision_id(&row.aggregate_id))
        .collect();
    let decisions =
        match moderation_decisions::views_for_recipient(&state.pool, &actor.0, &decision_ids).await
        {
            Ok(decisions) => decisions,
            Err(error) => return internal_error("notifications", &error),
        };
    let views: Vec<Value> = notifications
        .iter()
        .map(|row| {
            let mut view = row.view();
            // The statement of reasons on a `moderation_decision`
            // notification; null on every other type.
            view["moderation_decision"] = moderation_decisions::decision_id(&row.aggregate_id)
                .filter(|_| row.notification_type == moderation_decisions::NOTIFICATION_TYPE)
                .and_then(|id| decisions.get(&id).cloned())
                .unwrap_or(Value::Null);
            view
        })
        .collect();
    (StatusCode::OK, Json(json!({ "notifications": views }))).into_response()
}
