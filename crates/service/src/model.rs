use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use chrono::{DateTime, Utc};
use marketplace_domain::Money;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::FromRow;
use uuid::Uuid;

use crate::clock::format_timestamp;

/// Serde adapter for the canonical wire timestamp format (RFC 3339 with
/// milliseconds and `Z`), used inside the auction JSONB document.
mod ts_millis {
    use chrono::{DateTime, Utc};
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(
        value: &DateTime<Utc>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&crate::clock::format_timestamp(*value))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<DateTime<Utc>, D::Error> {
        let raw = String::deserialize(deserializer)?;
        raw.parse().map_err(serde::de::Error::custom)
    }
}

/// The auction sub-document stored in `listings.auction` (JSONB), matching
/// the prototype engine's listing aggregate shape.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuctionState {
    #[serde(with = "ts_millis")]
    pub starts_at: DateTime<Utc>,
    #[serde(with = "ts_millis")]
    pub ends_at: DateTime<Utc>,
    pub minimum_increment: Money,
    pub anti_sniping_window_seconds: i64,
    pub anti_sniping_extension_seconds: i64,
    pub status: String,
    pub current_price: Money,
    pub leader_pubky: Option<String>,
    pub bid_count: i64,
}

impl AuctionState {
    pub fn from_value(value: &Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value.clone())
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("auction state serializes infallibly")
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct ListingRow {
    pub aggregate_id: String,
    pub seller_pubky: String,
    pub listing_id: String,
    pub title: String,
    pub listing_revision: i64,
    pub content_hash: String,
    pub server_revision: i64,
    pub state: String,
    pub total_quantity: i64,
    pub available_quantity: i64,
    pub reserved_quantity: i64,
    pub sold_quantity: i64,
    pub unit_price_amount_minor: i64,
    pub unit_price_currency: String,
    pub unit_price_exponent: i32,
    /// Flat seller-signed shipping per order line, in the listing currency's
    /// minor units (0 = free / not configured).
    pub shipping_minor: i64,
    pub sale_format: String,
    pub auction: Option<Value>,
    /// The fulfillment methods the owner-signed listing record publishes
    /// (`fulfillmentMethods`, §A1): any of `shipping`/`pickup`, at least one.
    /// Public catalog data, like the rest of the listing view.
    pub fulfillment_methods: Vec<String>,
    /// Seller-authored Locks metadata. It is retained for checkout authority
    /// but deliberately omitted from the public listing projection.
    pub digital_lock_policy_uri: Option<String>,
    pub digital_lock_criterion_id: Option<String>,
    pub updated_at: DateTime<Utc>,
    /// The current digital deliverable's public description: its kind, and
    /// for a file its content type and size. NULL without a current
    /// deliverable. Written only by `digital_delivery.set` / `.clear`.
    pub digital_delivery_kind: Option<String>,
    pub digital_delivery_content_type: Option<String>,
    pub digital_delivery_size_bytes: Option<i64>,
    /// Set when the seller's homeserver confirmed the record's deletion. The
    /// row stays for past orders; nothing new may commit against it.
    pub deleted_at: Option<DateTime<Utc>>,
    /// The homeserver event cursor of the confirming `DEL`.
    pub deleted_event_cursor: Option<String>,
    /// Set when a record re-created at the same id revived a tombstoned row.
    /// Offers, awards, and unpaid orders created earlier belong to the
    /// deleted listing and cannot take stock from the revived one.
    pub recreated_at: Option<DateTime<Utc>>,
    /// Per-variant availability (`[{variant_id, available_quantity,
    /// sold_out}]`, offered variants only) for a listing that tracks stock
    /// per variant; NULL for a listing that sells one variant. Maintained by
    /// the variant-inventory trigger (migration 0070), never written here.
    pub variant_availability: Option<Value>,
    /// True while an enabled variant row is made to order (migration 0073):
    /// the listing sells without a stock count there. Maintained by the same
    /// trigger.
    pub made_to_order: bool,
    /// The enabled variants that sell at their own price
    /// (`[{variant_id, unit_price}]`, migration 0075), or NULL when every
    /// variant sells at `unit_price`. Written with the registration that
    /// carries the record's `priceOverride`s and read, under the listing row
    /// lock, by the checkout that charges them.
    pub variant_prices: Option<Value>,
    /// The seller's shipping profile the listing record references
    /// (migration 0095). The profile record itself is read from the seller's
    /// homeserver and pinned by SHA-256 when an order is priced.
    pub shipping_profile_id: Option<String>,
    /// Zones the record carries itself, priced in the listing's asset
    /// (migration 0095). Never set together with `shipping_profile_id`.
    pub shipping_zones: Option<Value>,
}

#[derive(Debug, Clone, FromRow)]
pub struct AuctionReserveRow {
    pub listing_aggregate_id: String,
    pub listing_revision: i64,
    pub record_revision: i64,
    pub reserve_amount_minor: Option<i64>,
    pub reserve_currency: Option<String>,
    pub reserve_exponent: Option<i32>,
    pub last_command_id: Uuid,
    pub updated_at: DateTime<Utc>,
}

impl AuctionReserveRow {
    pub fn reserve_price(&self) -> Option<Money> {
        match (
            self.reserve_amount_minor,
            self.reserve_currency.as_ref(),
            self.reserve_exponent,
        ) {
            (Some(amount_minor), Some(currency), Some(exponent)) => Some(Money {
                amount_minor,
                currency: currency.clone(),
                exponent,
            }),
            (None, None, None) => None,
            _ => unreachable!("database reserve Money presence constraint was bypassed"),
        }
    }

    fn reserve_met(&self, auction: &AuctionState) -> Result<bool, ListingProjectionError> {
        let Some(_leader) = auction.leader_pubky.as_ref() else {
            return Ok(false);
        };
        let Some(reserve) = self.reserve_price() else {
            return Ok(true);
        };
        if !reserve.same_asset(&auction.current_price) {
            return Err(ListingProjectionError);
        }
        Ok(auction.current_price.amount_minor >= reserve.amount_minor)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ListingProjectionError;

impl std::fmt::Display for ListingProjectionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("stored auction projection state is inconsistent")
    }
}

impl std::error::Error for ListingProjectionError {}

impl ListingRow {
    pub fn is_deleted(&self) -> bool {
        self.deleted_at.is_some()
    }

    /// The price of one unit of `variant_id`: the variant's own price when the
    /// registration carried one, the listing's `unit_price` otherwise (no
    /// variant named, an unpriced one, or a listing with no variant prices).
    pub fn unit_price_amount_minor_for(&self, variant_id: Option<&str>) -> i64 {
        variant_id
            .and_then(|variant_id| {
                self.variant_prices
                    .as_ref()?
                    .as_array()?
                    .iter()
                    .find(|entry| entry["variant_id"].as_str() == Some(variant_id))
                    .and_then(|entry| entry["unit_price"]["amount_minor"].as_i64())
            })
            .unwrap_or(self.unit_price_amount_minor)
    }

    /// Whether an offer, award, or order created at `created_at` may still
    /// take stock from this listing: never after a deletion, and not across
    /// a revival.
    pub fn accepts_commitment_created_at(&self, created_at: DateTime<Utc>) -> bool {
        !self.is_deleted()
            && self
                .recreated_at
                .is_none_or(|recreated_at| created_at >= recreated_at)
    }

    /// The `listing.sync` result for a tombstoned listing. It carries no
    /// stock, price, or record data: the listing is gone for everyone who
    /// is not a party to one of its past orders.
    pub fn deleted_projection(&self) -> Value {
        json!({
            "aggregate_id": self.aggregate_id,
            "seller_pubky": self.seller_pubky,
            "listing_id": self.listing_id,
            "server_revision": self.server_revision,
            "deleted_at": self.deleted_at.map(format_timestamp),
        })
    }

    pub fn unit_price_json(&self) -> Value {
        money_json(
            self.unit_price_amount_minor,
            &self.unit_price_currency,
            self.unit_price_exponent,
        )
    }

    /// `{ kind, content_type?, size_bytes? }`, or null (digital delivery
    /// design §7). Never carries the deliverable id, key, link or text.
    pub fn digital_delivery_projection(&self) -> Value {
        let Some(kind) = &self.digital_delivery_kind else {
            return Value::Null;
        };
        let mut projection = json!({ "kind": kind });
        if let Some(content_type) = &self.digital_delivery_content_type {
            projection["content_type"] = json!(content_type);
        }
        if let Some(size_bytes) = self.digital_delivery_size_bytes {
            projection["size_bytes"] = json!(size_bytes);
        }
        projection
    }

    pub fn public_projection(&self) -> Result<Value, ListingProjectionError> {
        let auction = match self.auction.as_ref() {
            Some(value) => AuctionState::from_value(value)
                .map_err(|_| ListingProjectionError)?
                .to_value(),
            None => Value::Null,
        };
        let projection = json!({
            "aggregate_id": self.aggregate_id,
            "seller_pubky": self.seller_pubky,
            "listing_id": self.listing_id,
            "title": self.title,
            "listing_revision": self.listing_revision,
            "content_hash": self.content_hash,
            "server_revision": self.server_revision,
            "state": self.state,
            "total_quantity": self.total_quantity,
            "available_quantity": self.available_quantity,
            "reserved_quantity": self.reserved_quantity,
            "sold_quantity": self.sold_quantity,
            "unit_price": self.unit_price_json(),
            "shipping": money_json(
                self.shipping_minor,
                &self.unit_price_currency,
                self.unit_price_exponent,
            ),
            "sale_format": self.sale_format,
            "auction": auction,
            "fulfillment_methods": self.fulfillment_methods,
            "digital_delivery": self.digital_delivery_projection(),
            "updated_at": format_timestamp(self.updated_at),
        });
        let mut projection = projection;
        if self.made_to_order {
            projection["made_to_order"] = json!(true);
        }
        if let Some(variants) = &self.variant_availability {
            projection["variants"] = variants.clone();
        }
        if let Some(prices) = &self.variant_prices {
            projection["variant_prices"] = prices.clone();
        }
        if let Some(profile_id) = &self.shipping_profile_id {
            projection["shipping_profile_id"] = json!(profile_id);
        }
        if let Some(zones) = &self.shipping_zones {
            projection["shipping_zones"] = zones.clone();
        }
        crate::reserve_secrecy::ensure_reserve_free(&projection)
            .map_err(|_| ListingProjectionError)?;
        Ok(projection)
    }

    /// The sole actor-aware listing serializer. `viewer_bid` must already be
    /// scoped to `actor` by the caller. Seller reserve fields are added only
    /// after the reserve-free base projection has passed the raw guard.
    pub fn projection_for_actor_with_auction(
        &self,
        actor: &str,
        reserve: Option<&AuctionReserveRow>,
        viewer_bid: Option<Value>,
    ) -> Result<Value, ListingProjectionError> {
        let mut projection = self.public_projection()?;
        if let Some(viewer_bid) = viewer_bid {
            projection["viewer_bid"] = viewer_bid;
        }
        if self.sale_format == "auction" && actor == self.seller_pubky {
            let reserve = reserve.ok_or(ListingProjectionError)?;
            if reserve.listing_aggregate_id != self.aggregate_id
                || reserve.listing_revision != self.listing_revision
            {
                return Err(ListingProjectionError);
            }
            let auction = self
                .auction
                .as_ref()
                .ok_or(ListingProjectionError)
                .and_then(|value| {
                    AuctionState::from_value(value).map_err(|_| ListingProjectionError)
                })?;
            if auction.current_price.currency != self.unit_price_currency
                || auction.current_price.exponent != self.unit_price_exponent
                || auction.minimum_increment.currency != self.unit_price_currency
                || auction.minimum_increment.exponent != self.unit_price_exponent
            {
                return Err(ListingProjectionError);
            }
            projection["reserve_price"] = reserve
                .reserve_price()
                .map(|money| money_json(money.amount_minor, &money.currency, money.exponent))
                .unwrap_or(Value::Null);
            projection["reserve_met"] = Value::Bool(reserve.reserve_met(&auction)?);
            projection["reserve_record_revision"] = json!(reserve.record_revision);
            projection["last_reserve_command_id"] = json!(reserve.last_command_id);
        } else {
            crate::reserve_secrecy::ensure_reserve_free(&projection)
                .map_err(|_| ListingProjectionError)?;
        }
        Ok(projection)
    }
}

/// A drop aggregate (ADR-0026): one timed, limited release synced from the
/// seller-signed homeserver record. `record_revision` tracks the record for
/// `drop.sync` convergence; `revision` is the server aggregate revision.
#[derive(Debug, Clone, FromRow)]
pub struct DropRow {
    pub aggregate_id: String,
    pub seller_pubky: String,
    pub drop_id: String,
    pub record_revision: i64,
    pub revision: i64,
    pub state: String,
    pub format: String,
    pub starts_at: DateTime<Utc>,
    pub ends_at: Option<DateTime<Utc>>,
    pub total_quantity: i64,
    pub per_buyer_limit: i64,
    pub remaining_quantity: i64,
    pub paid_quantity: i64,
    pub stock_display: String,
    pub listing_ids: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl DropRow {
    pub fn view(&self) -> Value {
        json!({
            "aggregate_id": self.aggregate_id,
            "seller_pubky": self.seller_pubky,
            "drop_id": self.drop_id,
            "record_revision": self.record_revision,
            "revision": self.revision,
            "state": self.state,
            "format": self.format,
            "starts_at": format_timestamp(self.starts_at),
            "ends_at": self.ends_at.map(format_timestamp),
            "total_quantity": self.total_quantity,
            "per_buyer_limit": self.per_buyer_limit,
            "remaining_quantity": self.remaining_quantity,
            "paid_quantity": self.paid_quantity,
            "stock_display": self.stock_display,
            "listing_ids": self.listing_ids,
            "created_at": format_timestamp(self.created_at),
            "updated_at": format_timestamp(self.updated_at),
        })
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct ReservationRow {
    pub id: Uuid,
    pub listing_aggregate_id: String,
    pub buyer_pubky: String,
    pub quantity: i64,
    pub status: String,
    pub expires_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
}

impl ReservationRow {
    pub fn view(&self) -> Value {
        json!({
            "id": self.id,
            "aggregate_id": self.listing_aggregate_id,
            "buyer_pubky": self.buyer_pubky,
            "quantity": self.quantity,
            "status": self.status,
            "expires_at": format_timestamp(self.expires_at),
            "created_at": format_timestamp(self.created_at),
        })
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct OfferRow {
    pub id: Uuid,
    pub aggregate_id: String,
    pub listing_aggregate_id: String,
    pub buyer_pubky: String,
    pub seller_pubky: String,
    pub revision: i64,
    pub state: String,
    pub offered_by: String,
    pub amount_minor: i64,
    pub currency: String,
    pub exponent: i32,
    pub quantity: i64,
    pub message: String,
    pub history: Value,
    pub expires_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub variant_id: Option<String>,
    pub terms_listing_revision: Option<i64>,
    pub terms_listing_record_sha256: Option<String>,
    pub terms_snapshot: Option<Value>,
    pub award_id: Option<Uuid>,
    pub accepted_at: Option<DateTime<Utc>>,
    pub award_expires_at: Option<DateTime<Utc>>,
    pub reservation_id: Option<Uuid>,
    pub accepted_unit_price_minor: Option<i64>,
    pub accepted_currency: Option<String>,
    pub accepted_exponent: Option<i32>,
    pub accepted_quantity: Option<i64>,
    pub accepted_listing_aggregate_id: Option<String>,
    pub accepted_listing_title: Option<String>,
    pub accepted_listing_revision: Option<i64>,
    pub accepted_listing_record_sha256: Option<String>,
    pub accepted_variant_id: Option<String>,
    pub accepted_variant_sku: Option<String>,
    pub accepted_variant_options: Option<Value>,
    pub accepted_shipping_minor: Option<i64>,
    pub accepted_subtotal_minor: Option<i64>,
    pub accepted_total_minor: Option<i64>,
    pub accepted_fulfillment: Option<String>,
    /// The physical methods the accepted snapshot published; NULL for awards
    /// accepted before 0044, which are shipping-only.
    pub accepted_fulfillment_methods: Option<Vec<String>>,
    /// The country the offer would ship to and the rate the buyer chose
    /// (migration 0095); NULL for an offer priced by the flat rate.
    pub destination_country: Option<String>,
    pub shipping_choice: Option<Value>,
    /// The quote of each zone-priced shipping group the accepted award is
    /// charged, priced at accept for the accepted quantity.
    pub accepted_shipping_quotes: Option<Value>,
    pub converted_order_id: Option<Uuid>,
    pub converted_at: Option<DateTime<Utc>>,
    pub expiry_reason: Option<String>,
}

impl OfferRow {
    pub fn amount_json(&self) -> Value {
        money_json(self.amount_minor, &self.currency, self.exponent)
    }

    /// The fulfillment methods award checkout may settle this award with:
    /// the accepted snapshot's, or shipping only for awards accepted before
    /// the snapshot recorded them.
    pub fn award_fulfillment_methods(&self) -> Vec<String> {
        self.accepted_fulfillment_methods
            .clone()
            .unwrap_or_else(|| vec!["shipping".to_string()])
    }

    pub fn view(&self, now: DateTime<Utc>) -> Value {
        let projected_state = if self.state == "accepted"
            && self
                .award_expires_at
                .is_some_and(|deadline| now >= deadline)
        {
            "expired"
        } else {
            &self.state
        };
        let award_state = if projected_state == "accepted" {
            "active"
        } else {
            projected_state
        };
        let listing_id = self
            .accepted_listing_aggregate_id
            .as_deref()
            .and_then(|aggregate_id| {
                aggregate_id
                    .strip_prefix("listing:")
                    .and_then(|suffix| suffix.strip_prefix(&self.seller_pubky))
                    .and_then(|suffix| suffix.strip_prefix('_'))
            });
        let award_currency = self.accepted_currency.as_deref().unwrap_or(&self.currency);
        let award_exponent = self.accepted_exponent.unwrap_or(self.exponent);
        let award_totals = match (self.accepted_subtotal_minor, self.accepted_shipping_minor) {
            (Some(subtotal), Some(shipping)) => match subtotal.checked_add(shipping) {
                Some(merchandise_total) => Some((subtotal, shipping, merchandise_total)),
                None => {
                    tracing::warn!(
                        "accepted award money total overflow; omitting award money totals"
                    );
                    None
                }
            },
            _ => None,
        };
        let accepted_total = self
            .accepted_total_minor
            .map(|total| money_json(total, award_currency, award_exponent));
        let mut view = json!({
            "id": self.id,
            "aggregate_id": self.aggregate_id,
            "listing_aggregate_id": self.listing_aggregate_id,
            "buyer_pubky": self.buyer_pubky,
            "seller_pubky": self.seller_pubky,
            "revision": self.revision,
            "state": projected_state,
            "offered_by": self.offered_by,
            "amount": self.amount_json(),
            "quantity": self.quantity,
            "message": self.message,
            "history": self.history,
            "expires_at": format_timestamp(self.expires_at),
            "created_at": format_timestamp(self.created_at),
            "updated_at": format_timestamp(self.updated_at),
            "award": self.award_id.map(|id| json!({
                "id": id,
                "state": award_state,
                "listing": {
                    "aggregate_id": self.accepted_listing_aggregate_id,
                    "seller_pubky": self.seller_pubky,
                    "listing_id": listing_id,
                    "title": self.accepted_listing_title,
                    "listing_revision": self.accepted_listing_revision,
                    "listing_record_sha256": self.accepted_listing_record_sha256,
                },
                "variant": {
                    "id": self.accepted_variant_id,
                    "sku": self.accepted_variant_sku,
                    "options": self.accepted_variant_options,
                },
                "unit_price": self.accepted_unit_price_minor.map(|amount| money_json(
                    amount,
                    award_currency,
                    award_exponent,
                )),
                "subtotal": award_totals.map(|(subtotal, _, _)| {
                    money_json(subtotal, award_currency, award_exponent)
                }),
                "shipping": award_totals.map(|(_, shipping, _)| {
                    money_json(shipping, award_currency, award_exponent)
                }),
                "merchandise_total": accepted_total,
                "fulfillment_methods": self.award_fulfillment_methods(),
                "quantity": self.accepted_quantity,
                "accepted_at": self.accepted_at.map(format_timestamp),
                "convert_by": self.award_expires_at.map(format_timestamp),
                "converted_order_id": self.converted_order_id,
            })).unwrap_or(Value::Null),
        });
        if let Some(award) = view.get_mut("award").and_then(Value::as_object_mut) {
            if let Some(country) = &self.destination_country {
                award.insert("destination_country".to_string(), json!(country));
            }
            if let Some(quotes) = &self.accepted_shipping_quotes {
                award.insert("shipping_quotes".to_string(), quotes.clone());
            }
        }
        view
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct BidRow {
    pub id: Uuid,
    pub listing_aggregate_id: String,
    pub bidder_pubky: String,
    pub maximum_amount_minor: i64,
    pub currency: String,
    pub exponent: i32,
    pub sequence: i64,
    pub created_at: DateTime<Utc>,
}

impl BidRow {
    pub fn view(&self) -> Value {
        json!({
            "id": self.id,
            "listing_aggregate_id": self.listing_aggregate_id,
            "bidder_pubky": self.bidder_pubky,
            "maximum_amount": money_json(self.maximum_amount_minor, &self.currency, self.exponent),
            "sequence": self.sequence,
            "created_at": format_timestamp(self.created_at),
        })
    }
}

#[derive(Clone, FromRow)]
pub struct OrderRow {
    pub id: Uuid,
    /// Internal correlation to the winning auction, never serialized.
    pub auction_aggregate_id: Option<String>,
    /// Correlation to the drop this order's units were debited from (`NULL`
    /// for non-drop orders); the release paths credit exactly this drop.
    /// Serialized on order views/projections so both participants can tie
    /// the order to its drop.
    pub drop_aggregate_id: Option<String>,
    pub buyer_pubky: String,
    pub seller_pubky: String,
    pub seller_has_rail: bool,
    pub revision: i64,
    pub state: String,
    pub lines: Value,
    delivery_address: Option<Value>,
    /// The checkout command that created the order; the buyer's client binds
    /// it into the delivery envelope's AAD. `NULL` for auction orders.
    checkout_command_id: Option<Uuid>,
    /// The buyer's delivery address sealed to the seller's delivery key (RFC
    /// 9180 HPKE, exactly 2,096 bytes). The service cannot open it, never
    /// logs it, and nulls it with `delivery_address` at a final state.
    delivery_address_envelope: Option<Vec<u8>>,
    /// The seller delivery key the envelope was sealed to.
    delivery_key_id: Option<String>,
    pub subtotal_minor: i64,
    pub shipping_minor: i64,
    /// The country the buyer named for the order (clear text beside the
    /// sealed address). NULL when the buyer named none.
    pub destination_country: Option<String>,
    /// The quote of each zone-priced shipping group the order was charged
    /// (migration 0095). NULL for an order priced by the flat rate.
    pub shipping_quotes: Option<Value>,
    pub total_minor: i64,
    pub currency: String,
    pub exponent: i32,
    pub payment_id: Uuid,
    pub receipt_id: Option<Uuid>,
    /// The order's edition inside its drop (ADR-0026 layer 2): the value
    /// `paid_quantity` reached when this order's payment confirmed, assigned
    /// exactly once under the drop row lock. 1-based and gapless over paid
    /// orders; `NULL` for non-drop orders and for drop orders not yet paid.
    pub edition: Option<i32>,
    pub cancellation_reason: Option<String>,
    /// Whether this order currently holds `reserved` listing stock of its
    /// own ("only a payment locks an item"): set by a payment lock point —
    /// or at checkout for drop-bound orders (lock-at-claim) — cleared when
    /// confirmation converts the hold to sold, when a cancellation releases
    /// it, and when the hold window lapses. Auction orders never set it:
    /// their hold is the winning `reservations` row.
    pub stock_held: bool,
    /// Server-time bound on the hold: elapsing while the order is still
    /// pending cancels the order, expires the payment, and restocks.
    pub hold_expires_at: Option<DateTime<Utc>>,
    /// Which lock point armed the current hold (`checkout` | `locks` |
    /// `bind` | `sandbox` | `drop_claim`).
    pub hold_source: Option<String>,
    pub shipment: Option<Value>,
    /// TRUE only when the server-time `delivery_assume` transition marked
    /// the order delivered (DELIVERY_ASSUME_DAYS after shipment; there is
    /// no carrier tracking feed). A buyer-confirmed delivery stays FALSE,
    /// so the UI can tell an assumed delivery apart and ask the buyer to
    /// report a non-arrival.
    pub delivery_assumed: bool,
    /// Days after shipment the service assumes delivery for this order,
    /// frozen from the seller's shop record at the order's first payment
    /// lock point. NULL: no seller terms captured; the configured default
    /// applies.
    pub delivery_assume_days: Option<i32>,
    /// Days after delivery this order completes unless a return is opened,
    /// frozen like [`Self::delivery_assume_days`].
    pub auto_complete_days: Option<i32>,
    /// The listings' return policy frozen at the payment start
    /// (`{accepts_returns, return_window_days}`, see
    /// [`crate::return_policy`]); NULL when none was captured.
    pub return_policy: Option<Value>,
    pub return_request: Option<Value>,
    pub external_refund: Option<Value>,
    /// The buyer-bound payment method (`bitcoin` | `paypal`; historical rows may
    /// still read `stripe`), NULL until bound.
    pub payment_method: Option<String>,
    /// Snapshot of the fiat checkout URL taken at binding time.
    pub fiat_checkout_url: Option<String>,
    /// When the buyer reported an out-of-band fiat payment (PayPal leg).
    pub payment_reported_at: Option<DateTime<Utc>>,
    /// Optional processor/transaction reference: the buyer-supplied PayPal
    /// transaction id (historical Stripe rows hold the matched Checkout
    /// Session id).
    pub fiat_transaction_ref: Option<String>,
    /// Who verified the fiat payment that paid the order: `gateway`
    /// (verified PayPal IPN) or `seller` (manual confirm-received); historical
    /// Stripe rows read `processor`. NULL until verified.
    pub fiat_verified_by: Option<String>,
    /// Set while a verified PayPal reversal (a buyer chargeback or dispute)
    /// is outstanding on the order; cleared when `Canceled_Reversal`
    /// notifications restore every reversed amount.
    pub payment_reversed_at: Option<DateTime<Utc>>,
    /// Latest verified PayPal `Canceled_Reversal` that restored reversed
    /// funds to the seller.
    pub payment_reversal_cancelled_at: Option<DateTime<Utc>>,
    /// First PayPal refund notification recorded for this order that could
    /// not be reflected on it automatically; the seller reviews it.
    pub gateway_refund_review_at: Option<DateTime<Utc>>,
    /// A verified PayPal refund notification naming this order is held in
    /// `gateway_refund_inbox` unapplied (derived, not stored).
    pub gateway_refund_unmatched: bool,
    /// A purchased Shippo label: SELLER-ONLY (the PDF embeds the buyer's
    /// address), deliberately absent from [`Self::view`] and served
    /// exclusively through the seller-scoped label endpoints.
    pub shipping_label: Option<Value>,
    /// Paykit payment-request reference for physical bitcoin orders
    /// (Crockford base32 of the order UUID; the status-lookup bundle id).
    pub paykit_request_reference: Option<String>,
    pub paykit_request_state: Option<String>,
    /// Whether the payment request reached the buyer's wallet (`pending`,
    /// `delivered`, `failed`), from paykit's status poll; NULL before it.
    pub paykit_delivery_state: Option<String>,
    /// Poll claim stamp for the paykit verification worker; never serialized.
    pub paykit_last_checked_at: Option<DateTime<Utc>>,
    /// Timestamp of the last completed definitive Paykit status check; never serialized.
    pub paykit_last_check_completed_at: Option<DateTime<Utc>>,
    /// Two-phase paykit protocol (§B.11): the invoice phase 1 prepared.
    /// Internal correlation, never serialized.
    pub paykit_invoice_id: Option<Uuid>,
    /// Durable lifecycle protocol for this invoice. Configuration changes
    /// must not reinterpret queued work.
    pub paykit_api: Option<String>,
    /// Upstream support identity, persisted together; all NULL for fork.
    pub paykit_payment_reference: Option<Uuid>,
    pub paykit_operation_id: Option<String>,
    pub paykit_payment_window_seconds: Option<i32>,
    pub paykit_asset: Option<String>,
    /// The issuing stack's identity, from the phase-1 response body (never
    /// configuration); every later message on this invoice is checked
    /// against it. Never serialized.
    pub paykit_stack_id: Option<String>,
    /// The base URL the phase-1 call used, persisted in the bind
    /// transaction so activate/void route back to the issuing stack after a
    /// repoint. Never serialized.
    pub paykit_stack_endpoint: Option<String>,
    /// The figure the marketplace charges, displays and records:
    /// `amount_sats + nonce_sats` from phase 1 (R3-3).
    pub paykit_total_sats: Option<i64>,
    pub bitcoin_quote_rate: Option<sqlx::types::BigDecimal>,
    pub bitcoin_quote_source: Option<String>,
    pub bitcoin_quote_fetched_at: Option<DateTime<Utc>>,
    pub bitcoin_quoted_sats: Option<i64>,
    pub bitcoin_quote_expires_at: Option<DateTime<Utc>>,
    pub bitcoin_quote_currency: Option<String>,
    pub bitcoin_quote_exponent: Option<i16>,
    pub bitcoin_quote_spread_bps: Option<i32>,
    pub paykit_observed_sats: Option<i64>,
    pub paykit_expires_at: Option<DateTime<Utc>>,
    pub paykit_prepare_expires_at: Option<DateTime<Utc>>,
    /// §B.8.8 allocation mode, persisted for W1.15/W1.16. Never serialized.
    pub paykit_allocation_mode: Option<String>,
    /// First 8 bytes of SHA-256 over the derived address, hex — never the
    /// address itself (§B.0). For the §D proofs; never serialized.
    pub paykit_address_fingerprint: Option<String>,
    /// Per-order phase-1 attempt counter (`{reference}:{attempt}` is the
    /// idempotency key). Never serialized.
    pub paykit_bind_attempt: i32,
    /// Two-phase activation state: `preparing` until the activation outbox
    /// row delivers, then `active`; `voided` when the prepare was voided or
    /// reaped and the bind released.
    pub paykit_activation_state: Option<String>,
    /// The latest Paykit observation as the status-only poll refreshed it
    /// (`{state, observed_sats, confirmations, amount_matched, txid,
    /// observed_at, disappeared}`). Facts for the seller's decision, never
    /// a transition input. Internal, never serialized.
    pub paykit_observation: Option<Value>,
    /// Server-clock entry into `awaiting_seller_confirmation` and the armed
    /// 24-hour seller-confirmation deadline (design §B.8.8). Cleared when
    /// the order leaves the state (the schema CHECK is a biconditional).
    /// Never serialized.
    pub paykit_seller_confirmation_entered_at: Option<DateTime<Utc>>,
    pub paykit_seller_confirmation_deadline: Option<DateTime<Utc>>,
    /// How this order reaches the buyer (§A2): exactly one of `shipping` |
    /// `pickup`. Required, not derivable: checkout splits one order per
    /// (seller, fulfillment), so reveal, shipping charge, and packing slip
    /// logic stay uniform per order.
    pub fulfillment: String,
    /// The first successful buyer reveal of the pickup details stamps the
    /// bounded withdrawal window (§A3); NULL until then.
    pub first_revealed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub offer_award_id: Option<Uuid>,
    pub priced_from: String,
    /// What the buyer sends, and where it settles (`USDT`,
    /// `arbitrum-one`): NULL for every order that is not paid in USDT. The
    /// five `payment_*` columns are all set or all NULL. The order's
    /// `currency` and `total_minor` stay the price of record.
    pub payment_asset: Option<String>,
    pub payment_network: Option<String>,
    /// The amount sent, in units of `10^-payment_exponent`.
    pub payment_amount_minor: Option<i64>,
    pub payment_exponent: Option<i16>,
    /// How the amount was derived from the price (`parity`, `native`,
    /// `fixed_rate`).
    pub payment_quote_basis: Option<String>,
    /// The multi-asset request's amount in `paykit_asset`'s base units, the
    /// assets paykit-server offered (`BTC`, `USDT`), and what each costs in
    /// its own base units. All three are set together or all NULL (every
    /// legacy `amount_sats` request).
    pub paykit_amount_minor: Option<i64>,
    pub paykit_accepted_assets: Option<Vec<String>>,
    pub paykit_payment_amounts: Option<Value>,
    /// The USD conversion of a non-USD price behind a multi-asset request
    /// (migration 0061): the pair (`EURUSD`), the feed, both exact ticker
    /// rates, the older ticker time and the cents requested. All six are set
    /// together or all NULL.
    pub usd_conversion_pair: Option<String>,
    pub usd_conversion_source: Option<String>,
    pub usd_conversion_usd_rate: Option<sqlx::types::BigDecimal>,
    pub usd_conversion_currency_rate: Option<sqlx::types::BigDecimal>,
    pub usd_conversion_fetched_at: Option<DateTime<Utc>>,
    pub usd_conversion_cents: Option<i64>,
    /// A USDT payment's finality (`pending` | `final` | `reverted`) and when
    /// it last changed; NULL for every order not paid in USDT.
    pub payment_finality: Option<String>,
    pub payment_finality_at: Option<DateTime<Utc>>,
    /// Monotonic fence incremented on every `0116+` USDT finality transition
    /// (enforced at the database layer against pre-0116 rolling-deploy writes).
    pub payment_finality_fence: i64,
    /// When money was first seen on the rail that did not pay the order.
    /// Never serialized.
    pub paykit_second_rail_at: Option<DateTime<Utc>>,
    /// Who marks the order paid, frozen at its first payment start
    /// (`seller` | `automatic`); NULL before that, read as `automatic`.
    pub payment_confirmation: Option<String>,
    /// When a verified, matching PayPal `Completed` notification reached a
    /// seller-confirmed order: a hint for the seller, never a transition.
    pub gateway_payment_seen_at: Option<DateTime<Utc>>,
    /// Who releases the order's instant digital lines, frozen when it was
    /// paid (`seller` | `payment`); NULL when it has none or was paid before
    /// the switch existed, which reads as `payment`.
    pub digital_release: Option<String>,
    /// When the instant lines were released to the buyer.
    pub digital_released_at: Option<DateTime<Utc>>,
}

impl std::fmt::Debug for OrderRow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OrderRow")
            .field("id", &self.id)
            .field("auction_aggregate_id", &self.auction_aggregate_id)
            .field("drop_aggregate_id", &self.drop_aggregate_id)
            .field("buyer_pubky", &self.buyer_pubky)
            .field("seller_pubky", &self.seller_pubky)
            .field("seller_has_rail", &self.seller_has_rail)
            .field("revision", &self.revision)
            .field("state", &self.state)
            .field("lines", &self.lines)
            .field("subtotal_minor", &self.subtotal_minor)
            .field("shipping_minor", &self.shipping_minor)
            .field("total_minor", &self.total_minor)
            .field("currency", &self.currency)
            .field("exponent", &self.exponent)
            .field("payment_id", &self.payment_id)
            .field("receipt_id", &self.receipt_id)
            .field("edition", &self.edition)
            .field("cancellation_reason", &self.cancellation_reason)
            .field("stock_held", &self.stock_held)
            .field("hold_expires_at", &self.hold_expires_at)
            .field("hold_source", &self.hold_source)
            .field("shipment", &self.shipment)
            .field("delivery_assumed", &self.delivery_assumed)
            .field("delivery_assume_days", &self.delivery_assume_days)
            .field("auto_complete_days", &self.auto_complete_days)
            .field("return_policy", &self.return_policy)
            .field("return_request", &self.return_request)
            .field("external_refund", &self.external_refund)
            .field("payment_method", &self.payment_method)
            .field("fiat_checkout_url", &self.fiat_checkout_url)
            .field("payment_reported_at", &self.payment_reported_at)
            .field("fiat_transaction_ref", &self.fiat_transaction_ref)
            .field("fiat_verified_by", &self.fiat_verified_by)
            .field("payment_reversed_at", &self.payment_reversed_at)
            .field(
                "payment_reversal_cancelled_at",
                &self.payment_reversal_cancelled_at,
            )
            .field("gateway_refund_review_at", &self.gateway_refund_review_at)
            .field("gateway_refund_unmatched", &self.gateway_refund_unmatched)
            .field("paykit_request_reference", &self.paykit_request_reference)
            .field("paykit_request_state", &self.paykit_request_state)
            .field("paykit_delivery_state", &self.paykit_delivery_state)
            .field("paykit_last_checked_at", &self.paykit_last_checked_at)
            .field(
                "paykit_last_check_completed_at",
                &self.paykit_last_check_completed_at,
            )
            .field("paykit_invoice_id", &self.paykit_invoice_id)
            .field("paykit_api", &self.paykit_api)
            .field("paykit_payment_reference", &self.paykit_payment_reference)
            .field("paykit_operation_id", &self.paykit_operation_id)
            .field(
                "paykit_payment_window_seconds",
                &self.paykit_payment_window_seconds,
            )
            .field("paykit_asset", &self.paykit_asset)
            .field("paykit_stack_id", &self.paykit_stack_id)
            .field("paykit_stack_endpoint", &self.paykit_stack_endpoint)
            .field("paykit_total_sats", &self.paykit_total_sats)
            .field("bitcoin_quote_rate", &self.bitcoin_quote_rate)
            .field("bitcoin_quote_source", &self.bitcoin_quote_source)
            .field("bitcoin_quote_fetched_at", &self.bitcoin_quote_fetched_at)
            .field("bitcoin_quoted_sats", &self.bitcoin_quoted_sats)
            .field("bitcoin_quote_expires_at", &self.bitcoin_quote_expires_at)
            .field("bitcoin_quote_currency", &self.bitcoin_quote_currency)
            .field("bitcoin_quote_exponent", &self.bitcoin_quote_exponent)
            .field("bitcoin_quote_spread_bps", &self.bitcoin_quote_spread_bps)
            .field("paykit_observed_sats", &self.paykit_observed_sats)
            .field("paykit_expires_at", &self.paykit_expires_at)
            .field("paykit_prepare_expires_at", &self.paykit_prepare_expires_at)
            .field("paykit_allocation_mode", &self.paykit_allocation_mode)
            .field(
                "paykit_address_fingerprint",
                &self.paykit_address_fingerprint,
            )
            .field("paykit_bind_attempt", &self.paykit_bind_attempt)
            .field("paykit_activation_state", &self.paykit_activation_state)
            .field("paykit_observation", &self.paykit_observation)
            .field(
                "paykit_seller_confirmation_entered_at",
                &self.paykit_seller_confirmation_entered_at,
            )
            .field(
                "paykit_seller_confirmation_deadline",
                &self.paykit_seller_confirmation_deadline,
            )
            .field("fulfillment", &self.fulfillment)
            .field("first_revealed_at", &self.first_revealed_at)
            .field("created_at", &self.created_at)
            .field("updated_at", &self.updated_at)
            .field("offer_award_id", &self.offer_award_id)
            .field("priced_from", &self.priced_from)
            .field("payment_asset", &self.payment_asset)
            .field("payment_network", &self.payment_network)
            .field("payment_amount_minor", &self.payment_amount_minor)
            .field("payment_exponent", &self.payment_exponent)
            .field("payment_quote_basis", &self.payment_quote_basis)
            .finish()
    }
}

impl OrderRow {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_for_insert(
        id: Uuid,
        auction_aggregate_id: Option<String>,
        drop_aggregate_id: Option<String>,
        buyer_pubky: String,
        seller_pubky: String,
        seller_has_rail: bool,
        lines: Value,
        delivery_address: Option<Value>,
        subtotal_minor: i64,
        shipping_minor: i64,
        total_minor: i64,
        currency: String,
        exponent: i32,
        payment_id: Uuid,
        stock_held: bool,
        hold_expires_at: Option<DateTime<Utc>>,
        fulfillment: String,
        now: DateTime<Utc>,
        priced_from: String,
    ) -> Self {
        Self {
            id,
            auction_aggregate_id,
            drop_aggregate_id,
            buyer_pubky,
            seller_pubky,
            seller_has_rail,
            revision: 1,
            state: "pending_payment".to_string(),
            lines,
            delivery_address,
            checkout_command_id: None,
            delivery_address_envelope: None,
            delivery_key_id: None,
            subtotal_minor,
            shipping_minor,
            destination_country: None,
            shipping_quotes: None,
            total_minor,
            currency,
            exponent,
            payment_id,
            receipt_id: None,
            edition: None,
            cancellation_reason: None,
            stock_held,
            hold_expires_at,
            hold_source: None,
            shipment: None,
            delivery_assumed: false,
            delivery_assume_days: None,
            auto_complete_days: None,
            return_policy: None,
            return_request: None,
            external_refund: None,
            payment_method: None,
            fiat_checkout_url: None,
            payment_reported_at: None,
            fiat_transaction_ref: None,
            fiat_verified_by: None,
            payment_reversed_at: None,
            payment_reversal_cancelled_at: None,
            gateway_refund_review_at: None,
            gateway_refund_unmatched: false,
            shipping_label: None,
            paykit_request_reference: None,
            paykit_request_state: None,
            paykit_delivery_state: None,
            paykit_last_checked_at: None,
            paykit_last_check_completed_at: None,
            paykit_invoice_id: None,
            paykit_api: None,
            paykit_payment_reference: None,
            paykit_operation_id: None,
            paykit_payment_window_seconds: None,
            paykit_asset: None,
            paykit_stack_id: None,
            paykit_stack_endpoint: None,
            paykit_total_sats: None,
            bitcoin_quote_rate: None,
            bitcoin_quote_source: None,
            bitcoin_quote_fetched_at: None,
            bitcoin_quoted_sats: None,
            bitcoin_quote_expires_at: None,
            bitcoin_quote_currency: None,
            bitcoin_quote_exponent: None,
            bitcoin_quote_spread_bps: None,
            paykit_observed_sats: None,
            paykit_expires_at: None,
            paykit_prepare_expires_at: None,
            paykit_allocation_mode: None,
            paykit_address_fingerprint: None,
            paykit_bind_attempt: 0,
            paykit_activation_state: None,
            paykit_observation: None,
            paykit_seller_confirmation_entered_at: None,
            paykit_seller_confirmation_deadline: None,
            fulfillment,
            first_revealed_at: None,
            created_at: now,
            updated_at: now,
            offer_award_id: None,
            priced_from,
            payment_asset: None,
            payment_network: None,
            payment_amount_minor: None,
            payment_exponent: None,
            payment_quote_basis: None,
            paykit_amount_minor: None,
            paykit_accepted_assets: None,
            paykit_payment_amounts: None,
            usd_conversion_pair: None,
            usd_conversion_source: None,
            usd_conversion_usd_rate: None,
            usd_conversion_currency_rate: None,
            usd_conversion_fetched_at: None,
            usd_conversion_cents: None,
            payment_finality: None,
            payment_finality_at: None,
            payment_finality_fence: 0,
            paykit_second_rail_at: None,
            payment_confirmation: None,
            gateway_payment_seen_at: None,
            digital_release: None,
            digital_released_at: None,
        }
    }

    pub(crate) fn project(&self, context: ProjectionContext<'_>) -> Value {
        let mut view = self.raw_view();
        let authenticated_actor = match context {
            ProjectionContext::BuyerSingleOrder {
                authenticated_actor,
            }
            | ProjectionContext::SellerSingleOrder {
                authenticated_actor,
            }
            | ProjectionContext::ParticipantList {
                authenticated_actor,
            }
            | ProjectionContext::CommandResult {
                authenticated_actor,
            } => {
                if matches!(context, ProjectionContext::SellerSingleOrder { .. }) {
                    Some(authenticated_actor)
                } else {
                    None
                }
            }
            ProjectionContext::Receipt
            | ProjectionContext::Attestation
            | ProjectionContext::Notification => None,
        };
        if let Some(actor) = authenticated_actor {
            if let Some(address) = self.seller_delivery_address(actor) {
                view["delivery_address"] = json!(address);
            }
        }
        view
    }

    /// The one seller-only delivery-address shape. A sealed order yields
    /// `hpke_v1`: the ciphertext the seller's client opens, with the key id
    /// and command id it needs to find the private key and rebuild the AAD,
    /// and nothing about the address itself. An order that predates
    /// encryption and has not reached a final state yet still yields
    /// `plaintext_v1`.
    fn seller_delivery_address(&self, actor: &str) -> Option<Value> {
        if let (true, Some(envelope), Some(key_id), Some(command_id)) = (
            allow_plaintext_delivery_address(self, actor),
            self.delivery_address_envelope.as_deref(),
            self.delivery_key_id.as_deref(),
            self.checkout_command_id,
        ) {
            return Some(json!({
                "format": "hpke_v1",
                "key_id": key_id,
                "command_id": command_id,
                "envelope": URL_SAFE_NO_PAD.encode(envelope),
            }));
        }
        self.eligible_delivery_address(actor).map(|address| {
            json!({
                "format": "plaintext_v1",
                "address": address,
            })
        })
    }

    fn eligible_delivery_address(&self, actor: &str) -> Option<&Value> {
        allow_plaintext_delivery_address(self, actor)
            .then_some(self.delivery_address.as_ref())
            .flatten()
    }

    /// The participant projection with seller-only Paykit review evidence.
    /// The stored observation is intentionally reduced to the facts needed
    /// for the seller's attestation decision.
    pub fn projection_for_actor(&self, actor: &str) -> Value {
        self.project(ProjectionContext::BuyerSingleOrder {
            authenticated_actor: actor,
        })
    }

    pub fn seller_projection_for_actor(&self, actor: &str) -> Value {
        self.project(ProjectionContext::SellerSingleOrder {
            authenticated_actor: actor,
        })
    }

    pub fn projection_for_actor_with_payment(
        &self,
        actor: &str,
        payment_state: Option<&str>,
    ) -> Value {
        let mut view = self.project(ProjectionContext::ParticipantList {
            authenticated_actor: actor,
        });
        self.add_seller_payment_evidence(&mut view, actor, payment_state);
        view
    }

    pub fn seller_single_projection_for_actor_with_payment(
        &self,
        actor: &str,
        payment_state: Option<&str>,
    ) -> Value {
        let mut view = self.project(ProjectionContext::SellerSingleOrder {
            authenticated_actor: actor,
        });
        self.add_seller_payment_evidence(&mut view, actor, payment_state);
        view
    }

    fn add_seller_payment_evidence(
        &self,
        view: &mut Value,
        actor: &str,
        payment_state: Option<&str>,
    ) {
        if payment_state == Some("manual_review") {
            view["next_actor"] = json!("seller");
        }
        if actor == self.seller_pubky {
            view["paykit_observation"] = seller_observation(self.paykit_observation.as_ref());
            view["paykit_observed_sats"] = self.paykit_observed_sats.into();
            // What `refund.record_external` takes: the amount it caps at and
            // the unit it is entered in. Seller-only, like the observed sats
            // a Bitcoin cap is.
            view["refund_cap"] = crate::refund_destination::refund_terms(self).view();
            view["paykit_seller_confirmation_entered_at"] = self
                .paykit_seller_confirmation_entered_at
                .map(format_timestamp)
                .into();
            view["paykit_seller_confirmation_deadline"] = self
                .paykit_seller_confirmation_deadline
                .map(format_timestamp)
                .into();
        }
    }

    /// How the bound fiat method is verified: `gateway-notified`
    /// (PayPal, a postback-verified IPN from PayPal's servers paid the
    /// order), or `seller-attested` (PayPal fallback: buyer reports + seller
    /// confirms). Historical Stripe-bound orders keep reading `processor`.
    /// The provenance asymmetry is deliberate and must stay visible to both
    /// parties.
    /// Whether the order already holds the buyer's delivery address, sealed or
    /// plaintext. Never exposes either.
    pub fn has_delivery_address(&self) -> bool {
        self.delivery_address.is_some() || self.delivery_address_envelope.is_some()
    }

    /// An auction winner's order is created at close, before the buyer has
    /// said where to ship. It cannot take a payment method until it has one.
    pub fn needs_delivery_address(&self) -> bool {
        self.auction_aggregate_id.is_some()
            && self.fulfillment == "shipping"
            && self.state == "pending_payment"
            && !self.has_delivery_address()
    }

    /// Who marks this order paid: `seller` or `automatic`, NULL until its
    /// payment starts. An order frozen before the switch existed reads
    /// `automatic`.
    pub fn payment_confirmation_mode(&self) -> Option<&str> {
        match self.payment_confirmation.as_deref() {
            Some(mode) => Some(mode),
            None if self.payment_method.is_some() => Some("automatic"),
            None => None,
        }
    }

    /// Whether only the seller marks this upstream Paykit order paid. A
    /// retired fork order keeps its creator's allocation mode instead.
    pub fn seller_confirms_paykit_payment(&self) -> bool {
        self.paykit_api.as_deref() == Some("upstream")
            && self.payment_confirmation.as_deref() == Some("seller")
    }

    pub fn fiat_verification(&self) -> Value {
        match self.payment_method.as_deref() {
            Some("stripe") => json!("processor"),
            Some("paypal") if self.fiat_verified_by.as_deref() == Some("gateway") => {
                json!("gateway-notified")
            }
            Some("paypal") => json!("seller-attested"),
            _ => Value::Null,
        }
    }

    /// Which participant drives the next recorded transition, derived from
    /// the order state so a projection always shows who acts next (the
    /// current return step itself is `return_request.state`). Server-time
    /// transitions (delivery assumption, auto-completion, hold expiry) fire
    /// without either participant; `"delivered"` therefore has no pending
    /// actor. A pending payment with no bound rail is waiting on the seller
    /// to configure one, while a reported payment is waiting on seller
    /// confirmation.
    pub fn next_actor(&self) -> Option<&'static str> {
        next_actor_for_order(
            &self.state,
            self.payment_method.is_some(),
            self.payment_reported_at.is_some() || self.gateway_payment_seen_at.is_some(),
            self.seller_has_rail,
            self.paykit_request_state.as_deref(),
            None,
        )
    }

    /// The bind-time quote of a fiat price. `pair` names the ticker `rate`
    /// belongs to (`BTCEUR`: units of the listing currency per bitcoin) and
    /// is present only once a quote exists, so an order without one keeps
    /// its earlier projection byte for byte.
    fn bitcoin_quote_view(&self) -> Value {
        let mut quote = json!({
            "rate": self
                .bitcoin_quote_rate
                .as_ref()
                .map(|rate| rate.normalized().to_plain_string()),
            "source": self.bitcoin_quote_source,
            "fetched_at": self.bitcoin_quote_fetched_at.map(format_timestamp),
            "quoted_sats": self.bitcoin_quoted_sats,
            "expires_at": self.bitcoin_quote_expires_at.map(format_timestamp),
            "currency": self.bitcoin_quote_currency,
            "exponent": self.bitcoin_quote_exponent,
            "spread_bps": self.bitcoin_quote_spread_bps,
        });
        if let (Some(_), Some(currency)) = (&self.bitcoin_quote_rate, &self.bitcoin_quote_currency)
        {
            quote["pair"] = json!(format!("BTC{}", currency.trim_end()));
        }
        quote
    }

    fn raw_view(&self) -> Value {
        let displayed_total = if matches!(self.currency.as_str(), "SAT" | "BTC")
            && self.paykit_total_sats.is_some()
        {
            self.paykit_total_sats.unwrap_or(self.total_minor)
        } else {
            self.total_minor
        };
        let mut view = json!({
            "id": self.id,
            "buyer_pubky": self.buyer_pubky,
            "seller_pubky": self.seller_pubky,
            "revision": self.revision,
            "state": self.state,
            "lines": self.lines,
            "subtotal": money_json(self.subtotal_minor, &self.currency, self.exponent),
            "shipping": money_json(self.shipping_minor, &self.currency, self.exponent),
            "total": money_json(displayed_total, &self.currency, self.exponent),
            "payment_id": self.payment_id,
            "receipt_id": self.receipt_id,
            "edition": self.edition,
            "drop_aggregate_id": self.drop_aggregate_id,
            "cancellation_reason": self.cancellation_reason,
            "stock_held": self.stock_held,
            "hold_expires_at": self.hold_expires_at.map(format_timestamp),
            "hold_source": self.hold_source,
            "shipment": self.shipment.clone().unwrap_or(Value::Null),
            "delivery_assumed": self.delivery_assumed,
            "next_actor": self.next_actor(),
            "return_request": self.return_request.clone().unwrap_or(Value::Null),
            "external_refund": self.external_refund.clone().unwrap_or(Value::Null),
            "payment_method": self.payment_method,
            "fiat_checkout_url": self.fiat_checkout_url,
            "fiat_verification": self.fiat_verification(),
            "payment_reported_at": self.payment_reported_at.map(format_timestamp),
            "fiat_transaction_ref": self.fiat_transaction_ref,
            "paykit_request_reference": self.paykit_request_reference,
            "paykit_request_state": self.paykit_request_state,
            "paykit_activation_state": self.paykit_activation_state,
            "paykit_total_sats": self.paykit_total_sats,
            "paykit_expires_at": self.paykit_expires_at.map(format_timestamp),
            "bitcoin_quote": self.bitcoin_quote_view(),
            "fulfillment": self.fulfillment,
            "first_revealed_at": self.first_revealed_at.map(format_timestamp),
            "created_at": format_timestamp(self.created_at),
            "updated_at": format_timestamp(self.updated_at),
        });
        view["priced_from"] = json!(self.priced_from);
        view["auction_aggregate_id"] = json!(self.auction_aggregate_id);
        if let Some(country) = &self.destination_country {
            view["destination_country"] = json!(country);
        }
        if let Some(quotes) = &self.shipping_quotes {
            view["shipping_quotes"] = quotes.clone();
        }
        view["shipping_address_required"] = json!(self.needs_delivery_address());
        view["delivery_assume_days"] = json!(self.delivery_assume_days);
        view["auto_complete_days"] = json!(self.auto_complete_days);
        view["return_policy"] = json!(self.return_policy);
        view["paykit_delivery_state"] = json!(self.paykit_delivery_state);
        view["payment_confirmation"] = json!(self.payment_confirmation_mode());
        view["gateway_payment_seen_at"] = self.gateway_payment_seen_at.map(format_timestamp).into();
        view["digital_release"] = json!(self.digital_release);
        view["digital_released_at"] = self.digital_released_at.map(format_timestamp).into();
        view["payment_reversed_at"] = self.payment_reversed_at.map(format_timestamp).into();
        // Every participant's: whether the recorded refund covers all that was
        // paid, which a buyer cannot read from the seller-only `refund_cap`.
        view["external_refund_full"] = self
            .external_refund
            .as_ref()
            .and_then(|record| crate::refund_destination::refund_terms(self).covered_by(record))
            .into();
        view["payment_reversal_cancelled_at"] = self
            .payment_reversal_cancelled_at
            .map(format_timestamp)
            .into();
        view["gateway_refund_review_at"] =
            self.gateway_refund_review_at.map(format_timestamp).into();
        view["gateway_refund_unmatched"] = json!(self.gateway_refund_unmatched);
        view["merchandise_total"] = money_json(self.total_minor, &self.currency, self.exponent);
        view["bitcoin_payable"] = self
            .paykit_total_sats
            .map(|amount| money_json(amount, "SAT", 0))
            .into();
        // Only an order that carries asset terms (USDT) names them, so the
        // projection of every other order is byte-identical to a build
        // without them, whatever the USDT flag says.
        if let (Some(asset), Some(network), Some(amount), Some(exponent), Some(basis)) = (
            &self.payment_asset,
            &self.payment_network,
            self.payment_amount_minor,
            self.payment_exponent,
            &self.payment_quote_basis,
        ) {
            view["payment_asset"] = json!(asset);
            view["payment_network"] = json!(network);
            view["payment_amount_minor"] = json!(amount);
            view["payment_exponent"] = json!(exponent);
            view["payment_quote_basis"] = json!(basis);
        }
        // An order bound through `paykit` names what its request offers and
        // what each asset costs, in each asset's base units. Other orders
        // keep their projection byte for byte.
        if self.payment_method.as_deref() == Some("paykit") {
            view["accepted_assets"] = json!(self.offered_asset_names());
            view["payment_amounts"] = self.offered_amounts();
        }
        // Only a USDT payment has finality (S3).
        if let Some(finality) = &self.payment_finality {
            view["payment_finality"] = json!(finality);
        }
        if let Some(conversion) = self.usd_conversion_view() {
            view["fx_conversion"] = conversion;
        }
        view
    }

    /// How a non-USD price was converted to the USD cents its multi-asset
    /// request was denominated in: the listing-currency total (`from`), the
    /// cents requested (`to`), the cross pair and rate, the two exact ticker
    /// rates it comes from, the feed and the older ticker time. Absent for
    /// every order without a conversion.
    fn usd_conversion_view(&self) -> Option<Value> {
        let (Some(pair), Some(source), Some(usd_rate), Some(currency_rate)) = (
            &self.usd_conversion_pair,
            &self.usd_conversion_source,
            &self.usd_conversion_usd_rate,
            &self.usd_conversion_currency_rate,
        ) else {
            return None;
        };
        let (fetched_at, cents) = (self.usd_conversion_fetched_at?, self.usd_conversion_cents?);
        let usd_rate_str = usd_rate.normalized().to_plain_string();
        let currency_rate_str = currency_rate.normalized().to_plain_string();
        let cross = crate::fx::CrossRate {
            pair: pair.clone(),
            usd_rate: crate::fx::Decimal::parse(&usd_rate_str)?,
            currency_rate: crate::fx::Decimal::parse(&currency_rate_str)?,
            fetched_at,
        };
        Some(json!({
            "pair": pair,
            "rate": cross.rate_string(),
            "usd_rate": usd_rate_str,
            "currency_rate": currency_rate_str,
            "source": source,
            "fetched_at": format_timestamp(fetched_at),
            "from": money_json(self.total_minor, &self.currency, self.exponent),
            "to": money_json(cents, "USD", 2),
        }))
    }

    /// The assets the order's Paykit request offers: what paykit-server
    /// derived for a multi-asset request, Bitcoin for the legacy
    /// `amount_sats` request.
    fn offered_asset_names(&self) -> Vec<String> {
        match &self.paykit_accepted_assets {
            Some(assets) => assets.clone(),
            None => vec!["BTC".to_string()],
        }
    }

    fn offered_amounts(&self) -> Value {
        match &self.paykit_payment_amounts {
            Some(amounts) => amounts.clone(),
            None => match self.paykit_total_sats {
                Some(sats) => json!({ "BTC": sats }),
                None => json!({}),
            },
        }
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy)]
pub(crate) enum ProjectionContext<'a> {
    BuyerSingleOrder { authenticated_actor: &'a str },
    SellerSingleOrder { authenticated_actor: &'a str },
    ParticipantList { authenticated_actor: &'a str },
    CommandResult { authenticated_actor: &'a str },
    Receipt,
    Attestation,
    Notification,
}

pub(crate) fn redact_command_result(mut body: Value) -> Option<Value> {
    let result = body.get_mut("result")?.as_object_mut()?;
    let orders = result.get_mut("orders")?.as_array_mut()?;
    for order in orders {
        let object = order.as_object_mut()?;
        object.remove("delivery_address");
    }
    Some(body)
}

fn allow_plaintext_delivery_address(order: &OrderRow, actor: &str) -> bool {
    can_reveal_delivery_address(actor, &order.seller_pubky, &order.fulfillment, &order.state)
}

pub(crate) fn can_reveal_delivery_address(
    actor: &str,
    seller: &str,
    fulfillment: &str,
    state: &str,
) -> bool {
    actor == seller && fulfillment == "shipping" && matches!(state, "paid" | "processing")
}

fn next_actor_for_order(
    state: &str,
    payment_method_bound: bool,
    payment_reported: bool,
    seller_has_rail: bool,
    paykit_request_state: Option<&str>,
    payment_state: Option<&str>,
) -> Option<&'static str> {
    if payment_state == Some("manual_review") {
        return Some("seller");
    }
    match state {
        "pending_payment" if paykit_request_state == Some("awaiting_seller_confirmation") => {
            Some("seller")
        }
        "pending_payment" if payment_reported => Some("seller"),
        "pending_payment" if !payment_method_bound && !seller_has_rail => Some("seller"),
        "pending_payment" | "shipped" => Some("buyer"),
        // A pickup order in `paid` waits on the seller (mark ready, or
        // confirm the handover); in `ready_for_pickup` on the buyer
        // (confirm on receipt). The value set stays 'buyer' | 'seller'.
        "paid" | "processing" | "cancel_requested" | "return_requested" | "return_approved"
        | "return_received" => Some("seller"),
        "ready_for_pickup" => Some("buyer"),
        _ => None,
    }
}

/// The scalar type an optional observation key must have to be shown.
enum ScalarKind {
    Text,
    Number,
    Flag,
}

pub(crate) fn seller_observation(observation: Option<&Value>) -> Value {
    let Some(observation) = observation else {
        return Value::Null;
    };
    let view = json!({
        "txid": observation.get("txid").and_then(Value::as_str),
        "observed_sats": observation.get("observed_sats").and_then(Value::as_i64),
        "confirmations": observation.get("confirmations").and_then(Value::as_i64),
        "amount_matched": observation.get("amount_matched").and_then(Value::as_bool),
        "observed_at": observation.get("observed_at").and_then(Value::as_str),
        "disappeared": observation.get("disappeared").and_then(Value::as_bool),
    });
    // A USDT leg, and the other rail of an order paid on both, carry scalar
    // facts of their own. They appear only when the document has them, so a
    // Bitcoin observation keeps its shape.
    let mut view = view;
    for (key, kind) in [
        ("asset", ScalarKind::Text),
        ("observed_units", ScalarKind::Number),
        ("replaced_txid", ScalarKind::Text),
        ("other_rail_asset", ScalarKind::Text),
        ("other_rail_amount", ScalarKind::Number),
        ("other_rail_reference", ScalarKind::Text),
        ("paid_rail_unknown", ScalarKind::Flag),
    ] {
        let value = observation.get(key).and_then(|value| match kind {
            ScalarKind::Number => value.as_i64().map(|number| json!(number)),
            ScalarKind::Text => value.as_str().map(|text| json!(text)),
            ScalarKind::Flag => value.as_bool().map(|flag| json!(flag)),
        });
        if let Some(value) = value {
            view[key] = value;
        }
    }
    view
}

#[cfg(test)]
mod tests {
    use super::{
        can_reveal_delivery_address, next_actor_for_order, redact_command_result,
        seller_observation, OrderRow,
    };
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    use chrono::Utc;
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn unknown_delivery_state_denies() {
        assert!(!can_reveal_delivery_address(
            "seller",
            "seller",
            "shipping",
            "future_state",
        ));
    }

    #[test]
    fn only_paid_or_processing_shipping_seller_is_allowed() {
        assert!(can_reveal_delivery_address(
            "seller", "seller", "shipping", "paid"
        ));
        assert!(can_reveal_delivery_address(
            "seller",
            "seller",
            "shipping",
            "processing",
        ));
        assert!(!can_reveal_delivery_address(
            "buyer", "seller", "shipping", "paid",
        ));
        assert!(!can_reveal_delivery_address(
            "seller", "seller", "pickup", "paid",
        ));
    }

    #[test]
    fn order_row_debug_omits_delivery_address() {
        let row = OrderRow::new_for_insert(
            Uuid::nil(),
            None,
            None,
            "buyer".to_string(),
            "seller".to_string(),
            false,
            json!([]),
            Some(json!({"line1": "123 Distinctive Privacy Lane"})),
            0,
            0,
            0,
            "SAT".to_string(),
            0,
            Uuid::nil(),
            false,
            None,
            "shipping".to_string(),
            Utc::now(),
            "listing".to_string(),
        );
        assert!(!format!("{row:?}").contains("123 Distinctive Privacy Lane"));
    }

    fn sealed_row(state: &str) -> OrderRow {
        let mut row = OrderRow::new_for_insert(
            Uuid::nil(),
            None,
            None,
            "buyer".to_string(),
            "seller".to_string(),
            false,
            json!([]),
            None,
            0,
            0,
            0,
            "SAT".to_string(),
            0,
            Uuid::nil(),
            false,
            None,
            "shipping".to_string(),
            Utc::now(),
            "listing".to_string(),
        );
        row.state = state.to_string();
        row.checkout_command_id = Some(Uuid::from_u128(7));
        row.delivery_address_envelope = Some(vec![0xAB; 2096]);
        row.delivery_key_id = Some("0123456789abcdef0123456789abcdef".to_string());
        row
    }

    #[test]
    fn only_the_seller_of_a_paid_order_receives_the_sealed_envelope() {
        let row = sealed_row("paid");
        let sealed = row.seller_projection_for_actor("seller")["delivery_address"].clone();
        assert_eq!(sealed["format"], "hpke_v1");
        assert_eq!(sealed["key_id"], "0123456789abcdef0123456789abcdef");
        assert_eq!(sealed["command_id"], Uuid::from_u128(7).to_string());
        assert_eq!(
            URL_SAFE_NO_PAD
                .decode(sealed["envelope"].as_str().expect("envelope text"))
                .expect("base64url"),
            vec![0xAB; 2096]
        );
        assert_eq!(
            sealed.as_object().expect("object").len(),
            4,
            "the projection carries the ciphertext and its binding, nothing else"
        );

        assert!(
            sealed_row("processing").seller_projection_for_actor("seller")["delivery_address"]
                .is_object()
        );
        for state in [
            "pending_payment",
            "shipped",
            "completed",
            "cancelled",
            "closed",
        ] {
            assert!(
                sealed_row(state)
                    .seller_projection_for_actor("seller")
                    .get("delivery_address")
                    .is_none(),
                "{state} must not project the envelope"
            );
        }
        let buyer = row.projection_for_actor("buyer").to_string();
        let stranger = row.seller_projection_for_actor("someone-else").to_string();
        let participant = row.project(super::ProjectionContext::ParticipantList {
            authenticated_actor: "seller",
        });
        for view in [buyer, stranger, participant.to_string()] {
            assert!(!view.contains("hpke_v1"));
            assert!(!view.contains("delivery_address"));
            assert!(!view.contains(&URL_SAFE_NO_PAD.encode(vec![0xAB; 2096])));
        }
        assert!(!format!("{row:?}").contains("171, 171"));
    }

    #[test]
    fn a_pickup_order_never_projects_an_envelope() {
        let mut row = sealed_row("paid");
        row.fulfillment = "pickup".to_string();
        assert!(row
            .seller_projection_for_actor("seller")
            .get("delivery_address")
            .is_none());
    }

    #[test]
    fn command_result_redaction_removes_legacy_delivery_address() {
        let body = json!({
            "ok": true,
            "result": {
                "orders": [{
                    "delivery_address": {"line1": "distinctive"}
                }]
            }
        });
        let redacted = redact_command_result(body).expect("valid checkout result");
        assert!(redacted["result"]["orders"][0]
            .get("delivery_address")
            .is_none());
        assert!(redact_command_result(json!({"ok": true})).is_none());
    }

    #[test]
    fn next_actor_matches_order_state_and_payment_facts() {
        assert_eq!(
            next_actor_for_order("pending_payment", false, false, false, None, None),
            Some("seller")
        );
        assert_eq!(
            next_actor_for_order("pending_payment", false, false, true, None, None),
            Some("buyer")
        );
        assert_eq!(
            next_actor_for_order("pending_payment", true, false, false, None, None),
            Some("buyer")
        );
        assert_eq!(
            next_actor_for_order("pending_payment", true, true, true, None, None),
            Some("seller")
        );
        assert_eq!(
            next_actor_for_order("pending_payment", false, true, true, None, None),
            Some("seller")
        );
        assert_eq!(
            next_actor_for_order("shipped", true, false, true, None, None),
            Some("buyer")
        );
        assert_eq!(
            next_actor_for_order("delivered", true, false, true, None, None),
            None
        );
        assert_eq!(
            next_actor_for_order("paid", true, false, true, None, None),
            Some("seller")
        );
        assert_eq!(
            next_actor_for_order("processing", true, false, true, None, None),
            Some("seller")
        );
        assert_eq!(
            next_actor_for_order("return_requested", true, false, true, None, None),
            Some("seller")
        );
        assert_eq!(
            next_actor_for_order("cancel_requested", true, false, true, None, None),
            Some("seller")
        );
        assert_eq!(
            next_actor_for_order("return_approved", true, false, true, None, None),
            Some("seller")
        );
        assert_eq!(
            next_actor_for_order("return_received", true, false, true, None, None),
            Some("seller")
        );
        assert_eq!(
            next_actor_for_order("ready_for_pickup", true, false, true, None, None),
            Some("buyer")
        );
        assert_eq!(
            next_actor_for_order("completed", true, false, true, None, None),
            None
        );
        assert_eq!(
            next_actor_for_order("cancelled", true, false, true, None, None),
            None
        );
        assert_eq!(
            next_actor_for_order("refunded_external", true, false, true, None, None),
            None
        );
        assert_eq!(
            next_actor_for_order("closed", true, false, true, None, None),
            None
        );
        assert_eq!(
            next_actor_for_order(
                "pending_payment",
                true,
                false,
                true,
                Some("awaiting_seller_confirmation"),
                None,
            ),
            Some("seller")
        );
        assert_eq!(
            next_actor_for_order(
                "pending_payment",
                true,
                false,
                true,
                None,
                Some("manual_review")
            ),
            Some("seller")
        );
        assert_eq!(
            next_actor_for_order("cancelled", true, false, true, None, Some("manual_review")),
            Some("seller")
        );
    }

    #[test]
    fn seller_observation_is_a_minimal_allowlist() {
        let view = seller_observation(Some(&json!({
            "state": "confirmed",
            "txid": "tx",
            "observed_sats": 10,
            "confirmations": 2,
            "amount_matched": true,
            "observed_at": "2026-09-12T11:00:00Z",
            "disappeared": false,
            "endpoint": "https://secret.invalid",
            "invoice_id": "secret",
            "request_hash": "secret",
            "provider_response": {"secret": true},
            "address": "secret",
            "token": "secret",
        })));
        assert_eq!(
            view,
            json!({
                "txid": "tx",
                "observed_sats": 10,
                "confirmations": 2,
                "amount_matched": true,
                "observed_at": "2026-09-12T11:00:00Z",
                "disappeared": false,
            })
        );
    }

    #[test]
    fn seller_observation_exposes_replaced_txid_when_present_and_text() {
        let orig = "0x1111111111111111111111111111111111111111111111111111111111111111";
        let repl = "0x2222222222222222222222222222222222222222222222222222222222222222";
        let view = seller_observation(Some(&json!({
            "txid": repl,
            "replaced_txid": orig,
            "asset": "USDT",
            "observed_units": 137_000_000,
            "confirmations": 200,
            "amount_matched": true,
            "observed_at": "2026-09-12T11:00:00Z",
            "disappeared": false,
        })));
        assert_eq!(view["txid"], json!(repl));
        assert_eq!(view["replaced_txid"], json!(orig));

        let non_string = seller_observation(Some(&json!({
            "txid": repl,
            "replaced_txid": {"nested": orig},
            "asset": "USDT",
        })));
        assert!(non_string.get("replaced_txid").is_none());
    }

    #[test]
    fn seller_observation_rejects_nested_and_wrong_scalar_values() {
        let view = seller_observation(Some(&json!({
            "txid": {"nested": "secret"},
            "observed_sats": "51637",
            "confirmations": [2],
            "amount_matched": "true",
            "observed_at": {"timestamp": "secret"},
            "disappeared": 0,
        })));
        assert_eq!(
            view,
            json!({
                "txid": null,
                "observed_sats": null,
                "confirmations": null,
                "amount_matched": null,
                "observed_at": null,
                "disappeared": null,
            })
        );
    }
}

/// A sealed pickup-details version row (§A1/§A3). Like the Locks
/// correlation row, this is internal state: it has NO `view()` — the
/// plaintext exists only inside `details_ciphertext`, and only the two
/// entitled reads (the seller's owner read and the paying buyer's reveal)
/// ever open the seal. A derived Debug prints bytes, never the secret.
#[derive(Debug, Clone, FromRow)]
pub struct PickupDetailsRow {
    pub aggregate_id: String,
    pub seller_pubky: String,
    pub version: i64,
    pub details_ciphertext: Vec<u8>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// The per-listing monotonic version counter in its own row (§A3): it
/// survives `pickup_details.clear`, so versions never restart and
/// terms-change detection cannot be fooled by a delete-and-recreate.
#[derive(Debug, Clone, FromRow)]
pub struct PickupVersionCounterRow {
    pub aggregate_id: String,
    pub seller_pubky: String,
    pub last_version: i64,
    /// Set by `pickup_details.clear`, reset by the next `set`: while set,
    /// retained versions are dispute exhibits, not current details.
    pub cleared_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

/// A sealed per-line pinned snapshot written inside `confirm_order`'s
/// receipt transaction (§A3): the details as shown at payment plus the
/// adapter that confirmed the payment. No `view()`: the buyer's reveal read
/// is the only open path, and it refuses snapshots pinned under
/// `payment.sandbox_advance` regardless of the current sandbox flag.
#[derive(Debug, Clone, FromRow)]
pub struct PickupLineSnapshotRow {
    pub order_id: Uuid,
    pub line_index: i32,
    pub listing_aggregate_id: String,
    pub version: i64,
    pub snapshot_ciphertext: Vec<u8>,
    pub confirming_adapter: String,
    pub created_at: DateTime<Utc>,
}

/// The pickup handover record (§A6): one row per order (PRIMARY KEY on
/// `order_id`), carrying who confirmed and the server instant. A
/// `confirmed_by = 'seller'` row is a seller-attested handover: reputation
/// counts the completion only on a buyer confirm or a dispute-free
/// auto-complete.
#[derive(Debug, Clone, FromRow)]
pub struct PickupHandoverRow {
    pub order_id: Uuid,
    pub confirmed_by: String,
    pub confirmed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct ReceiptRow {
    pub id: Uuid,
    pub order_id: Uuid,
    pub payment_id: Uuid,
    pub issuer_pubky: String,
    pub recipient_pubky: String,
    pub total_minor: i64,
    pub currency: String,
    pub exponent: i32,
    pub merchandise_total_minor: Option<i64>,
    pub merchandise_currency: Option<String>,
    pub merchandise_exponent: Option<i32>,
    pub content_hash: String,
    pub issued_at: DateTime<Utc>,
}

impl ReceiptRow {
    pub fn view(&self) -> Value {
        self.view_with_legacy_merchandise(false)
    }

    pub fn view_with_legacy_merchandise(&self, synthesize_legacy: bool) -> Value {
        let merchandise_total = self
            .merchandise_total_minor
            .map(|amount| {
                money_json(
                    amount,
                    self.merchandise_currency
                        .as_deref()
                        .unwrap_or(&self.currency),
                    self.merchandise_exponent.unwrap_or(self.exponent),
                )
            })
            .or_else(|| {
                synthesize_legacy
                    .then(|| money_json(self.total_minor, &self.currency, self.exponent))
            });
        json!({
            "id": self.id,
            "order_id": self.order_id,
            "payment_id": self.payment_id,
            "issuer_pubky": self.issuer_pubky,
            "recipient_pubky": self.recipient_pubky,
            "total": money_json(self.total_minor, &self.currency, self.exponent),
            "merchandise_total": merchandise_total,
            "content_hash": self.content_hash,
            "issued_at": format_timestamp(self.issued_at),
        })
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct ReviewRow {
    pub id: Uuid,
    pub order_id: Uuid,
    pub reviewer_pubky: String,
    pub reviewer_role: String,
    pub subject_pubky: String,
    /// The order line's listing this review rates (a seller's review of the
    /// buyer is keyed to the first line).
    pub listing_aggregate_id: String,
    pub rating: i32,
    pub text: String,
    /// The buyer's per-order seller ratings, identical on every item review
    /// of the order; NULL on seller reviews and on reviews without them.
    pub shipping: Option<i32>,
    pub communication: Option<i32>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// Set by `review.withdraw` when the reviewer removed the review from
    /// public view; `review.update` clears it. Only the reviewer's own views
    /// carry it.
    pub public_removed_at: Option<DateTime<Utc>>,
    /// Whether the order's reviews are still double-blind: a review window
    /// is open on the order and its reviews are not yet released. Computed
    /// by the query that read the row, never stored.
    pub withheld: bool,
}

impl ReviewRow {
    /// The review as the counterparty reads it once released. It never
    /// carries `public_removed`: a withdrawal is the author's own state.
    pub fn view(&self) -> Value {
        json!({
            "id": self.id,
            "reviewer_pubky": self.reviewer_pubky,
            "reviewer_role": self.reviewer_role,
            "subject_pubky": self.subject_pubky,
            "listing_aggregate_id": self.listing_aggregate_id,
            "rating": self.rating,
            "text": self.text,
            "shipping": self.shipping,
            "communication": self.communication,
            "created_at": format_timestamp(self.created_at),
            "updated_at": format_timestamp(self.updated_at),
        })
    }

    /// The review as its author sees it: [`Self::view`] plus
    /// `public_removed: true` while the review is withdrawn (omitted
    /// otherwise).
    pub fn own_view(&self) -> Value {
        let mut view = self.view();
        if self.public_removed_at.is_some() {
            view["public_removed"] = json!(true);
        }
        view
    }

    /// The review as `viewer` may read it. Until the order's reviews are
    /// released, a review by anyone else shows only that its role has
    /// submitted.
    pub fn view_for(&self, viewer: &str) -> Value {
        if self.withheld && self.reviewer_pubky != viewer {
            return json!({ "role": self.reviewer_role, "submitted": true });
        }
        if self.reviewer_pubky == viewer {
            return self.own_view();
        }
        self.view()
    }

    /// An order's reviews as `viewer` may read them: every readable review
    /// in order, and one `{role, submitted: true}` entry per withheld role,
    /// so the number of items a counterparty reviewed is not disclosed.
    pub fn views_for<'a>(reviews: impl IntoIterator<Item = &'a ReviewRow>, viewer: &str) -> Value {
        let mut withheld_roles: Vec<&str> = Vec::new();
        let mut views = Vec::new();
        for review in reviews {
            if review.withheld && review.reviewer_pubky != viewer {
                if withheld_roles.contains(&review.reviewer_role.as_str()) {
                    continue;
                }
                withheld_roles.push(&review.reviewer_role);
            }
            views.push(review.view_for(viewer));
        }
        Value::Array(views)
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct PaymentRow {
    pub id: Uuid,
    pub order_id: Uuid,
    pub buyer_pubky: String,
    pub seller_pubky: String,
    pub revision: i64,
    pub adapter: String,
    pub state: String,
    pub confirmations: i32,
    pub amount_minor: i64,
    pub currency: String,
    pub exponent: i32,
    pub merchandise_amount_minor: Option<i64>,
    pub merchandise_currency: Option<String>,
    pub merchandise_exponent: Option<i32>,
    /// Stamped by EVERY transition into `manual_review` (schema CHECK);
    /// cleared when the payment leaves the state. The two-business-day
    /// seller-response SLA and the seven-day inactivity clock read it.
    pub manual_review_entered_at: Option<DateTime<Utc>>,
    /// The SLA breach alert fires once per manual-review entry.
    pub manual_review_sla_alerted_at: Option<DateTime<Utc>>,
    /// The resolution record (all NULL until resolved, schema CHECK):
    /// the Idempotency-Key / reaper-minted key, the outcome, the basis,
    /// who resolved, and the validated external refund reference.
    pub resolution_id: Option<Uuid>,
    pub resolution_outcome: Option<String>,
    pub resolution_basis: Option<String>,
    pub resolved_at: Option<DateTime<Utc>>,
    pub resolved_by_pubky: Option<String>,
    /// The validated external refund reference. Never serialized on the
    /// payment projection (the order's `external_refund` carries it).
    pub refund_reference: Option<String>,
    /// Why a late or mismatched settlement sits in `manual_review`
    /// (`late_settlement` | `refund_required` | `amount_mismatch` |
    /// `unpinned_legacy`). Projected to both actors.
    pub review_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl PaymentRow {
    /// The participant-facing payment projection. The Locks bundle
    /// correlation, which ADR-0019 §8 forbids in exposed records (`access
    /// credentials or bundle_id`), no longer exists on the payment row at
    /// all: it lives encrypted in `payment_locks_correlations` and has no
    /// serialization path. The resolution outcome/basis ARE rendered
    /// (design §B.9 r12: projections distinguish a resolved payment from a
    /// naturally confirmed/expired one); the refund reference is not — the
    /// order's `external_refund` carries it to both participants.
    pub fn projection(&self) -> Value {
        self.projection_with_legacy_merchandise(false)
    }

    pub fn projection_with_legacy_merchandise(&self, synthesize_legacy: bool) -> Value {
        let merchandise_amount = self
            .merchandise_amount_minor
            .map(|amount| {
                money_json(
                    amount,
                    self.merchandise_currency
                        .as_deref()
                        .unwrap_or(&self.currency),
                    self.merchandise_exponent.unwrap_or(self.exponent),
                )
            })
            .or_else(|| {
                synthesize_legacy
                    .then(|| money_json(self.amount_minor, &self.currency, self.exponent))
            });
        json!({
            "id": self.id,
            "order_id": self.order_id,
            "buyer_pubky": self.buyer_pubky,
            "seller_pubky": self.seller_pubky,
            "revision": self.revision,
            "adapter": self.adapter,
            "state": self.state,
            "confirmations": self.confirmations,
            "amount": money_json(self.amount_minor, &self.currency, self.exponent),
            "merchandise_amount": merchandise_amount,
            "resolution_outcome": self.resolution_outcome,
            "resolution_basis": self.resolution_basis,
            "resolved_at": self.resolved_at.map(format_timestamp),
            "review_reason": self.review_reason,
            "created_at": format_timestamp(self.created_at),
            "updated_at": format_timestamp(self.updated_at),
        })
    }

    /// Adds the manual-review window entry only for the listing seller.
    pub fn projection_for_actor(&self, actor: &str) -> Value {
        self.projection_for_actor_with_legacy_merchandise(actor, false)
    }

    pub fn projection_for_actor_with_legacy_merchandise(
        &self,
        actor: &str,
        synthesize_legacy: bool,
    ) -> Value {
        let mut view = self.projection_with_legacy_merchandise(synthesize_legacy);
        if actor == self.seller_pubky {
            view["manual_review_entered_at"] =
                self.manual_review_entered_at.map(format_timestamp).into();
        }
        view
    }
}

/// The encrypted correlation between a payment/order and a Locks
/// verification lifecycle (ADR-0019 §7). This row is internal state: it has
/// no `view()`/`projection()` on purpose — no read projection, command
/// result, log, or metric serializes it, and the bundle id exists only as
/// `bundle_id_ciphertext`.
#[derive(Debug, Clone, FromRow)]
pub struct LocksCorrelationRow {
    pub id: Uuid,
    pub payment_id: Uuid,
    pub order_id: Uuid,
    pub buyer_pubky: String,
    pub creator_pubky: String,
    pub lock_resource_hash: String,
    pub amount_minor: i64,
    pub asset: String,
    pub exponent: i32,
    pub policy_version: i32,
    pub bundle_id_ciphertext: Vec<u8>,
    pub bundle_lookup_token: Vec<u8>,
    pub verification_state: String,
    pub window_expires_at: DateTime<Utc>,
    pub last_checked_at: Option<DateTime<Utc>>,
    pub last_observed_status: Option<String>,
    pub completed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// A delivered notification (outbox consumer row). Notifications are
/// immutable delivery records, not revisioned aggregates: there is no
/// notification command surface yet, so the projection carries no revision.
#[derive(Debug, Clone, FromRow)]
pub struct NotificationRow {
    pub id: Uuid,
    pub recipient_pubky: String,
    pub actor_pubky: String,
    #[sqlx(rename = "type")]
    pub notification_type: String,
    pub aggregate_id: String,
    /// Optional monetary context in the projections' money JSON shape,
    /// present only where the recipient already sees the figure in a
    /// role-scoped projection (ADR-0019 §8). NULL on rows delivered before
    /// amounts existed.
    pub amount: Option<Value>,
    pub created_at: DateTime<Utc>,
    pub read_at: Option<DateTime<Utc>>,
    /// `shipping`, `pickup` or `digital` for a notification about an order
    /// the recipient is party to; NULL otherwise. Lets a client word
    /// `order_delivered` for a download rather than a parcel.
    pub order_fulfillment: Option<String>,
    /// Why a `bitcoin_manual_review` notification was sent (migration
    /// 0048); NULL on every other type.
    pub review_reason: Option<String>,
}

impl NotificationRow {
    pub fn view(&self) -> Value {
        json!({
            "id": self.id,
            "recipient_pubky": self.recipient_pubky,
            "actor_pubky": self.actor_pubky,
            "type": self.notification_type,
            "aggregate_id": self.aggregate_id,
            "amount": self.amount,
            "created_at": format_timestamp(self.created_at),
            "read_at": self.read_at.map(format_timestamp),
            "order_fulfillment": self.order_fulfillment,
            "review_reason": self.review_reason,
        })
    }
}

pub fn money_json(amount_minor: i64, currency: &str, exponent: i32) -> Value {
    json!({
        "amount_minor": amount_minor,
        "currency": currency,
        "exponent": exponent,
    })
}
