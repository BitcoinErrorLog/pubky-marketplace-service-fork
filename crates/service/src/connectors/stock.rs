//! Store stock into Pubky listing stock, through the existing
//! `inventory.adjust` handler.
//!
//! The store is the source of truth for stock a connector maps. A stock
//! level for a mapped variant becomes a delta against the listing's
//! `available` quantity and goes through the same handler a seller's own
//! automation uses: same validation, same revision check, same idempotency
//! table, same `inventory.adjusted` event. Only the per-seller rate bucket is
//! skipped: it budgets the seller's own bearer-session requests, and the worker
//! is paced by its own queue and backoff. The worker acts as the connection's seller
//! through an in-process session that carries only the inventory capability;
//! no seller bearer exists or is stored.
//!
//! Only mapped variants are applied. A listing the connection maps to exactly
//! one store variant (every `split` connection, and a `native` listing with a
//! single variant) syncs at listing level. A `native` listing mapped to several
//! store variants needs per-variant stock and goes through
//! [`VariantInventory`]. The default, [`ServiceVariantInventory`], addresses the
//! Pubky variant row (`inventory.adjust` with a `variant` selector, the delta
//! being the target minus that variant's own `available`) when the service has
//! per-variant inventory (`listing_variant_inventory`, migration 0070 of the
//! variant-inventory work), and otherwise skips the listing
//! (`multi_variant_listing`), which is safe. [`NoVariantInventory`] always skips.
//!
//! A stock change that names a variant the service cannot address (the mapping
//! has no Pubky variant id, the variant is no longer on the listing, or the
//! service answers `variant_required` / `variant_assertion_mismatch`) is a
//! permanent mapping error, never a retry: the event settles as
//! `variant_mapping_error` and the seller gets one alert per variant to re-map.
//!
//! A store variant sold without a stock limit (untracked, or kept on sale at
//! zero: print-on-demand) makes the mapped Pubky row made to order
//! ([`apply_made_to_order`]), so it never sells out on Pubky. A later stock
//! level for it, once the merchant tracks it again, switches the row back to
//! the store's count ([`apply_stock_level`]). Both go through
//! [`crate::inventory::set_stock_tracking`], which is idempotent, so a
//! replayed webhook or a repeated poll changes nothing.

use axum::body::Bytes;
use axum::http::StatusCode;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use async_trait::async_trait;

use crate::auth::{Actor, AuthSession, INVENTORY_SERVICE_SCOPE};
use crate::AppState;

use super::store::{self, ConnectionRow, MappingRow};

#[derive(Debug, PartialEq, Eq)]
pub enum StockOutcome {
    /// The listing's stock was moved by `delta`.
    Applied { delta: i64 },
    /// The listing already shows this level.
    Unchanged,
    /// The same event or plan was applied before.
    AlreadyApplied,
    /// Nothing to do, for a stated reason.
    Ignored(&'static str),
    /// Try again later: a concurrent change or a rate limit.
    Retry(String),
    /// The store variant cannot be addressed on the Pubky side (a stale or
    /// incomplete mapping). Permanent until the seller re-maps: the framework
    /// raises an alert and never retries.
    MappingError(&'static str),
    /// The row switched between counted and made-to-order stock.
    Switched { made_to_order: bool },
}

/// Required pre-read fence for catalog-originated stock writes. Carrying a
/// non-optional `expected_revision` and atomic `CatalogStockFence` ensures a
/// catalog poll can never degrade into an unfenced current-revision write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogStockWriteFence {
    pub catalog_fence: crate::inventory::CatalogStockFence,
    pub expected_revision: i64,
}

/// Mandatory fence for every connector stock write (catalog poll OR inbound
/// webhook). Eliminates any unfenced connector stock write path at compile time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StockWriteFence {
    Catalog(CatalogStockWriteFence),
    Webhook(crate::inventory::WebhookStockFence),
}

impl StockWriteFence {
    fn webhook(
        connection: &ConnectionRow,
        mapping: &MappingRow,
        mapping_id: Option<uuid::Uuid>,
        event_order: Option<(chrono::DateTime<chrono::Utc>, i64)>,
    ) -> Self {
        Self::Webhook(crate::inventory::WebhookStockFence {
            connection_id: connection.id,
            mapping_id,
            listing_id: mapping.listing_id.clone(),
            variant_id: mapping.variant_id.clone(),
            provider_product_id: mapping.provider_product_id.clone(),
            provider_variant_id: mapping.provider_variant_id.clone(),
            event_order,
        })
    }

    fn expected_revision(&self) -> Option<i64> {
        match self {
            Self::Catalog(c) => Some(c.expected_revision),
            Self::Webhook(_) => None,
        }
    }

    fn to_inventory_fence(&self) -> crate::inventory::ConnectorStockFence {
        match self {
            Self::Catalog(c) => {
                crate::inventory::ConnectorStockFence::Catalog(c.catalog_fence.clone())
            }
            Self::Webhook(w) => crate::inventory::ConnectorStockFence::Webhook(w.clone()),
        }
    }
}

/// One store variant's sellable stock, to be applied to the Pubky variant it
/// is mapped to.
#[derive(Debug, Clone)]
pub struct VariantStockRequest<'a> {
    pub connection: &'a ConnectionRow,
    /// The mapping row: `listing_id` and `variant_id` name the Pubky side.
    pub mapping: &'a MappingRow,
    /// What the store can sell now (never negative).
    pub available: i64,
    /// The provider's webhook event id, or `None` for a poll. Use it as the
    /// adjustment's external reference so a replay cannot apply twice.
    pub event_id: Option<&'a str>,
    /// Mandatory connector stock-write fence enforced inside the inventory
    /// mutation transaction.
    pub fence: &'a StockWriteFence,
}

/// Where per-variant store stock lands. The service has listing-level
/// inventory only today, so the default skips it. When per-variant inventory
/// exists, implement this once (set the Pubky variant's available quantity to
/// `available` through the new per-variant adjust path, idempotent on the
/// request's key) and pass it to
/// [`super::ConnectorRuntime::with_variant_inventory`]; nothing else in the
/// connector changes.
#[async_trait]
pub trait VariantInventory: Send + Sync + 'static {
    async fn apply_variant_stock(
        &self,
        state: &AppState,
        request: VariantStockRequest<'_>,
    ) -> Result<StockOutcome, sqlx::Error>;
}

/// The default: no per-variant stock exists, so a listing mapped to several
/// store variants is skipped.
pub struct NoVariantInventory;

#[async_trait]
impl VariantInventory for NoVariantInventory {
    async fn apply_variant_stock(
        &self,
        _state: &AppState,
        _request: VariantStockRequest<'_>,
    ) -> Result<StockOutcome, sqlx::Error> {
        Ok(StockOutcome::Ignored("multi_variant_listing"))
    }
}

fn worker_session(seller_pubky: &str) -> AuthSession {
    AuthSession {
        actor: Actor(seller_pubky.to_string()),
        capabilities: format!("{INVENTORY_SERVICE_SCOPE}:rw"),
        token_hash: Sha256::digest(format!("connector-worker|stock|{seller_pubky}").as_bytes())
            .to_vec(),
    }
}

/// Applies a webhook-originated store stock level to the mapped listing while
/// atomically validating the live connection + mapping row and bumping
/// `stock_epoch` inside the inventory mutation transaction. `event_id` is the
/// provider's event id for a webhook (it also becomes the adjustment's
/// external reference, so a replay can never apply twice).
pub async fn apply_stock_level(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
    level: i64,
    event_id: Option<&str>,
) -> Result<StockOutcome, sqlx::Error> {
    let fence = StockWriteFence::webhook(connection, mapping, None, None);
    apply_stock_level_inner(state, connection, mapping, level, event_id, &fence).await
}

/// Same as [`apply_stock_level`], additionally pinning the exact
/// `connector_variant_map.id` UUID loaded by the webhook handler so even a
/// delete-and-recreate mapping replacement fences out the stale webhook.
pub async fn apply_stock_level_for_webhook(
    state: &AppState,
    connection: &ConnectionRow,
    live: &store::LiveMappingRow,
    level: i64,
    event_id: Option<&str>,
) -> Result<StockOutcome, sqlx::Error> {
    apply_stock_level_for_webhook_event(state, connection, live, level, event_id, None).await
}

/// Same as [`apply_stock_level_for_webhook`], additionally enforcing a
/// monotonic `(stock_observed_at, arrival_seq)` inbound-event watermark so a
/// delayed retry of an older absolute-stock webhook cannot overwrite a newer
/// webhook.
pub async fn apply_stock_level_for_webhook_event(
    state: &AppState,
    connection: &ConnectionRow,
    live: &store::LiveMappingRow,
    level: i64,
    event_id: Option<&str>,
    event_order: Option<(chrono::DateTime<chrono::Utc>, i64)>,
) -> Result<StockOutcome, sqlx::Error> {
    let fence = StockWriteFence::webhook(connection, &live.mapping, Some(live.id), event_order);
    apply_stock_level_inner(state, connection, &live.mapping, level, event_id, &fence).await
}

const MAX_CATALOG_REBASE_ATTEMPTS: usize = 3;

enum RebaseOutcome {
    Rebased(CatalogStockWriteFence),
    Stale,
    RevisionConflict,
}

async fn rebase_catalog_fence(
    pool: &sqlx::PgPool,
    seller_pubky: &str,
    fence: &CatalogStockWriteFence,
) -> Result<RebaseOutcome, sqlx::Error> {
    #[derive(sqlx::FromRow)]
    struct RebaseRow {
        stock_epoch: i64,
        webhook_revision_bumps: i64,
        server_revision: i64,
        last_webhook_received_at: Option<chrono::DateTime<chrono::Utc>>,
        last_webhook_arrival_seq: Option<i64>,
        last_catalog_observed_at: Option<chrono::DateTime<chrono::Utc>>,
        last_catalog_observed_seq: i64,
    }
    let row: Option<RebaseRow> = sqlx::query_as(
        "SELECT m.stock_epoch, m.webhook_revision_bumps, l.server_revision, \
                m.last_webhook_received_at, m.last_webhook_arrival_seq, \
                m.last_catalog_observed_at, m.last_catalog_observed_seq \
         FROM connector_variant_map m \
         JOIN listings l \
           ON l.seller_pubky = $3 AND l.listing_id = m.listing_id AND l.deleted_at IS NULL \
         WHERE m.id = $1 AND m.connection_id = $2",
    )
    .bind(fence.catalog_fence.mapping_id)
    .bind(fence.catalog_fence.connection_id)
    .bind(seller_pubky)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(RebaseOutcome::Stale);
    };
    if crate::inventory::catalog_superseded_by_catalog(
        row.last_catalog_observed_at,
        row.last_catalog_observed_seq,
        fence.catalog_fence.observed_at,
        fence.catalog_fence.observed_seq,
    ) || crate::inventory::catalog_superseded_by_webhook(
        row.last_webhook_received_at,
        row.last_webhook_arrival_seq,
        fence.catalog_fence.observed_at,
        fence.catalog_fence.observed_seq,
    ) {
        return Ok(RebaseOutcome::Stale);
    }
    if row.stock_epoch != fence.catalog_fence.stock_epoch
        && !crate::inventory::webhook_strictly_older_than_catalog(
            row.last_webhook_received_at,
            row.last_webhook_arrival_seq,
            fence.catalog_fence.observed_at,
            fence.catalog_fence.observed_seq,
        )
    {
        return Ok(RebaseOutcome::Stale);
    }
    // Rebase ONLY if every intervening `listings.server_revision` increment was
    // performed by older webhooks on this exact mapping. Any seller adjustment,
    // order reservation, or sibling-variant write leaves an unaccounted
    // revision increment and must fail closed as `RevisionConflict`.
    if !crate::inventory::catalog_revisions_accounted_by_webhooks(
        fence.expected_revision,
        row.server_revision,
        fence.catalog_fence.webhook_revision_bumps,
        row.webhook_revision_bumps,
    ) {
        return Ok(RebaseOutcome::RevisionConflict);
    }
    let mut rebased = fence.clone();
    rebased.catalog_fence.stock_epoch = row.stock_epoch;
    rebased.catalog_fence.webhook_revision_bumps = row.webhook_revision_bumps;
    rebased.expected_revision = row.server_revision;
    Ok(RebaseOutcome::Rebased(rebased))
}

/// Applies a catalog-polled stock level strictly fenced on connection walk
/// generation, exact mapping identity/epoch/webhook-revision-bumps, pre-read
/// `(observed_at, observed_seq)`, and pre-read `expected_revision` inside the
/// inventory mutation transaction. When ONLY older delayed webhooks on this
/// exact mapping bumped `stock_epoch`/`server_revision` while this
/// authoritative catalog read was in flight, rebases `(stock_epoch,
/// webhook_revision_bumps, expected_revision)` in place up to
/// [`MAX_CATALOG_REBASE_ATTEMPTS`] while preserving the original
/// `(walk_generation, observed_at, observed_seq)`.
pub async fn apply_stock_level_fenced(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
    level: i64,
    fence: &CatalogStockWriteFence,
) -> Result<StockOutcome, sqlx::Error> {
    let mut current = fence.clone();
    for attempt in 0..=MAX_CATALOG_REBASE_ATTEMPTS {
        let wrapped = StockWriteFence::Catalog(current.clone());
        let outcome =
            apply_stock_level_inner(state, connection, mapping, level, None, &wrapped).await?;
        if matches!(&outcome, StockOutcome::Retry(code) if code == "catalog_rebase_required")
            && attempt < MAX_CATALOG_REBASE_ATTEMPTS
        {
            match rebase_catalog_fence(&state.pool, &connection.seller_pubky, &current).await? {
                RebaseOutcome::Rebased(rebased) => {
                    current = rebased;
                    continue;
                }
                RebaseOutcome::Stale => return Ok(StockOutcome::Ignored("catalog_fence_stale")),
                RebaseOutcome::RevisionConflict => {
                    return Ok(StockOutcome::Retry("revision_conflict".to_string()));
                }
            }
        }
        return Ok(outcome);
    }
    unreachable!("loop always returns on attempt == MAX_CATALOG_REBASE_ATTEMPTS")
}

async fn apply_stock_level_inner(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
    level: i64,
    event_id: Option<&str>,
    fence: &StockWriteFence,
) -> Result<StockOutcome, sqlx::Error> {
    if let Ok(row) = tracking_row(state, connection, mapping).await? {
        if row_is_made_to_order(state, connection, mapping, row.as_deref()).await? {
            return switch_tracking(
                state,
                connection,
                mapping,
                row.as_deref(),
                crate::inventory::StockTracking::Counted(level.max(0)),
                fence,
            )
            .await;
        }
    }
    // A listing that tracks stock per variant is always addressed by variant,
    // even when the seller mapped only one store variant to it: its listing
    // `available` is the sum across sizes, and the service refuses an
    // `inventory.adjust` without a variant on it.
    let per_variant =
        store::mapping_count_for_listing(&state.pool, connection.id, &mapping.listing_id).await?
            > 1
            || listing_tracks_variants(state, &connection.seller_pubky, &mapping.listing_id)
                .await?;
    let outcome = if per_variant {
        match state.connectors.as_ref() {
            Some(runtime) => {
                runtime
                    .variant_inventory
                    .apply_variant_stock(
                        state,
                        VariantStockRequest {
                            connection,
                            mapping,
                            available: level.max(0),
                            event_id,
                            fence,
                        },
                    )
                    .await?
            }
            None => StockOutcome::Ignored("multi_variant_listing"),
        }
    } else {
        apply_listing_stock(state, connection, mapping, level, event_id, fence).await?
    };
    if let StockOutcome::MappingError(reason) = &outcome {
        raise_mapping_alert(state, connection, mapping, reason).await?;
    }
    Ok(outcome)
}

/// Makes the mapped Pubky row made to order from a webhook while atomically
/// validating the live connection + mapping row and bumping `stock_epoch`
/// inside the inventory mutation transaction.
pub async fn apply_made_to_order(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
) -> Result<StockOutcome, sqlx::Error> {
    let fence = StockWriteFence::webhook(connection, mapping, None, None);
    apply_made_to_order_inner(state, connection, mapping, &fence).await
}

/// Same as [`apply_made_to_order`], additionally pinning the exact
/// `connector_variant_map.id` UUID loaded by the webhook handler.
pub async fn apply_made_to_order_for_webhook(
    state: &AppState,
    connection: &ConnectionRow,
    live: &store::LiveMappingRow,
) -> Result<StockOutcome, sqlx::Error> {
    apply_made_to_order_for_webhook_event(state, connection, live, None).await
}

/// Same as [`apply_made_to_order_for_webhook`], additionally enforcing a
/// monotonic `(stock_observed_at, arrival_seq)` inbound-event watermark so a
/// delayed retry cannot overwrite a newer authoritative stock webhook.
pub async fn apply_made_to_order_for_webhook_event(
    state: &AppState,
    connection: &ConnectionRow,
    live: &store::LiveMappingRow,
    event_order: Option<(chrono::DateTime<chrono::Utc>, i64)>,
) -> Result<StockOutcome, sqlx::Error> {
    let fence = StockWriteFence::webhook(connection, &live.mapping, Some(live.id), event_order);
    apply_made_to_order_inner(state, connection, &live.mapping, &fence).await
}

/// Makes the mapped Pubky row made to order while atomically enforcing a
/// catalog-poll fence inside `inventory::set_stock_tracking_fenced`, rebasing
/// in place if an older delayed webhook raced with this authoritative catalog
/// read.
pub async fn apply_made_to_order_fenced(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
    fence: &CatalogStockWriteFence,
) -> Result<StockOutcome, sqlx::Error> {
    let mut current = fence.clone();
    for attempt in 0..=MAX_CATALOG_REBASE_ATTEMPTS {
        let wrapped = StockWriteFence::Catalog(current.clone());
        let outcome = apply_made_to_order_inner(state, connection, mapping, &wrapped).await?;
        if matches!(&outcome, StockOutcome::Retry(code) if code == "catalog_rebase_required")
            && attempt < MAX_CATALOG_REBASE_ATTEMPTS
        {
            match rebase_catalog_fence(&state.pool, &connection.seller_pubky, &current).await? {
                RebaseOutcome::Rebased(rebased) => {
                    current = rebased;
                    continue;
                }
                RebaseOutcome::Stale => return Ok(StockOutcome::Ignored("catalog_fence_stale")),
                RebaseOutcome::RevisionConflict => {
                    return Ok(StockOutcome::Retry("revision_conflict".to_string()));
                }
            }
        }
        return Ok(outcome);
    }
    unreachable!("loop always returns on attempt == MAX_CATALOG_REBASE_ATTEMPTS")
}

async fn apply_made_to_order_inner(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
    fence: &StockWriteFence,
) -> Result<StockOutcome, sqlx::Error> {
    let row = match tracking_row(state, connection, mapping).await? {
        Ok(row) => row,
        Err(outcome) => return Ok(outcome),
    };
    switch_tracking(
        state,
        connection,
        mapping,
        row.as_deref(),
        crate::inventory::StockTracking::MadeToOrder,
        fence,
    )
    .await
}

/// The Pubky row a tracking switch addresses: the mapping's variant on a
/// listing that tracks stock per variant, the listing's one row otherwise
/// (`None`). A listing that sells one total but is mapped to several store
/// variants cannot say which variant is made to order, so it is skipped like
/// its stock levels are.
async fn tracking_row(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
) -> Result<Result<Option<String>, StockOutcome>, sqlx::Error> {
    if listing_tracks_variants(state, &connection.seller_pubky, &mapping.listing_id).await? {
        if mapping.variant_id.is_empty() {
            return Ok(Err(StockOutcome::MappingError("variant_required")));
        }
        return Ok(Ok(Some(mapping.variant_id.clone())));
    }
    if store::mapping_count_for_listing(&state.pool, connection.id, &mapping.listing_id).await? > 1
    {
        return Ok(Err(StockOutcome::Ignored("multi_variant_listing")));
    }
    Ok(Ok(None))
}

async fn row_is_made_to_order(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
    variant: Option<&str>,
) -> Result<bool, sqlx::Error> {
    let aggregate = marketplace_domain::ids::listing_aggregate_id(
        &connection.seller_pubky,
        &mapping.listing_id,
    );
    let flag: Option<bool> = sqlx::query_scalar(
        "SELECT made_to_order FROM listing_variant_inventory \
         WHERE listing_aggregate_id = $1 AND variant_id = $2",
    )
    .bind(&aggregate)
    .bind(variant.unwrap_or(crate::variant_stock::IMPLICIT_VARIANT_ID))
    .fetch_optional(&state.pool)
    .await?;
    Ok(flag.unwrap_or(false))
}

async fn switch_tracking(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
    variant: Option<&str>,
    tracking: crate::inventory::StockTracking,
    fence: &StockWriteFence,
) -> Result<StockOutcome, sqlx::Error> {
    use crate::inventory::TrackingOutcome;
    let inv_fence = fence.to_inventory_fence();
    let outcome = crate::inventory::set_stock_tracking_fenced(
        &state.pool,
        &connection.seller_pubky,
        &mapping.listing_id,
        variant,
        tracking,
        fence.expected_revision(),
        Some(&inv_fence),
        state.clock.now(),
    )
    .await?;
    let outcome = match outcome {
        TrackingOutcome::Switched { .. } => StockOutcome::Switched {
            made_to_order: tracking == crate::inventory::StockTracking::MadeToOrder,
        },
        TrackingOutcome::Unchanged => StockOutcome::Unchanged,
        TrackingOutcome::StaleRevision => StockOutcome::Retry("revision_conflict".to_string()),
        TrackingOutcome::RebaseRequired => {
            StockOutcome::Retry("catalog_rebase_required".to_string())
        }
        TrackingOutcome::FenceSuperseded => StockOutcome::Ignored("catalog_fence_stale"),
        TrackingOutcome::MappingStale => StockOutcome::Ignored("unmapped_variant"),
        TrackingOutcome::WebhookSuperseded => StockOutcome::Ignored("superseded_stock_webhook"),
        TrackingOutcome::ListingNotFound => StockOutcome::Ignored("listing_not_found"),
        TrackingOutcome::VariantRequired => StockOutcome::MappingError("variant_required"),
        TrackingOutcome::VariantNotFound => StockOutcome::MappingError("variant_not_found"),
    };
    if let StockOutcome::MappingError(reason) = &outcome {
        raise_mapping_alert(state, connection, mapping, reason).await?;
    }
    Ok(outcome)
}

async fn raise_mapping_alert(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
    reason: &str,
) -> Result<(), sqlx::Error> {
    store::raise_alert(
        &state.pool,
        state.clock.now(),
        connection,
        store::AlertKind::VariantMappingError,
        None,
        &format!(
            "The store changed the stock of a variant Pubky cannot address ({reason}): listing {} \
             variant {:?}, store variant {}. Re-map it to one of the listing's current variants.",
            mapping.listing_id, mapping.variant_id, mapping.provider_variant_id
        ),
        &format!(
            "variant-mapping|{}|{}|{}|{reason}",
            connection.id, mapping.listing_id, mapping.variant_id
        ),
    )
    .await
}

async fn listing_tracks_variants(
    state: &AppState,
    seller_pubky: &str,
    listing_id: &str,
) -> Result<bool, sqlx::Error> {
    let aggregate = marketplace_domain::ids::listing_aggregate_id(seller_pubky, listing_id);
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM listing_variant_inventory \
         WHERE listing_aggregate_id = $1 AND variant_id <> '')",
    )
    .bind(&aggregate)
    .fetch_one(&state.pool)
    .await
}

async fn classify_catalog_revision_mismatch(
    pool: &sqlx::PgPool,
    fence: &CatalogStockWriteFence,
    current_revision: i64,
) -> Result<StockOutcome, sqlx::Error> {
    #[derive(sqlx::FromRow)]
    struct MapEpochRow {
        stock_epoch: i64,
        webhook_revision_bumps: i64,
        last_webhook_received_at: Option<chrono::DateTime<chrono::Utc>>,
        last_webhook_arrival_seq: Option<i64>,
        last_catalog_observed_at: Option<chrono::DateTime<chrono::Utc>>,
        last_catalog_observed_seq: i64,
    }
    let row: Option<MapEpochRow> = sqlx::query_as(
        "SELECT stock_epoch, webhook_revision_bumps, \
                last_webhook_received_at, last_webhook_arrival_seq, \
                last_catalog_observed_at, last_catalog_observed_seq \
         FROM connector_variant_map \
         WHERE id = $1 AND connection_id = $2",
    )
    .bind(fence.catalog_fence.mapping_id)
    .bind(fence.catalog_fence.connection_id)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(StockOutcome::Ignored("catalog_fence_stale"));
    };
    if crate::inventory::catalog_superseded_by_catalog(
        row.last_catalog_observed_at,
        row.last_catalog_observed_seq,
        fence.catalog_fence.observed_at,
        fence.catalog_fence.observed_seq,
    ) || crate::inventory::catalog_superseded_by_webhook(
        row.last_webhook_received_at,
        row.last_webhook_arrival_seq,
        fence.catalog_fence.observed_at,
        fence.catalog_fence.observed_seq,
    ) {
        return Ok(StockOutcome::Ignored("catalog_fence_stale"));
    }
    if row.stock_epoch != fence.catalog_fence.stock_epoch {
        if !crate::inventory::webhook_strictly_older_than_catalog(
            row.last_webhook_received_at,
            row.last_webhook_arrival_seq,
            fence.catalog_fence.observed_at,
            fence.catalog_fence.observed_seq,
        ) {
            return Ok(StockOutcome::Ignored("catalog_fence_stale"));
        }
        if crate::inventory::catalog_revisions_accounted_by_webhooks(
            fence.expected_revision,
            current_revision,
            fence.catalog_fence.webhook_revision_bumps,
            row.webhook_revision_bumps,
        ) {
            return Ok(StockOutcome::Retry("catalog_rebase_required".to_string()));
        }
        return Ok(StockOutcome::Retry("revision_conflict".to_string()));
    }
    Ok(StockOutcome::Retry("revision_conflict".to_string()))
}

/// Listing-level stock: the listing's `available` is the figure the store's
/// level is compared with.
async fn apply_listing_stock(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
    level: i64,
    event_id: Option<&str>,
    fence: &StockWriteFence,
) -> Result<StockOutcome, sqlx::Error> {
    let listing: Option<(i64, i64)> = sqlx::query_as(
        "SELECT server_revision, available_quantity FROM listings \
         WHERE seller_pubky = $1 AND listing_id = $2 AND deleted_at IS NULL",
    )
    .bind(&connection.seller_pubky)
    .bind(&mapping.listing_id)
    .fetch_optional(&state.pool)
    .await?;
    let Some((revision, available)) = listing else {
        return Ok(StockOutcome::Ignored("listing_not_found"));
    };
    let target_revision = match fence {
        StockWriteFence::Catalog(c) => {
            if revision != c.expected_revision {
                return classify_catalog_revision_mismatch(&state.pool, c, revision).await;
            }
            c.expected_revision
        }
        StockWriteFence::Webhook(_) => revision,
    };
    send_adjust(
        state,
        connection,
        mapping,
        target_revision,
        level.max(0) - available,
        event_id,
        None,
        fence,
    )
    .await
}

/// Sends one `inventory.adjust` of `delta`, addressed to a variant when
/// `variant` names one, and classifies the answer.
#[allow(clippy::too_many_arguments)]
async fn send_adjust(
    state: &AppState,
    connection: &ConnectionRow,
    mapping: &MappingRow,
    revision: i64,
    delta: i64,
    event_id: Option<&str>,
    variant: Option<&str>,
    fence: &StockWriteFence,
) -> Result<StockOutcome, sqlx::Error> {
    if delta == 0 {
        match fence {
            StockWriteFence::Webhook(wf) => {
                match crate::inventory::bump_webhook_mapping_epoch_if_live(&state.pool, wf).await? {
                    crate::inventory::ConnectorFenceOutcome::Valid => {}
                    crate::inventory::ConnectorFenceOutcome::WebhookSuperseded => {
                        return Ok(StockOutcome::Ignored("superseded_stock_webhook"));
                    }
                    crate::inventory::ConnectorFenceOutcome::MappingStale
                    | crate::inventory::ConnectorFenceOutcome::CatalogStale
                    | crate::inventory::ConnectorFenceOutcome::CatalogRebaseRequired
                    | crate::inventory::ConnectorFenceOutcome::RevisionConflict => {
                        return Ok(StockOutcome::Ignored("unmapped_variant"));
                    }
                }
            }
            StockWriteFence::Catalog(cf) => {
                match crate::inventory::record_catalog_observation_if_live(
                    &state.pool,
                    &cf.catalog_fence,
                    &connection.seller_pubky,
                    cf.expected_revision,
                )
                .await?
                {
                    crate::inventory::ConnectorFenceOutcome::Valid => {}
                    crate::inventory::ConnectorFenceOutcome::CatalogRebaseRequired => {
                        return Ok(StockOutcome::Retry("catalog_rebase_required".to_string()));
                    }
                    crate::inventory::ConnectorFenceOutcome::RevisionConflict => {
                        return Ok(StockOutcome::Retry("revision_conflict".to_string()));
                    }
                    crate::inventory::ConnectorFenceOutcome::CatalogStale
                    | crate::inventory::ConnectorFenceOutcome::MappingStale
                    | crate::inventory::ConnectorFenceOutcome::WebhookSuperseded => {
                        return Ok(StockOutcome::Ignored("catalog_fence_stale"));
                    }
                }
            }
        }
        return Ok(StockOutcome::Unchanged);
    }
    if delta.unsigned_abs() > 1_000_000 {
        return Ok(StockOutcome::Ignored("delta_out_of_range"));
    }
    let request = adjust_request(connection, mapping, revision, delta, event_id, variant);
    let body = Bytes::from(serde_json::to_vec(&request).expect("adjust request serializes"));
    let response = crate::inventory::adjust_inventory_for_fenced(
        state,
        &worker_session(&connection.seller_pubky),
        Ok(body),
        false,
        Some(fence.to_inventory_fence()),
    )
    .await;
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap_or_default();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let code = parsed
        .pointer("/error/code")
        .and_then(Value::as_str)
        .unwrap_or_default();
    Ok(classify_adjust(status, code, delta))
}

/// The `inventory.adjust` body for a stock change. A variant-addressed one
/// carries the Pubky variant id as the selector the service resolves against
/// the listing's variant rows.
fn adjust_request(
    connection: &ConnectionRow,
    mapping: &MappingRow,
    revision: i64,
    delta: i64,
    event_id: Option<&str>,
    variant: Option<&str>,
) -> Value {
    let key = super::deterministic_uuid(&format!(
        "connector-stock|{}|{}|{}|{revision}|{delta}",
        connection.id,
        variant.unwrap_or("-"),
        event_id.unwrap_or("poll"),
    ));
    let mut request = json!({
        "schema_version": 1,
        "kind": "inventory.adjust",
        "aggregate_id": marketplace_domain::ids::listing_aggregate_id(
            &connection.seller_pubky,
            &mapping.listing_id,
        ),
        "listing_id": mapping.listing_id,
        "expected_revision": revision,
        "delta": delta,
        "idempotency_key": key,
    });
    if let Some(variant) = variant {
        request["variant"] = json!({ "id": variant });
    }
    if let Some(event_id) = event_id {
        request["external_ref"] = json!({
            "channel": connection.provider,
            "external_id": event_id,
        });
    }
    request
}

/// What the service's answer to an adjust means. `variant_required` and
/// `variant_assertion_mismatch` say the mapping names no row the service has
/// (stale or missing): permanent, so a mapping error, not a retry.
fn classify_adjust(status: StatusCode, code: &str, delta: i64) -> StockOutcome {
    match (status, code) {
        (StatusCode::OK, _) => StockOutcome::Applied { delta },
        (_, "external_reference_conflict") => StockOutcome::AlreadyApplied,
        (_, "catalog_fence_stale") => StockOutcome::Ignored("catalog_fence_stale"),
        (_, "mapping_stale") => StockOutcome::Ignored("unmapped_variant"),
        (_, "webhook_superseded") => StockOutcome::Ignored("superseded_stock_webhook"),
        (_, "listing_not_found") => StockOutcome::Ignored("listing_not_found"),
        (_, "variant_required") => StockOutcome::MappingError("variant_required"),
        (_, "variant_assertion_mismatch") => {
            StockOutcome::MappingError("variant_assertion_mismatch")
        }
        // The row became made to order after it was read; the retry switches
        // it back to the store's count.
        (
            _,
            "revision_conflict" | "catalog_rebase_required" | "rate_limited" | "stock_not_tracked",
        ) => StockOutcome::Retry(code.to_string()),
        (StatusCode::TOO_MANY_REQUESTS, _) => StockOutcome::Retry("rate_limited".to_string()),
        (_, "negative_stock" | "stock_overflow" | "inventory_invariant_violation") => {
            StockOutcome::Ignored("stock_refused")
        }
        _ => StockOutcome::Retry(if code.is_empty() {
            format!("status_{}", status.as_u16())
        } else {
            code.to_string()
        }),
    }
}

/// The default [`VariantInventory`]: per-variant stock through the service's
/// own variant rows when it has them, a skip when it does not.
///
/// The target is "the store can sell N of this variant", and the adjustment is
/// `N - that variant's available` (never the listing's `available`, which is
/// the sum across variants), sent as an `inventory.adjust` addressed to the
/// Pubky variant id the mapping stores. Reading the variant's `available` is a
/// query on `listing_variant_inventory`, so a service built without it is
/// detected (`to_regclass`) and the listing is skipped as before. A listing
/// that has not converted to per-variant rows yet (it holds only the implicit
/// row) is skipped the same way: its mapping is fine, the service just cannot
/// address one variant's stock until the conversion runs.
pub struct ServiceVariantInventory;

#[async_trait]
impl VariantInventory for ServiceVariantInventory {
    async fn apply_variant_stock(
        &self,
        state: &AppState,
        request: VariantStockRequest<'_>,
    ) -> Result<StockOutcome, sqlx::Error> {
        let present: bool =
            sqlx::query_scalar("SELECT to_regclass('listing_variant_inventory') IS NOT NULL")
                .fetch_one(&state.pool)
                .await?;
        if !present {
            return Ok(StockOutcome::Ignored("multi_variant_listing"));
        }
        let VariantStockRequest {
            connection,
            mapping,
            available: target,
            event_id,
            fence,
        } = request;
        if mapping.variant_id.is_empty() {
            return Ok(StockOutcome::MappingError("variant_required"));
        }
        let aggregate = marketplace_domain::ids::listing_aggregate_id(
            &connection.seller_pubky,
            &mapping.listing_id,
        );
        let row: Option<(i64, Option<i64>, bool)> = sqlx::query_as(
            "SELECT l.server_revision, v.available_quantity, \
                    EXISTS (SELECT 1 FROM listing_variant_inventory k \
                            WHERE k.listing_aggregate_id = l.aggregate_id AND k.variant_id <> '') \
             FROM listings l \
             LEFT JOIN listing_variant_inventory v \
                    ON v.listing_aggregate_id = l.aggregate_id AND v.variant_id = $2 \
             WHERE l.aggregate_id = $1 AND l.deleted_at IS NULL",
        )
        .bind(&aggregate)
        .bind(&mapping.variant_id)
        .fetch_optional(&state.pool)
        .await?;
        let Some((revision, variant_available, tracks_variants)) = row else {
            return Ok(StockOutcome::Ignored("listing_not_found"));
        };
        if !tracks_variants {
            return Ok(StockOutcome::Ignored("multi_variant_listing"));
        }
        let Some(variant_available) = variant_available else {
            return Ok(StockOutcome::MappingError("variant_not_found"));
        };
        let target_revision = match fence {
            StockWriteFence::Catalog(c) => {
                if revision != c.expected_revision {
                    return classify_catalog_revision_mismatch(&state.pool, c, revision).await;
                }
                c.expected_revision
            }
            StockWriteFence::Webhook(_) => revision,
        };
        send_adjust(
            state,
            connection,
            mapping,
            target_revision,
            target.max(0) - variant_available,
            event_id,
            Some(&mapping.variant_id),
            fence,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn variant_errors_are_permanent_mapping_errors_not_retries() {
        let conflict = StatusCode::CONFLICT;
        assert_eq!(
            classify_adjust(conflict, "variant_required", 3),
            StockOutcome::MappingError("variant_required")
        );
        assert_eq!(
            classify_adjust(conflict, "variant_assertion_mismatch", 3),
            StockOutcome::MappingError("variant_assertion_mismatch")
        );
        assert_eq!(
            classify_adjust(conflict, "revision_conflict", 3),
            StockOutcome::Retry("revision_conflict".into())
        );
        assert_eq!(
            classify_adjust(StatusCode::OK, "", 3),
            StockOutcome::Applied { delta: 3 }
        );
        assert_eq!(
            classify_adjust(conflict, "negative_stock", -3),
            StockOutcome::Ignored("stock_refused")
        );
        assert_eq!(
            classify_adjust(conflict, "external_reference_conflict", 3),
            StockOutcome::AlreadyApplied
        );
        assert_eq!(
            classify_adjust(StatusCode::BAD_GATEWAY, "", 3),
            StockOutcome::Retry("status_502".into())
        );
    }

    #[test]
    fn the_worker_session_covers_only_the_inventory_capability() {
        let session = worker_session("seller");
        assert!(session.covers_inventory_service());
        assert_eq!(session.actor.0, "seller");
        assert_ne!(
            session.token_hash,
            worker_session("other").token_hash,
            "a session is identified per seller"
        );
    }
}
