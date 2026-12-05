//! Background worker runtime (plan tasks 3.4 and 4.5).
//!
//! One runtime drains six server-time tasks: (a) reservation expiry,
//! (b) offer expiry, (c) auction close, (d) the outbox, (e) Locks lifecycle
//! verification, and (f) the marketplace payment window. Each task is
//! guarded by a lease row in `worker_leases`, so two service instances never
//! drain the same task concurrently; a holder that dies mid-lease is
//! recovered by any instance once the lease lapses. Within a task, due rows
//! are additionally locked with `FOR UPDATE SKIP LOCKED`, so even a lease
//! violation cannot double-process a row.
//!
//! Outbox semantics: intents are written in the command transaction
//! (ADR-0019 §4) and delivered at least once. A claim stamps `lease_until`
//! on the row; delivery inserts the notification and marks `delivered_at` in
//! one transaction. A crash between claim and delivery leaves the row leased
//! but undelivered — it is redelivered after the lease lapses. The consumer
//! side dedups by (event id, recipient), so redelivery never duplicates the
//! effect.
//!
//! Locks verification semantics (ADR-0019 §7): the service independently
//! verifies each pending correlation against the Lock Server's lifecycle
//! lookup and advances the payment on a completed result exactly once — the
//! payment-state compare-and-swap plus the `events_one_payment_confirmed`
//! unique index enforce the once, not application logic. A claim only stamps
//! `last_checked_at`, so a crash between the lookup and the effect leaves
//! the correlation pending and it is re-verified after the poll interval:
//! bounded, abortable, and resumable across restarts. Marketplace
//! payment-window expiry is a separate server-time transition over the
//! ORDER's armed inventory-hold window ("only a payment locks an item"):
//! a lapsed hold restocks, the payment expires, and the order cancels.
//! Locks v1 leaves transport/status failures pending, so upstream trouble
//! never expires a payment by itself — and a completion verified after the
//! window goes to `manual_review`, never silently discarded.
//!
//! Delivery autocomplete semantics (ADR-0019): there is NO carrier
//! tracking feed, so post-purchase liveness is server time. A `shipped`
//! order is marked `delivered` once `DELIVERY_ASSUME_DAYS` has elapsed
//! since the ship timestamp, flagged `delivery_assumed = true` so the UI
//! can say "marked delivered automatically after N days; tell us if it
//! hasn't arrived" (the `delivery_assume` trigger on the machine's
//! shipped → delivered edge). A `delivered` order completes once
//! `AUTO_COMPLETE_DAYS` has elapsed (`order_auto_complete` on the
//! delivered → completed edge); an open return or cancel request is its
//! own order state, so it blocks the sweep by construction. Both events
//! are attributed to the system actor, never to a peer.

use chrono::{DateTime, Utc};
use marketplace_domain::ids;
use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use uuid::Uuid;

use crate::bitcoin_review::{apply_late_money, LateMoneyOutcome};
use crate::handlers::auction::{close_locked_auction, parse_auction};
use crate::handlers::payment::confirm_order;
use crate::handlers::{fetch_order_for_update, insert_notification_intent, LISTING_COLUMNS};
use crate::homeserver::HomeserverListingClient;
use crate::locks::{
    BindingRefusal, LocksClientBinding, LocksLookupOutcome, LocksRuntime, LocksTaskStatus,
};
use crate::model::{ListingRow, PaymentRow};
use crate::payment_attempt::{AcceptedAsset, OfferedAssets, PaymentAsset, PaymentTerms};
use crate::payments::{
    ActivationTerms, PaykitClient, PaykitCommandError, PaykitLifecycleTarget, PaykitStatusOutcome,
    PaykitStatusSource, PaykitUsdtObservation, SellerReceiptOutcome,
};
use crate::queries::PAYMENT_COLUMNS;
use crate::{expiry, fx, AppState};

pub const TASK_RESERVATION_EXPIRY: &str = "reservation_expiry";
pub const TASK_DROP_TRANSITIONS: &str = "drop_transitions";
pub const TASK_OFFER_EXPIRY: &str = "offer_expiry";
pub const TASK_AUCTION_CLOSE: &str = "auction_close";
pub const TASK_OUTBOX: &str = "outbox";
pub const TASK_LOCKS_VERIFICATION: &str = "locks_verification";
pub const TASK_PAYKIT_VERIFICATION: &str = "paykit_verification";
pub const TASK_PAYMENT_WINDOW: &str = "payment_window";
pub const TASK_STAT_ATTESTATIONS: &str = "stat_attestations";
pub const TASK_DELIVERY_AUTOCOMPLETE: &str = "delivery_autocomplete";
pub const TASK_PICKUP_RESEAL: &str = "pickup_reseal";
pub const TASK_DIGITAL_RESEAL: &str = "digital_reseal";
pub const TASK_PRIV_KEY_RESEAL: &str = "priv_key_reseal";
pub const TASK_DELIVERY_EMAIL_PURGE: &str = "delivery_email_purge";
pub const TASK_DELIVERY_ADDRESS_PURGE: &str = "delivery_address_purge";
pub const TASK_READ_RATE_PURGE: &str = "read_rate_purge";
pub const TASK_PICKUP_RETENTION: &str = "pickup_retention";
pub const TASK_SELLER_CONFIRMATION_WINDOW: &str = "seller_confirmation_window";
pub const TASK_MANUAL_REVIEW_WATCH: &str = "manual_review_watch";
pub const TASK_PAYKIT_RESOLVE_DELIVERY: &str = "paykit_resolve_delivery";
pub const TASK_FX_SAMPLER: &str = "fx_sampler";
pub const TASK_REFUSAL_AUDIT_RETENTION: &str = "refusal_audit_retention";
pub const TASK_LISTING_DELETIONS: &str = "listing_deletions";
pub const TASK_REVIEW_RELEASE: &str = "review_release";

static AWARD_EXPIRY_RETRY_COUNT: AtomicUsize = AtomicUsize::new(0);

/// Returns the process-wide count of award-expiry deadlock retries.
///
/// This is an observation seam for integration tests; it does not alter retry
/// timing or outcome.
pub fn award_expiry_retry_count() -> usize {
    AWARD_EXPIRY_RETRY_COUNT.load(Ordering::SeqCst)
}

/// The actor stamped on server-time post-purchase events and their
/// notifications: the system, never a peer (ADR-0019).
pub const SYSTEM_ACTOR: &str = "system";

/// Max inner claim loops per lease so a huge backlog cannot hold
/// `TASK_DELIVERY_AUTOCOMPLETE` indefinitely (next interval resumes).
pub const DELIVERY_SWEEP_MAX_BATCHES: u32 = 10;

const OUTBOX_BATCH_SIZE: i64 = 100;
const AUCTION_CLOSE_BATCH_SIZE: i64 = 100;
const LOCKS_VERIFY_BATCH_SIZE: i64 = 25;
const PAYKIT_VERIFY_BATCH_SIZE: i64 = 25;
const FX_SAMPLE_INTERVAL_SECONDS: i64 = 60;

/// Stat attestation cadence (ratified D3: weekly) and window (trailing 90
/// days, matching the design's period example).
const STAT_ATTESTATION_INTERVAL_DAYS: i64 = 7;
const STAT_ATTESTATION_WINDOW_DAYS: i64 = 90;

/// Takes (or renews) the lease for one task. Returns false when another
/// live holder owns it.
pub async fn try_acquire_lease(
    pool: &PgPool,
    task: &str,
    holder: Uuid,
    now: DateTime<Utc>,
    lease_seconds: i64,
) -> Result<bool, sqlx::Error> {
    Ok(
        try_acquire_fenced_lease(pool, task, holder, now, lease_seconds)
            .await?
            .is_some(),
    )
}

/// [`try_acquire_lease`] returning the lease's fence: a number that grows
/// with every acquisition, renewals included, so a pass can tell whether
/// the lease row is still the one it took. `None` when another live
/// holder owns the task.
pub async fn try_acquire_fenced_lease<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    task: &str,
    holder: Uuid,
    now: DateTime<Utc>,
    lease_seconds: i64,
) -> Result<Option<i64>, sqlx::Error> {
    let lease_until = now + chrono::Duration::seconds(lease_seconds);
    sqlx::query_scalar(
        "INSERT INTO worker_leases (task, holder, lease_until, fence) VALUES ($1, $2, $3, 1) \
         ON CONFLICT (task) DO UPDATE SET holder = EXCLUDED.holder, \
         lease_until = EXCLUDED.lease_until, fence = worker_leases.fence + 1 \
         WHERE worker_leases.lease_until <= $4 OR worker_leases.holder = EXCLUDED.holder \
         RETURNING fence",
    )
    .bind(task)
    .bind(holder)
    .bind(lease_until)
    .bind(now)
    .fetch_optional(executor)
    .await
}

/// Ends the holder's lease so any instance can take the task immediately.
pub async fn release_lease(
    pool: &PgPool,
    task: &str,
    holder: Uuid,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE worker_leases SET lease_until = $3 WHERE task = $1 AND holder = $2")
        .bind(task)
        .bind(holder)
        .bind(now)
        .execute(pool)
        .await?;
    Ok(())
}

/// [`release_lease`] for a fenced pass: a no-op once a later acquisition,
/// by this holder or another, owns the row.
pub async fn release_fenced_lease<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    task: &str,
    holder: Uuid,
    fence: i64,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE worker_leases SET lease_until = LEAST(lease_until, $4) \
         WHERE task = $1 AND holder = $2 AND fence = $3",
    )
    .bind(task)
    .bind(holder)
    .bind(fence)
    .bind(now)
    .execute(executor)
    .await?;
    Ok(())
}

/// Expires pending/countered offers whose server-time deadline has passed.
/// The offer moves to the terminal `expired` state with a revision bump and
/// an `offer.expired` event traceable through the offer id.
pub async fn expire_due_offers(pool: &PgPool, now: DateTime<Utc>) -> anyhow::Result<u64> {
    let mut tx = pool.begin().await?;
    #[derive(sqlx::FromRow)]
    struct DueNegotiatingOffer {
        id: Uuid,
        aggregate_id: String,
        revision: i64,
        offered_by: String,
    }
    let due: Vec<DueNegotiatingOffer> = sqlx::query_as(
        "SELECT id, aggregate_id, revision, offered_by FROM offers \
         WHERE state IN ('pending', 'countered') AND expires_at <= $1 \
         ORDER BY expires_at FOR UPDATE SKIP LOCKED",
    )
    .bind(now)
    .fetch_all(&mut *tx)
    .await?;

    let mut expired = 0u64;
    for offer in due {
        let flipped = sqlx::query(
            "UPDATE offers SET state = 'expired', expiry_reason = 'negotiation_window', \
             revision = revision + 1, updated_at = $2 \
             WHERE id = $1 AND state IN ('pending', 'countered')",
        )
        .bind(offer.id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if flipped.rows_affected() != 1 {
            continue;
        }
        sqlx::query(
            "INSERT INTO events (id, command_id, aggregate_id, revision, actor_pubky, kind, \
             occurred_at) VALUES ($1, $2, $3, $4, $5, 'offer.expired', $6)",
        )
        .bind(Uuid::new_v4())
        .bind(offer.id)
        .bind(&offer.aggregate_id)
        .bind(offer.revision + 1)
        .bind(&offer.offered_by)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tracing::info!(offer_id = %offer.id, aggregate_id = %offer.aggregate_id, "expired offer");
        expired += 1;
    }
    tx.commit().await?;

    let due_awards: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM offers WHERE state = 'accepted' AND award_expires_at <= $1 ORDER BY id",
    )
    .bind(now)
    .fetch_all(pool)
    .await?;
    for offer_id in due_awards {
        for attempt in 0..3u64 {
            match expire_due_award(pool, offer_id, now).await {
                Ok(true) => {
                    expired += 1;
                    break;
                }
                Ok(false) => break,
                Err(error) if is_deadlock(&error) && attempt < 2 => {
                    AWARD_EXPIRY_RETRY_COUNT.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(5 * (attempt + 1))).await;
                }
                Err(error) => {
                    tracing::warn!(offer_id = %offer_id, %error, "skipping failed award expiry");
                    break;
                }
            }
        }
    }
    Ok(expired)
}

#[derive(sqlx::FromRow)]
struct DueAward {
    id: Uuid,
    aggregate_id: String,
    revision: i64,
    offered_by: String,
    reservation_id: Uuid,
    award_id: Uuid,
    listing_aggregate_id: String,
    quantity: i64,
}

async fn expire_due_award(
    pool: &PgPool,
    offer_id: Uuid,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let offer: Option<DueAward> = sqlx::query_as(
        "SELECT id, aggregate_id, revision, offered_by, reservation_id, award_id, \
         listing_aggregate_id, quantity FROM offers \
         WHERE id = $1 AND state = 'accepted' AND award_expires_at <= $2 FOR UPDATE",
    )
    .bind(offer_id)
    .bind(now)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(offer) = offer else {
        tx.commit().await?;
        return Ok(false);
    };
    let reservation: Option<(String, i64, Option<String>)> = sqlx::query_as(
        "UPDATE reservations SET status = 'expired', updated_at = $2 \
         WHERE id = $1 AND status = 'active' AND offer_award_id = $3 \
         RETURNING listing_aggregate_id, quantity, variant_id",
    )
    .bind(offer.reservation_id)
    .bind(now)
    .bind(offer.award_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((reservation_listing, reservation_quantity, reservation_variant)) = reservation else {
        return Err(sqlx::Error::Protocol(
            "award reservation is not active".to_string(),
        ));
    };
    if reservation_listing != offer.listing_aggregate_id || reservation_quantity != offer.quantity {
        return Err(sqlx::Error::Protocol(
            "award reservation does not match its locked offer".to_string(),
        ));
    }
    let rows = crate::variant_stock::lock_rows(&mut tx, &offer.listing_aggregate_id).await?;
    let held_row = crate::variant_stock::resolve_held(&rows, reservation_variant.as_deref())
        .map_err(|refusal| {
            sqlx::Error::Protocol(format!(
                "award reservation names no variant row of its listing: {refusal:?}"
            ))
        })?;
    let released = crate::variant_stock::release(
        &mut tx,
        &offer.listing_aggregate_id,
        &held_row.variant_id,
        offer.quantity,
        crate::variant_stock::Held::Reserved,
    )
    .await?;
    if !released {
        return Err(sqlx::Error::Protocol(
            "award reservation inventory is not held by its listing".to_string(),
        ));
    }
    sqlx::query(&format!(
        "UPDATE listings SET server_revision = server_revision + 1, \
         state = {}, updated_at = $2 WHERE aggregate_id = $1",
        crate::variant_stock::STATE_FROM_TOTALS_SQL
    ))
    .bind(&offer.listing_aggregate_id)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    let offer_flipped = sqlx::query(
        "UPDATE offers SET state = 'expired', expiry_reason = 'award_window', \
         revision = revision + 1, updated_at = $2 WHERE id = $1 AND state = 'accepted'",
    )
    .bind(offer.id)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    if offer_flipped.rows_affected() != 1 {
        return Err(sqlx::Error::Protocol(
            "locked accepted offer could not be expired".to_string(),
        ));
    }
    sqlx::query(
        "INSERT INTO events (id, command_id, aggregate_id, revision, actor_pubky, kind, \
         occurred_at) VALUES ($1, $2, $3, $4, $5, 'offer.expired', $6)",
    )
    .bind(Uuid::new_v4())
    .bind(offer.id)
    .bind(&offer.aggregate_id)
    .bind(offer.revision + 1)
    .bind(&offer.offered_by)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    tracing::info!(offer_id = %offer.id, aggregate_id = %offer.aggregate_id, "expired offer award");
    Ok(true)
}

fn is_deadlock(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(database) if database.code().as_deref() == Some("40P01"))
}

/// Applies the server-time drop transitions for drops no command has
/// touched — announced → live at `starts_at`, live (or a fully elapsed
/// announced window) → ended_closed at `ends_at` — through the same shared
/// transition path gating uses, so projections and gating agree without
/// traffic. Due rows are locked with `FOR UPDATE SKIP LOCKED`.
pub async fn transition_due_drops(pool: &PgPool, now: DateTime<Utc>) -> anyhow::Result<u64> {
    let mut tx = pool.begin().await?;
    let due: Vec<crate::model::DropRow> = sqlx::query_as(&format!(
        "SELECT {columns} FROM drops \
         WHERE (state = 'announced' AND starts_at <= $1) \
         OR (state = 'live' AND ends_at IS NOT NULL AND ends_at <= $1) \
         ORDER BY aggregate_id FOR UPDATE SKIP LOCKED",
        columns = crate::handlers::drops::DROP_COLUMNS
    ))
    .bind(now)
    .fetch_all(&mut *tx)
    .await?;

    let mut transitioned = 0u64;
    for drop in due {
        let from = drop.state.clone();
        let after =
            crate::handlers::drops::apply_time_transitions(&mut tx, drop, Uuid::new_v4(), now)
                .await?;
        if after.state != from {
            tracing::info!(
                aggregate_id = %after.aggregate_id,
                from = %from,
                to = %after.state,
                "transitioned drop on server time"
            );
            transitioned += 1;
        }
    }
    tx.commit().await?;
    Ok(transitioned)
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct AuctionCloseBatchSummary {
    pub closed: u64,
    pub failed: u64,
}

/// Canonical auction timestamps are fixed-width UTC strings. PostgreSQL's
/// non-throwing input check validates their calendar values before a guarded
/// cast; the locked Rust path remains authoritative for validity and due-ness.
const AUCTION_INSTANT: &str = r"^[0-9]{4}-(0[1-9]|1[0-2])-([012][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]\.[0-9]{3}Z$";

/// Starts a bounded batch of scheduled auctions whose start time has passed
/// on server time, so their projection reads `active` (and the close sweep
/// below picks them up) without waiting for a bid. Bidding and the seller's
/// close apply the same transition themselves. A malformed start time is
/// never cast: the CASE keeps the cast off such rows.
pub async fn start_due_auctions(pool: &PgPool, now: DateTime<Utc>) -> anyhow::Result<u64> {
    let mut tx = pool.begin().await?;
    let due: Vec<ListingRow> = sqlx::query_as(&format!(
        "SELECT {LISTING_COLUMNS} FROM listings \
         WHERE sale_format = 'auction' AND auction->>'status' = 'scheduled' \
         AND CASE \
             WHEN auction->>'starts_at' ~ $2 \
                 AND pg_input_is_valid(auction->>'starts_at', 'timestamp with time zone') \
             THEN (auction->>'starts_at')::timestamptz <= $1 \
             ELSE FALSE \
         END \
         ORDER BY aggregate_id LIMIT $3 FOR UPDATE SKIP LOCKED"
    ))
    .bind(now)
    .bind(AUCTION_INSTANT)
    .bind(AUCTION_CLOSE_BATCH_SIZE)
    .fetch_all(&mut *tx)
    .await?;

    let mut started = 0u64;
    for listing in due {
        let before = listing.server_revision;
        let after =
            crate::handlers::auction::apply_start_transition(&mut tx, listing, Uuid::new_v4(), now)
                .await?;
        if after.server_revision != before {
            tracing::info!(
                aggregate_id = %after.aggregate_id,
                "started auction on server time"
            );
            started += 1;
        }
    }
    tx.commit().await?;
    Ok(started)
}

/// Authoritatively closes a bounded batch of active auctions whose end time
/// has passed on server time, using the same close path as the seller command.
/// Canonical due rows and malformed timestamp rows have independent limits:
/// malformed rows stay observable but cannot consume the oldest-due budget.
/// Each auction gets its own transaction so one corrupt row cannot roll back
/// a peer. Dynamic errors are deliberately omitted from telemetry because
/// they can include secret values or payload fragments.
///
/// With a homeserver, each due auction's seller record is read first and a
/// removed listing closes unsold. A homeserver that cannot answer does not
/// hold the close back: closing takes no payment, and the winner's payment
/// start refuses a removed listing on its own, failing closed.
pub async fn close_due_auctions(
    pool: &PgPool,
    homeserver: Option<&dyn HomeserverListingClient>,
    clock: &dyn crate::clock::Clock,
) -> anyhow::Result<AuctionCloseBatchSummary> {
    let sweep_now = clock.now();
    let due: Vec<String> = sqlx::query_scalar(
        "WITH classified AS MATERIALIZED ( \
             SELECT aggregate_id, \
                 CASE \
                     WHEN auction->>'ends_at' ~ $2 \
                         AND pg_input_is_valid( \
                             auction->>'ends_at', 'timestamp with time zone' \
                         ) \
                     THEN (auction->>'ends_at')::timestamptz \
                     ELSE NULL \
                 END AS ends_at \
             FROM listings \
             WHERE sale_format = 'auction' AND auction->>'status' = 'active' \
         ), valid_due AS ( \
             SELECT aggregate_id, ends_at, 0 AS lane \
             FROM classified \
             WHERE ends_at IS NOT NULL AND ends_at <= $1 \
             ORDER BY ends_at, aggregate_id LIMIT $3 \
         ), malformed AS ( \
             SELECT aggregate_id, NULL::timestamptz AS ends_at, 1 AS lane \
             FROM classified \
             WHERE ends_at IS NULL \
             ORDER BY aggregate_id LIMIT $3 \
         ) \
         SELECT aggregate_id FROM ( \
             SELECT * FROM valid_due UNION ALL SELECT * FROM malformed \
         ) candidates \
         ORDER BY lane, ends_at, aggregate_id",
    )
    .bind(sweep_now)
    .bind(AUCTION_INSTANT)
    .bind(AUCTION_CLOSE_BATCH_SIZE)
    .fetch_all(pool)
    .await?;

    let mut summary = AuctionCloseBatchSummary::default();
    for aggregate_id in due {
        match close_one_due_auction(pool, homeserver, &aggregate_id, clock).await {
            Ok(Some(sold)) => {
                tracing::info!(
                    aggregate_id = %aggregate_id,
                    outcome = if sold { "sold" } else { "unsold" },
                    "closed auction on server time"
                );
                summary.closed += 1;
            }
            Ok(None) => {}
            Err(_) => {
                tracing::error!(
                    aggregate_id = %aggregate_id,
                    failure = "auction_close_failed",
                    "auction close failed; continuing batch"
                );
                summary.failed += 1;
            }
        }
    }
    Ok(summary)
}

async fn close_one_due_auction(
    pool: &PgPool,
    homeserver: Option<&dyn HomeserverListingClient>,
    aggregate_id: &str,
    clock: &dyn crate::clock::Clock,
) -> Result<Option<bool>, sqlx::Error> {
    let withdrawn = match homeserver {
        Some(homeserver) => {
            let record: Option<(String, String)> = sqlx::query_as(
                "SELECT seller_pubky, listing_id FROM listings \
                 WHERE aggregate_id = $1 AND deleted_at IS NULL",
            )
            .bind(aggregate_id)
            .fetch_optional(pool)
            .await?;
            match record {
                Some((seller_pubky, listing_id)) => {
                    match crate::listing_lifecycle::is_removed(
                        homeserver,
                        &seller_pubky,
                        &listing_id,
                    )
                    .await
                    {
                        Some(removed) => removed,
                        None => {
                            tracing::warn!(
                                aggregate_id = %aggregate_id,
                                "auction close could not read the seller record; closing on stored state"
                            );
                            false
                        }
                    }
                }
                None => false,
            }
        }
        None => false,
    };
    let mut tx = pool.begin().await?;
    let listing: Option<ListingRow> = sqlx::query_as(&format!(
        "SELECT {LISTING_COLUMNS} FROM listings \
         WHERE aggregate_id = $1 AND sale_format = 'auction' \
         AND auction->>'status' = 'active' \
         FOR UPDATE SKIP LOCKED"
    ))
    .bind(aggregate_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(listing) = listing else {
        tx.commit().await?;
        return Ok(None);
    };
    let auction = parse_auction(&listing)
        .ok_or_else(|| sqlx::Error::Protocol("stored auction state is invalid".to_string()))?;
    if auction.ends_at > clock.now() {
        tx.commit().await?;
        return Ok(None);
    }
    let seller = listing.seller_pubky.clone();
    let outcome = close_locked_auction(
        &mut tx,
        &listing,
        auction,
        &seller,
        Uuid::new_v4(),
        withdrawn,
        || clock.now(),
    )
    .await?;
    tx.commit().await?;
    Ok(Some(outcome.sold))
}

#[derive(Debug, sqlx::FromRow)]
pub struct ClaimedOutboxRow {
    pub id: i64,
    pub event_id: Uuid,
    pub kind: String,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
}

/// Claims a batch of undelivered outbox rows by stamping `lease_until`.
/// Rows whose previous claim lapsed (crashed deliverer) are reclaimed.
pub async fn claim_outbox_batch(
    pool: &PgPool,
    now: DateTime<Utc>,
    lease_seconds: i64,
) -> Result<Vec<ClaimedOutboxRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE outbox SET lease_until = $2 WHERE id IN (\
             SELECT id FROM outbox \
             WHERE delivered_at IS NULL AND quarantined_at IS NULL \
             AND (lease_until IS NULL OR lease_until <= $1) \
             ORDER BY id LIMIT $3 FOR UPDATE SKIP LOCKED\
         ) RETURNING id, event_id, kind, payload, created_at",
    )
    .bind(now)
    .bind(now + chrono::Duration::seconds(lease_seconds))
    .bind(OUTBOX_BATCH_SIZE)
    .fetch_all(pool)
    .await
}

/// Delivers claimed intents. Each row is consumed in one transaction: the
/// notification insert (deduplicated by event id + recipient) and the
/// `delivered_at` mark commit together, so a redelivered intent can never
/// apply its effect twice. `paykit.activate` / `paykit.void` rows drive the
/// two-phase protocol against the order's persisted stack endpoint
/// (§B.11.8); a paykit row on a deployment without the signed client is
/// skipped (logged), never head-of-line for the rest of the batch. A
/// notification row that can never deliver (an unroutable kind, a payload
/// missing a required field) is quarantined on its own and the batch
/// continues.
pub async fn deliver_claimed(
    pool: &PgPool,
    paykit: Option<&PaykitClient>,
    rows: &[ClaimedOutboxRow],
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    let mut delivered = 0u64;
    for row in rows {
        if row.kind == "paykit.activate" {
            let Some(paykit) = paykit else {
                tracing::error!(
                    row_id = row.id,
                    "paykit.activate row on a deployment without the paykit client; skipping"
                );
                continue;
            };
            match deliver_paykit_activation(pool, paykit, row, now).await {
                Ok(true) => delivered += 1,
                Ok(false) => {}
                Err(error) => {
                    tracing::error!(
                        row_id = row.id,
                        %error,
                        "paykit.activate delivery failed; continuing outbox batch"
                    );
                }
            }
            continue;
        }
        if row.kind == "paykit.void" {
            let Some(paykit) = paykit else {
                tracing::error!(
                    row_id = row.id,
                    "paykit.void row on a deployment without the paykit client; skipping"
                );
                continue;
            };
            match deliver_paykit_void(pool, paykit, row, now).await {
                Ok(true) => delivered += 1,
                Ok(false) => {}
                Err(error) => {
                    tracing::error!(
                        row_id = row.id,
                        %error,
                        "paykit.void delivery failed; continuing outbox batch"
                    );
                }
            }
            continue;
        }
        let intent = match notification_intent(row) {
            Ok(intent) => intent,
            Err(reason) => {
                quarantine_outbox_row(pool, row.id, reason, now).await?;
                continue;
            }
        };
        let mut tx = pool.begin().await?;
        sqlx::query(
            "INSERT INTO notifications (id, event_id, recipient_pubky, actor_pubky, type, \
             aggregate_id, amount, review_reason, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
             ON CONFLICT (event_id, recipient_pubky) DO NOTHING",
        )
        .bind(Uuid::new_v4())
        .bind(row.event_id)
        .bind(intent.recipient)
        .bind(intent.actor)
        .bind(intent.notification_type)
        .bind(intent.aggregate_id)
        .bind(intent.amount)
        .bind(intent.review_reason)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE outbox SET delivered_at = $2 WHERE id = $1")
            .bind(row.id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        delivered += 1;
    }
    Ok(delivered)
}

/// Why an outbox row can never deliver (the `outbox_quarantine_check`
/// vocabulary from migrations 0049 and 0113).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxQuarantine {
    UnroutableKind,
    MissingRecipientPubky,
    MissingActorPubky,
    MissingAggregateId,
    MalformedPaykitPayload,
    MissingPaykitOrder,
}

impl OutboxQuarantine {
    pub const ALL: [Self; 6] = [
        Self::UnroutableKind,
        Self::MissingRecipientPubky,
        Self::MissingActorPubky,
        Self::MissingAggregateId,
        Self::MalformedPaykitPayload,
        Self::MissingPaykitOrder,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UnroutableKind => "unroutable_kind",
            Self::MissingRecipientPubky => "missing_recipient_pubky",
            Self::MissingActorPubky => "missing_actor_pubky",
            Self::MissingAggregateId => "missing_aggregate_id",
            Self::MalformedPaykitPayload => "malformed_paykit_payload",
            Self::MissingPaykitOrder => "missing_paykit_order",
        }
    }
}

/// A notification outbox row, validated before anything is written.
struct NotificationIntent<'a> {
    notification_type: &'a str,
    recipient: &'a str,
    actor: &'a str,
    aggregate_id: &'a str,
    amount: Option<Value>,
    review_reason: Option<&'static str>,
}

fn notification_intent(row: &ClaimedOutboxRow) -> Result<NotificationIntent<'_>, OutboxQuarantine> {
    let notification_type = row
        .kind
        .strip_prefix("notification.")
        .filter(|kind| !kind.is_empty())
        .ok_or(OutboxQuarantine::UnroutableKind)?;
    let field = |name: &str, missing: OutboxQuarantine| {
        row.payload[name]
            .as_str()
            .filter(|value| !value.is_empty())
            .ok_or(missing)
    };
    let recipient = field("recipient_pubky", OutboxQuarantine::MissingRecipientPubky)?;
    let actor = field("actor_pubky", OutboxQuarantine::MissingActorPubky)?;
    let aggregate_id = field("aggregate_id", OutboxQuarantine::MissingAggregateId)?;
    // Optional monetary context; intents written before amounts existed
    // have no key and deliver as NULL.
    let amount = match &row.payload["amount"] {
        Value::Null => None,
        value => Some(value.clone()),
    };
    // The 0048 CHECK refuses an unknown reason. An intent carrying one
    // still delivers, without it, so it never stalls the rows behind it.
    let review_reason = match &row.payload["review_reason"] {
        Value::Null => None,
        value => {
            let known = value
                .as_str()
                .and_then(crate::handlers::BitcoinReviewNotice::parse);
            if known.is_none() {
                tracing::warn!(
                    row_id = row.id,
                    "outbox notification carries an unknown review_reason; delivering without it"
                );
            }
            known.map(crate::handlers::BitcoinReviewNotice::as_str)
        }
    };
    Ok(NotificationIntent {
        notification_type,
        recipient,
        actor,
        aggregate_id,
        amount,
        review_reason,
    })
}

/// Sets one undeliverable row aside: it is never claimed again, and the
/// rest of the batch continues.
async fn quarantine_outbox_row(
    pool: &PgPool,
    row_id: i64,
    reason: OutboxQuarantine,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE outbox SET quarantined_at = $2, quarantine_reason = $3, lease_until = NULL \
         WHERE id = $1 AND delivered_at IS NULL",
    )
    .bind(row_id)
    .bind(now)
    .bind(reason.as_str())
    .execute(pool)
    .await?;
    tracing::error!(
        row_id,
        reason = reason.as_str(),
        "ALERT quarantined an undeliverable outbox row; continuing the batch"
    );
    Ok(())
}

fn payload_str<'a>(payload: &'a Value, field: &str, row_id: i64) -> anyhow::Result<&'a str> {
    payload[field]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("outbox row {row_id} payload is missing {field}"))
}

/// Claims and delivers due outbox intents.
pub async fn drain_outbox(
    pool: &PgPool,
    paykit: Option<&PaykitClient>,
    now: DateTime<Utc>,
    lease_seconds: i64,
) -> anyhow::Result<u64> {
    let claimed = claim_outbox_batch(pool, now, lease_seconds).await?;
    deliver_claimed(pool, paykit, &claimed, now).await
}

// ---------------------------------------------------------------------------
// Two-phase paykit activation (§B.11.2, §B.11.8)
// ---------------------------------------------------------------------------

/// What an activation must echo, from the order's persisted request terms.
#[derive(Debug)]
enum Activation {
    /// The legacy `amount_sats` request: its satoshi total.
    Legacy(u64),
    /// The multi-asset request: its denomination, amount and offer.
    Assets(ActivationTerms),
}

/// The parsed `paykit.activate` payload (written in the bind transaction).
struct ActivatePayload {
    invoice_id: Uuid,
    order_id: Uuid,
    activation_attempt: i64,
}

#[derive(sqlx::FromRow)]
struct ActivationBounds {
    hold_expires_at: Option<DateTime<Utc>>,
    paykit_prepare_expires_at: Option<DateTime<Utc>>,
    paykit_api: Option<String>,
}

fn parse_activate_payload(row: &ClaimedOutboxRow) -> anyhow::Result<ActivatePayload> {
    let invoice_id = payload_str(&row.payload, "invoice_id", row.id)?
        .parse()
        .map_err(|_| anyhow::anyhow!("outbox row {} invoice_id is not a uuid", row.id))?;
    let order_id = payload_str(&row.payload, "order_id", row.id)?
        .parse()
        .map_err(|_| anyhow::anyhow!("outbox row {} order_id is not a uuid", row.id))?;
    let activation_attempt = row.payload["activation_attempt"].as_i64().ok_or_else(|| {
        anyhow::anyhow!(
            "outbox row {} payload is missing activation_attempt",
            row.id
        )
    })?;
    Ok(ActivatePayload {
        invoice_id,
        order_id,
        activation_attempt,
    })
}

/// One transaction stamping the outbox row delivered and nothing else (the
/// idempotent no-op for a row whose order already left `preparing`).
async fn stamp_delivered_only(
    pool: &PgPool,
    row_id: i64,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    sqlx::query("UPDATE outbox SET delivered_at = $2 WHERE id = $1")
        .bind(row_id)
        .bind(now)
        .execute(pool)
        .await?;
    Ok(())
}

/// The terminal-void transaction shared by every `preparing → voided` edge
/// (§B.11.2): the bind is released — hold returned to the listing, the
/// payment row restored to its pre-bind state, the method cleared so the
/// buyer can choose again — and the `payment.bitcoin_prepare_voided`
/// notification intent is emitted, all atomically with the outbox mark.
/// Caller holds the outbox row's lease.
async fn void_prepare_effects(
    pool: &PgPool,
    row_id: i64,
    order_id: Uuid,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let mut tx = pool.begin().await?;
    lock_order_payment(&mut tx, order_id).await?;
    let Some(order) = fetch_order_for_update(&mut tx, order_id).await? else {
        anyhow::bail!("paykit.activate row {row_id} references a missing order {order_id}");
    };
    if order.paykit_activation_state.as_deref() != Some("preparing") {
        // A redelivery or a concurrently resolved row: mark only.
        sqlx::query("UPDATE outbox SET delivered_at = $2 WHERE id = $1")
            .bind(row_id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Ok(());
    }
    crate::paykit_attempts::record_released_attempt(&mut tx, order_id, now).await?;
    if order.stock_held {
        if let Err(failure) = crate::handlers::holds::release_lines(
            &mut tx,
            &order,
            crate::handlers::holds::HeldQuantity::Reserved,
            now,
        )
        .await?
        {
            anyhow::bail!("voided order {order_id} could not release its hold: {failure:?}");
        }
    }
    let (revision,): (i64,) = sqlx::query_as(
        "UPDATE orders SET revision = revision + 1, paykit_activation_state = 'voided', \
         paykit_request_state = NULL, payment_method = NULL, stock_held = false, \
         hold_expires_at = NULL, updated_at = $2 WHERE id = $1 RETURNING revision",
    )
    .bind(order_id)
    .bind(now)
    .fetch_one(&mut *tx)
    .await?;
    // The payment row returns to its pre-bind state (sandbox adapter,
    // listing-price amount), so a fresh bind starts clean.
    sqlx::query(
        "UPDATE payments SET revision = revision + 1, adapter = 'sandbox', \
         amount_minor = $2, updated_at = $3 WHERE id = $1",
    )
    .bind(order.payment_id)
    .bind(order.total_minor)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    let event_id = crate::executor::insert_event(
        &mut tx,
        Uuid::new_v4(),
        &ids::order_aggregate_id(order_id),
        revision,
        SYSTEM_ACTOR,
        "payment.bitcoin_prepare_voided",
        now,
    )
    .await?;
    insert_notification_intent(
        &mut tx,
        event_id,
        "bitcoin_prepare_voided",
        &order.buyer_pubky,
        SYSTEM_ACTOR,
        &ids::order_aggregate_id(order_id),
        None,
        now,
    )
    .await?;
    sqlx::query("UPDATE outbox SET delivered_at = $2 WHERE id = $1")
        .bind(row_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    tracing::info!(order_id = %order_id, "voided a prepared bitcoin bind");
    Ok(())
}

/// Delivers one `paykit.activate` row (§B.11.8): POSTs the signed activate
/// to the order's PERSISTED stack endpoint (never the current
/// configuration), then commits the state flip and the `delivered_at` mark
/// in one transaction so a redelivered row cannot apply twice.
async fn deliver_paykit_activation(
    pool: &PgPool,
    paykit: &PaykitClient,
    row: &ClaimedOutboxRow,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let payload = match parse_activate_payload(row) {
        Ok(payload) => payload,
        Err(error) => {
            tracing::error!(
                row_id = row.id,
                %error,
                "quarantining malformed paykit.activate outbox row"
            );
            quarantine_outbox_row(pool, row.id, OutboxQuarantine::MalformedPaykitPayload, now)
                .await?;
            return Ok(false);
        }
    };
    // Read the order's persisted pin under its row lock; count this try by
    // incrementing the attempt in the payload before the call.
    let (target, activation, attempt) = {
        let mut tx = pool.begin().await?;
        lock_order_payment(&mut tx, payload.order_id).await?;
        let Some(order) = fetch_order_for_update(&mut tx, payload.order_id).await? else {
            tx.rollback().await?;
            tracing::error!(
                row_id = row.id,
                order_id = %payload.order_id,
                "quarantining paykit.activate outbox row for missing order"
            );
            quarantine_outbox_row(pool, row.id, OutboxQuarantine::MissingPaykitOrder, now).await?;
            return Ok(false);
        };
        if order.paykit_activation_state.as_deref() != Some("preparing") {
            sqlx::query("UPDATE outbox SET delivered_at = $2 WHERE id = $1")
                .bind(row.id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            return Ok(true);
        }
        if order.state != "pending_payment" {
            // An order that left `pending_payment` with its request still
            // `preparing` (a cancel from before cancel voided the request):
            // never publish it — void instead.
            let pin = match (order.paykit_invoice_id, order.paykit_api.as_deref()) {
                (Some(invoice_id), Some("fork")) => match (
                    order.paykit_stack_id.clone(),
                    order.paykit_stack_endpoint.clone(),
                ) {
                    (Some(stack_id), Some(stack_endpoint)) => {
                        Some(crate::handlers::cancellation::PaykitVoidPin::Fork {
                            invoice_id,
                            stack_id,
                            stack_endpoint,
                        })
                    }
                    _ => None,
                },
                (Some(invoice_id), Some("upstream")) => {
                    Some(crate::handlers::cancellation::PaykitVoidPin::Upstream {
                        invoice_id,
                        creator: order.seller_pubky.clone(),
                    })
                }
                _ => None,
            };
            crate::handlers::cancellation::void_preparing_request(&mut tx, order.id, now).await?;
            if let Some(pin) = &pin {
                crate::handlers::cancellation::enqueue_paykit_void(
                    &mut tx,
                    row.event_id,
                    order.id,
                    pin,
                    "order_not_payable",
                    now,
                )
                .await?;
            }
            sqlx::query("UPDATE outbox SET delivered_at = $2 WHERE id = $1")
                .bind(row.id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            tracing::warn!(
                order_id = %order.id,
                order_state = %order.state,
                "refused to activate a paykit request for an order that is no longer payable"
            );
            return Ok(true);
        }
        if order.paykit_api.as_deref() == Some("upstream") {
            // `now` is sampled once per worker pass and may be stale behind a
            // slow batch. PostgreSQL clock time under the locked order is the
            // authoritative local guard; `GREATEST` retains deterministic
            // future-time test/sweep calls without letting a stale caller
            // move the guard backwards in production.
            let guard_now: DateTime<Utc> =
                sqlx::query_scalar("SELECT GREATEST($1::timestamptz, clock_timestamp())")
                    .bind(now)
                    .fetch_one(&mut *tx)
                    .await?;
            let activation_cutoff = order.paykit_prepare_expires_at.map(|deadline| {
                deadline
                    - chrono::Duration::seconds(
                        crate::payment_methods::UPSTREAM_HOLD_CLOCK_SKEW_SECONDS,
                    )
            });
            let hold_live = if let Some(auction_aggregate_id) = &order.auction_aggregate_id {
                // An auction order never takes a bind hold: its inventory
                // hold is the winner's reservation (`acquire_payment_hold`).
                // Read it under this transaction so the reservation sweep
                // cannot flip it while the guard decides. Upstream starts
                // the payment window at activation, so the window must end
                // one skew margin before the shown hold (reservation - one
                // margin): Paykit's activation clock may run up to one
                // margin ahead, and its deadline then still fits the hold.
                let reservation_expires_at: Option<DateTime<Utc>> = if let Some(res_id) =
                    crate::handlers::auction_reservation_id(&mut *tx, order.id).await?
                {
                    sqlx::query_scalar(
                        "SELECT expires_at FROM reservations \
                             WHERE id = $1 AND listing_aggregate_id = $2 AND buyer_pubky = $3 \
                               AND status = 'active' FOR SHARE",
                    )
                    .bind(res_id)
                    .bind(auction_aggregate_id)
                    .bind(&order.buyer_pubky)
                    .fetch_optional(&mut *tx)
                    .await?
                } else {
                    None
                };
                match (reservation_expires_at, order.paykit_payment_window_seconds) {
                    (Some(deadline), Some(seconds)) => {
                        crate::payment_methods::upstream_auction_window_fits(
                            deadline,
                            guard_now,
                            i64::from(seconds),
                        )
                    }
                    _ => false,
                }
            } else {
                order.stock_held
                    && order
                        .hold_expires_at
                        .is_some_and(|deadline| guard_now < deadline)
            };
            let activation_allowed =
                hold_live && activation_cutoff.is_some_and(|deadline| guard_now < deadline);
            if !activation_allowed {
                // No signed activate leaves this process. A previous attempt
                // may have committed remotely with a lost response, so record
                // the released attempt for signed-status reconciliation; do
                // not issue a blind remote void.
                tx.commit().await?;
                tracing::warn!(
                    order_id = %order.id,
                    activation_attempt = payload.activation_attempt,
                    "refused upstream paykit activation outside the original inventory hold boundary"
                );
                void_prepare_effects(pool, row.id, payload.order_id, now).await?;
                return Ok(true);
            }
        }
        let attempt = payload.activation_attempt + 1;
        sqlx::query(
            "UPDATE outbox SET payload = jsonb_set(payload, '{activation_attempt}', $2) \
             WHERE id = $1",
        )
        .bind(row.id)
        .bind(serde_json::json!(attempt))
        .execute(&mut *tx)
        .await?;
        let target = match order.paykit_api.as_deref() {
            Some("fork") => match (
                order.paykit_stack_endpoint.clone(),
                order.paykit_stack_id.clone(),
            ) {
                (Some(endpoint), Some(stack_id)) => {
                    PaykitLifecycleTarget::Fork { endpoint, stack_id }
                }
                _ => anyhow::bail!(
                    "preparing fork order {} is missing its persisted paykit pin",
                    payload.order_id
                ),
            },
            Some("upstream") => PaykitLifecycleTarget::Upstream {
                creator: order.seller_pubky.clone(),
            },
            other => anyhow::bail!(
                "preparing order {} has invalid paykit_api {:?}",
                payload.order_id,
                other
            ),
        };
        // A multi-asset request activates by its denomination and amount;
        // every other request by its satoshi total.
        let activation = match (
            order.paykit_amount_minor,
            order
                .paykit_asset
                .as_deref()
                .and_then(PaymentAsset::from_column),
            order
                .paykit_payment_amounts
                .as_ref()
                .and_then(OfferedAssets::from_json),
        ) {
            (Some(amount_minor), Some(denomination), Some(offered)) => {
                Activation::Assets(ActivationTerms {
                    denomination,
                    amount_minor: u64::try_from(amount_minor).map_err(|_| {
                        anyhow::anyhow!(
                            "order {} paykit_amount_minor is negative",
                            payload.order_id
                        )
                    })?,
                    offered,
                })
            }
            (None, _, _) => {
                let Some(total_sats) = order.paykit_total_sats else {
                    anyhow::bail!(
                        "preparing order {} is missing paykit_total_sats",
                        payload.order_id
                    );
                };
                Activation::Legacy(u64::try_from(total_sats).map_err(|_| {
                    anyhow::anyhow!("order {} paykit_total_sats is negative", payload.order_id)
                })?)
            }
            _ => anyhow::bail!(
                "preparing order {} carries incomplete multi-asset request terms",
                payload.order_id
            ),
        };
        tx.commit().await?;
        (target, activation, attempt)
    };
    let acknowledged = match &activation {
        Activation::Legacy(total_sats) => {
            match paykit
                .activate_payment_request(
                    &target,
                    payload.invoice_id,
                    *total_sats,
                    u64::try_from(attempt).unwrap_or(0),
                )
                .await
            {
                Ok(activated) if activated.total_sats != *total_sats => {
                    tracing::error!(
                        order_id = %payload.order_id,
                        persisted_total_sats = *total_sats,
                        activated_total_sats = activated.total_sats,
                        "ALERT paykit activate acknowledged a different total than persisted; \
                         voiding the bind"
                    );
                    void_prepare_effects(pool, row.id, payload.order_id, now).await?;
                    return Ok(true);
                }
                Ok(activated) => Ok((activated.activated_at, activated.payment_deadline)),
                Err(error) => Err(error),
            }
        }
        Activation::Assets(terms) => paykit
            .activate_marketplace_request(&target, payload.invoice_id, terms)
            .await
            .map(|activated| (activated.activated_at, activated.payment_deadline)),
    };
    match acknowledged {
        Ok((activated_at, payment_deadline)) => {
            let mut tx = pool.begin().await?;
            lock_order_payment(&mut tx, payload.order_id).await?;
            let bounds: Option<ActivationBounds> = sqlx::query_as(
                "SELECT hold_expires_at, paykit_prepare_expires_at, paykit_api \
                 FROM orders WHERE id = $1 FOR UPDATE",
            )
            .bind(payload.order_id)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(bounds) = bounds else {
                anyhow::bail!("activated paykit order {} vanished", payload.order_id);
            };
            if bounds.paykit_api.as_deref() == Some("upstream")
                && (bounds
                    .hold_expires_at
                    .is_none_or(|hold| payment_deadline > hold)
                    || bounds
                        .paykit_prepare_expires_at
                        .is_none_or(|prepare| activated_at >= prepare))
            {
                // Remote activation is already durable. Preserve its exact
                // terms and original local hold; alert instead of extending
                // inventory or blindly voiding a potentially live request.
                tracing::error!(
                    order_id = %payload.order_id,
                    %activated_at,
                    %payment_deadline,
                    prepare_expires_at = ?bounds.paykit_prepare_expires_at,
                    hold_expires_at = ?bounds.hold_expires_at,
                    "ALERT upstream paykit activation exceeded persisted inventory bounds"
                );
            }
            // Conditional on `preparing` under the row lock: a redelivered
            // row cannot apply the flip twice. An upstream hold shrinks to
            // the request's deadline plus the skew margin, so stock is not
            // held for a request the wallet already treats as expired.
            let flipped = sqlx::query(&format!(
                "UPDATE orders SET paykit_activation_state = 'active', \
                 paykit_request_state = 'pending', paykit_expires_at = $3, \
                 bitcoin_quote_expires_at = CASE \
                     WHEN bitcoin_quote_rate IS NULL THEN NULL ELSE $3 END, \
                 hold_expires_at = CASE WHEN paykit_api = 'fork' THEN $3 \
                     ELSE {UPSTREAM_ACTIVATED_HOLD} END, \
                 updated_at = $2 \
                 WHERE id = $1 AND paykit_activation_state = 'preparing'"
            ))
            .bind(payload.order_id)
            .bind(now)
            .bind(payment_deadline)
            .execute(&mut *tx)
            .await?;
            let retracked = flipped.rows_affected() == 0
                && track_invoice_live_after_void(
                    &mut tx,
                    payload.order_id,
                    payload.invoice_id,
                    now,
                )
                .await?;
            sqlx::query("UPDATE outbox SET delivered_at = $2 WHERE id = $1")
                .bind(row.id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            if flipped.rows_affected() == 1 {
                tracing::info!(
                    order_id = %payload.order_id,
                    invoice_id = %payload.invoice_id,
                    "activated a prepared bitcoin payment request"
                );
            }
            if retracked {
                tracing::error!(
                    order_id = %payload.order_id,
                    invoice_id = %payload.invoice_id,
                    "ALERT paykit_activated_after_cancel: the activation committed at paykit \
                     before the void; the cancelled order's request is tracked as pending"
                );
            }
            Ok(true)
        }
        Err(error) => match error {
            PaykitCommandError::PrepareExpired | PaykitCommandError::InvoiceFinalized => {
                tracing::warn!(
                    order_id = %payload.order_id,
                    error = ?error,
                    "paykit prepare is finalized; voiding the bind"
                );
                void_prepare_effects(pool, row.id, payload.order_id, now).await?;
                Ok(true)
            }
            PaykitCommandError::UnknownInvoice => {
                tracing::error!(
                    order_id = %payload.order_id,
                    invoice_id = %payload.invoice_id,
                    "ALERT paykit reports an unknown invoice (stack mixup); voiding the bind"
                );
                void_prepare_effects(pool, row.id, payload.order_id, now).await?;
                Ok(true)
            }
            PaykitCommandError::ActivationTotalMismatch => {
                tracing::error!(
                    order_id = %payload.order_id,
                    persisted_terms = ?activation,
                    "ALERT paykit refused activation with a total mismatch; voiding the bind"
                );
                void_prepare_effects(pool, row.id, payload.order_id, now).await?;
                Ok(true)
            }
            PaykitCommandError::StackIdentityMismatch => {
                tracing::error!(
                    order_id = %payload.order_id,
                    "ALERT the persisted paykit endpoint answered with a different stack \
                     identity; voiding the bind"
                );
                void_prepare_effects(pool, row.id, payload.order_id, now).await?;
                Ok(true)
            }
            PaykitCommandError::UnexpectedRejection(code) => {
                tracing::error!(
                    order_id = %payload.order_id,
                    code = %code,
                    "ALERT paykit activation hit an unknown contract state; voiding the bind"
                );
                void_prepare_effects(pool, row.id, payload.order_id, now).await?;
                Ok(true)
            }
            PaykitCommandError::Unavailable => {
                tracing::warn!(
                    order_id = %payload.order_id,
                    attempt,
                    "paykit activation unreachable; the row retries under its lease"
                );
                Ok(false)
            }
        },
    }
}

/// Locks the order's payment row. Every transaction that writes both an
/// order and its payment takes the payment first — cancel, settlement, and
/// the Paykit activation and void arms — so two of them racing on one order
/// wait on each other instead of deadlocking. Re-locking inside the same
/// transaction is a no-op.
async fn lock_order_payment(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT id FROM payments WHERE order_id = $1 FOR UPDATE")
        .bind(order_id)
        .fetch_optional(&mut **tx)
        .await?;
    Ok(())
}

/// Paykit reports the invoice published after the marketplace voided the
/// order's request (an activation that committed before the void landed).
/// A voided order that already left `pending_payment` goes back to
/// tracking that same invoice as `active` / `pending`, and an unpaid Paykit
/// payment on it expires, so the status poll's observation tail keeps
/// watching and any settlement is late money. Returns whether the order
/// was re-tracked.
async fn track_invoice_live_after_void(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    invoice_id: Uuid,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    lock_order_payment(tx, order_id).await?;
    let retracked = sqlx::query(
        "UPDATE orders SET paykit_activation_state = 'active', \
         paykit_request_state = 'pending', updated_at = $3 \
         WHERE id = $1 AND paykit_invoice_id = $2 \
         AND paykit_activation_state = 'voided' AND state <> 'pending_payment'",
    )
    .bind(order_id)
    .bind(invoice_id)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    if retracked.rows_affected() == 0 {
        return Ok(false);
    }
    let unpaid: Option<(Uuid, i64, String)> = sqlx::query_as(
        "UPDATE payments p SET state = 'expired', revision = p.revision + 1, updated_at = $2 \
         FROM orders o WHERE o.id = $1 AND p.order_id = o.id \
         AND p.adapter = 'paykit' AND p.state = 'awaiting_entitlement' \
         RETURNING p.id, p.revision, o.buyer_pubky",
    )
    .bind(order_id)
    .bind(now)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((payment_id, revision, buyer_pubky)) = unpaid {
        crate::executor::insert_event(
            tx,
            Uuid::new_v4(),
            &ids::payment_aggregate_id(payment_id),
            revision,
            &buyer_pubky,
            "payment.expired",
            now,
        )
        .await?;
    }
    Ok(true)
}

/// Delivers one `paykit.void` row (the preparing-order hold-expiry hard
/// bound, a buyer cancel of a `preparing` request, or an activation refused
/// for an order that is no longer payable): an idempotent void retried
/// under the ordinary lease until delivered or 24 h old, then stamped with
/// a `gave_up` log.
async fn deliver_paykit_void(
    pool: &PgPool,
    paykit: &PaykitClient,
    row: &ClaimedOutboxRow,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    if row.created_at + chrono::Duration::hours(24) <= now {
        tracing::warn!(
            row_id = row.id,
            "gave_up delivering a paykit.void row after 24h; stamping it delivered"
        );
        stamp_delivered_only(pool, row.id, now).await?;
        return Ok(true);
    }
    let parsed_void = (|| -> anyhow::Result<(Uuid, &str, PaykitLifecycleTarget)> {
        let invoice_id: Uuid = payload_str(&row.payload, "invoice_id", row.id)?
            .parse()
            .map_err(|_| anyhow::anyhow!("outbox row {} invoice_id is not a uuid", row.id))?;
        let reason = payload_str(&row.payload, "reason", row.id)?;
        let target = match row.payload["paykit_api"].as_str().unwrap_or("fork") {
            "fork" => PaykitLifecycleTarget::Fork {
                stack_id: payload_str(&row.payload, "stack_id", row.id)?.to_string(),
                endpoint: payload_str(&row.payload, "stack_endpoint", row.id)?.to_string(),
            },
            "upstream" => PaykitLifecycleTarget::Upstream {
                creator: payload_str(&row.payload, "creator", row.id)?.to_string(),
            },
            value => anyhow::bail!("outbox row {} has invalid paykit_api {value}", row.id),
        };
        Ok((invoice_id, reason, target))
    })();
    let (invoice_id, reason, target) = match parsed_void {
        Ok(parsed) => parsed,
        Err(error) => {
            tracing::error!(
                row_id = row.id,
                %error,
                "quarantining malformed paykit.void outbox row"
            );
            quarantine_outbox_row(pool, row.id, OutboxQuarantine::MalformedPaykitPayload, now)
                .await?;
            return Ok(false);
        }
    };
    match paykit
        .void_payment_request(&target, invoice_id, reason)
        .await
    {
        Ok(voided) => {
            tracing::info!(
                invoice_id = %invoice_id,
                state = %voided.state,
                "delivered a paykit void"
            );
            stamp_delivered_only(pool, row.id, now).await?;
            Ok(true)
        }
        // Idempotent by contract (§B.11.6): the invoice is already in a
        // final state, so the caller's intent is satisfied.
        Err(PaykitCommandError::PrepareExpired) | Err(PaykitCommandError::UnknownInvoice) => {
            stamp_delivered_only(pool, row.id, now).await?;
            Ok(true)
        }
        // Paykit refuses to void a published invoice: the activation won
        // the race. The order must keep watching it so any money reaching
        // it takes the late-money fork.
        Err(PaykitCommandError::InvoiceFinalized) => {
            let order_id: Option<Uuid> = row.payload["order_id"]
                .as_str()
                .and_then(|value| value.parse().ok());
            let mut tx = pool.begin().await?;
            let retracked = match order_id {
                Some(order_id) => {
                    track_invoice_live_after_void(&mut tx, order_id, invoice_id, now).await?
                }
                None => false,
            };
            sqlx::query("UPDATE outbox SET delivered_at = $2 WHERE id = $1")
                .bind(row.id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            if retracked {
                tracing::error!(
                    row_id = row.id,
                    invoice_id = %invoice_id,
                    reason = %reason,
                    "ALERT paykit_activated_after_cancel: paykit refused the void of a published \
                     invoice; the order's request is tracked as pending"
                );
            }
            Ok(true)
        }
        Err(PaykitCommandError::StackIdentityMismatch) => {
            tracing::error!(
                row_id = row.id,
                invoice_id = %invoice_id,
                "ALERT paykit void refused with a stack identity mismatch; stamping delivered"
            );
            stamp_delivered_only(pool, row.id, now).await?;
            Ok(true)
        }
        Err(PaykitCommandError::ActivationTotalMismatch)
        | Err(PaykitCommandError::UnexpectedRejection(_)) => {
            tracing::error!(
                row_id = row.id,
                invoice_id = %invoice_id,
                "ALERT paykit void hit an unknown contract state; stamping delivered"
            );
            stamp_delivered_only(pool, row.id, now).await?;
            Ok(true)
        }
        Err(PaykitCommandError::Unavailable) => {
            tracing::warn!(
                row_id = row.id,
                invoice_id = %invoice_id,
                "paykit void unreachable; the row retries under its lease"
            );
            Ok(false)
        }
    }
}

/// One claimed pending correlation. The bundle id leaves this struct only
/// as ciphertext; a derived Debug would print bytes, not the secret.
#[derive(Debug, sqlx::FromRow)]
struct ClaimedCorrelation {
    id: Uuid,
    payment_id: Uuid,
    creator_pubky: String,
    bundle_id_ciphertext: Vec<u8>,
    last_observed_status: Option<String>,
    /// The facts sealed at preparation that a completed task must echo.
    /// Absent only on correlations registered before preparation existed.
    client_reference_ciphertext: Option<Vec<u8>>,
    expected_resource_ciphertext: Option<Vec<u8>>,
    criterion_id: Option<String>,
}

/// Claims a batch of pending correlations due for a lifecycle lookup by
/// stamping `last_checked_at`. The stamp is the only pre-effect write, so a
/// holder that dies after claiming loses nothing: the row stays `pending`
/// and is re-verified once the poll interval elapses. Only `registered`
/// rows with a non-null bundle are claimable (the same predicates as the
/// `payment_locks_correlations_pending_idx` partial index): a prepared row
/// has no bundle to look up and must never enter the batch.
async fn claim_due_correlations(
    pool: &PgPool,
    now: DateTime<Utc>,
    poll_seconds: i64,
) -> Result<Vec<ClaimedCorrelation>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE payment_locks_correlations SET last_checked_at = $1, updated_at = $1 \
         WHERE id IN (\
             SELECT id FROM payment_locks_correlations \
             WHERE verification_state = 'pending' \
             AND preparation_state = 'registered' \
             AND bundle_id_ciphertext IS NOT NULL \
             AND (last_checked_at IS NULL OR last_checked_at <= $2) \
             ORDER BY last_checked_at ASC NULLS FIRST LIMIT $3 FOR UPDATE SKIP LOCKED\
         ) RETURNING id, payment_id, creator_pubky, bundle_id_ciphertext, last_observed_status, \
         client_reference_ciphertext, expected_resource_ciphertext, criterion_id",
    )
    .bind(now)
    .bind(now - chrono::Duration::seconds(poll_seconds))
    .bind(LOCKS_VERIFY_BATCH_SIZE)
    .fetch_all(pool)
    .await
}

/// Appends one reconciliation-history row (append-only by trigger).
async fn insert_observation(
    tx: &mut Transaction<'_, Postgres>,
    correlation_id: Uuid,
    observed_status: &str,
    outcome: &str,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO payment_locks_observations (correlation_id, observed_status, outcome, \
         observed_at) VALUES ($1, $2, $3, $4)",
    )
    .bind(correlation_id)
    .bind(observed_status)
    .bind(outcome)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Records a non-terminal upstream status (pending / in_progress /
/// not_found). History rows are appended only on change, so steady polling
/// does not grow the table.
async fn record_status_observation(
    pool: &PgPool,
    row: &ClaimedCorrelation,
    observed_status: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    if row.last_observed_status.as_deref() == Some(observed_status) {
        return Ok(());
    }
    let mut tx = pool.begin().await?;
    // A pass that read a non-terminal status before another pass refused or
    // ended the correlation must not overwrite that terminal record, and a
    // pass that read the same stale status as a concurrent one must not
    // record the change twice.
    let observed = sqlx::query(
        "UPDATE payment_locks_correlations SET last_observed_status = $2, updated_at = $3 \
         WHERE id = $1 AND verification_state = 'pending' \
         AND last_observed_status IS DISTINCT FROM $2",
    )
    .bind(row.id)
    .bind(observed_status)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    if observed.rows_affected() == 1 {
        insert_observation(&mut tx, row.id, observed_status, "none", now).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Records a terminal upstream failure (`failed`/`expired` from Locks) and
/// stops polling the lifecycle. The payment is deliberately untouched: an
/// upstream failure is not a marketplace expiry (ADR-0019 §7) — the payment
/// window moves the payment to `expired` on its own schedule.
async fn record_upstream_terminal(
    pool: &PgPool,
    row: &ClaimedCorrelation,
    observed_status: &str,
    verification_state: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let mut tx = pool.begin().await?;
    let flipped = sqlx::query(
        "UPDATE payment_locks_correlations SET verification_state = $2, \
         last_observed_status = $3, updated_at = $4 \
         WHERE id = $1 AND verification_state = 'pending'",
    )
    .bind(row.id)
    .bind(verification_state)
    .bind(observed_status)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    if flipped.rows_affected() == 1 {
        insert_observation(&mut tx, row.id, observed_status, "none", now).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Stops polling a correlation whose completed task carries a binding for
/// different terms (`binding_mismatch`), and records why. The payment is
/// deliberately untouched, exactly like an upstream failure: the task is
/// write-once, so a refused binding can never become a match, and the
/// payment window moves the payment to `expired` on its own schedule. No
/// value from either side of the comparison is stored.
async fn record_binding_refusal(
    pool: &PgPool,
    row: &ClaimedCorrelation,
    outcome: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let mut tx = pool.begin().await?;
    let flipped = sqlx::query(
        "UPDATE payment_locks_correlations SET verification_state = 'upstream_failed', \
         last_observed_status = $2, updated_at = $3 \
         WHERE id = $1 AND verification_state = 'pending'",
    )
    .bind(row.id)
    .bind(outcome)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    if flipped.rows_affected() == 1 {
        insert_observation(&mut tx, row.id, "completed", outcome, now).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// How long a completed task whose binding is malformed, or whose sealed
/// facts do not open, is retried before its payment is parked. Measured from
/// the first such sighting (an append-only observation row), never from the
/// payment state: a late completion legitimately polls an expired payment.
pub const LOCKS_UNVERIFIED_RETRY_SECONDS: i64 = 86_400;

/// The observation outcome marking the first sighting of `label` while it
/// is still being retried.
fn unverified_retry_outcome(label: &str) -> String {
    format!("retry_{label}")
}

/// Parks the payment of a completed task that cannot be verified against the
/// prepared payment (`label` is one of [`crate::locks::unverified`]). The
/// task never confirms anything: the correlation stops polling with the
/// static label and one observation row, and an `awaiting_entitlement` or
/// `expired` payment moves to `manual_review` so the fact is retained for an
/// operator instead of being dropped. The held-window sweep still releases
/// the order's stock at the end of the payment window
/// ([`SWEEPABLE_PAYMENT`]).
///
/// Lock order is payment, then correlation, as in every confirmation path.
/// The correlation compare-and-swap is the exactly-once gate: a second pass
/// or a redelivered observation finds it no longer `pending` and changes
/// nothing. Returns whether this call parked the payment.
async fn park_unverified_completion(
    pool: &PgPool,
    row: &ClaimedCorrelation,
    label: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let payment_state: Option<(String,)> =
        sqlx::query_as("SELECT state FROM payments WHERE id = $1 FOR UPDATE")
            .bind(row.payment_id)
            .fetch_optional(&mut *tx)
            .await?;
    let Some((payment_state,)) = payment_state else {
        anyhow::bail!("correlation {} references a missing payment", row.id);
    };
    let flipped = sqlx::query(
        "UPDATE payment_locks_correlations SET verification_state = 'upstream_failed', \
         last_observed_status = $2, updated_at = $3 \
         WHERE id = $1 AND verification_state = 'pending'",
    )
    .bind(row.id)
    .bind(label)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    if flipped.rows_affected() != 1 {
        tx.rollback().await?;
        return Ok(false);
    }
    insert_observation(&mut tx, row.id, "completed", label, now).await?;
    let parked = if matches!(payment_state.as_str(), "awaiting_entitlement" | "expired") {
        let (revision, buyer_pubky): (i64, String) = sqlx::query_as(
            "UPDATE payments SET state = 'manual_review', revision = revision + 1, \
             manual_review_entered_at = $3, updated_at = $3 \
             WHERE id = $1 AND state = $2 RETURNING revision, buyer_pubky",
        )
        .bind(row.payment_id)
        .bind(&payment_state)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;
        crate::executor::insert_event(
            &mut tx,
            row.id,
            &ids::payment_aggregate_id(row.payment_id),
            revision,
            &buyer_pubky,
            "payment.manual_review",
            now,
        )
        .await?;
        true
    } else {
        false
    };
    tx.commit().await?;
    tracing::warn!(
        correlation_id = %row.id,
        payment_id = %row.payment_id,
        outcome = label,
        parked,
        "completed locks task cannot be verified against the prepared payment; it confirms nothing"
    );
    Ok(parked)
}

/// A completed task that cannot be verified yet for a reason that may be
/// operational (a malformed binding body, sealed facts that do not open under
/// the configured key). The first sighting is recorded once; the row stays
/// `pending` and is retried until [`LOCKS_UNVERIFIED_RETRY_SECONDS`] after
/// that sighting, then the payment is parked under `label`. Returns
/// `Some(parked)` once the bound is reached or another pass already settled
/// the correlation, `None` while still retrying.
///
/// The first sighting is read and recorded under the correlation row lock,
/// so two passes over the same row record it once; the lock is released
/// before parking, which takes the payment row first.
async fn bound_unverified_retry(
    pool: &PgPool,
    row: &ClaimedCorrelation,
    label: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<Option<bool>> {
    let retry_outcome = unverified_retry_outcome(label);
    let mut tx = pool.begin().await?;
    let pending: Option<(Uuid,)> = sqlx::query_as(
        "SELECT id FROM payment_locks_correlations \
         WHERE id = $1 AND verification_state = 'pending' FOR UPDATE",
    )
    .bind(row.id)
    .fetch_optional(&mut *tx)
    .await?;
    if pending.is_none() {
        tx.rollback().await?;
        return Ok(Some(false));
    }
    let first_seen: Option<DateTime<Utc>> = sqlx::query_scalar(
        "SELECT min(observed_at) FROM payment_locks_observations \
         WHERE correlation_id = $1 AND observed_status = 'completed' AND outcome = $2",
    )
    .bind(row.id)
    .bind(&retry_outcome)
    .fetch_one(&mut *tx)
    .await?;
    let Some(first_seen) = first_seen else {
        sqlx::query(
            "UPDATE payment_locks_correlations SET last_observed_status = $2, updated_at = $3 \
             WHERE id = $1",
        )
        .bind(row.id)
        .bind(&retry_outcome)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        insert_observation(&mut tx, row.id, "completed", &retry_outcome, now).await?;
        tx.commit().await?;
        return Ok(None);
    };
    tx.rollback().await?;
    if now - first_seen < chrono::Duration::seconds(LOCKS_UNVERIFIED_RETRY_SECONDS) {
        return Ok(None);
    }
    park_unverified_completion(pool, row, label, now)
        .await
        .map(Some)
}

/// Marks the correlation completed inside the caller's effect transaction.
async fn mark_correlation_completed(
    tx: &mut Transaction<'_, Postgres>,
    correlation_id: Uuid,
    outcome: &str,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    let flipped = sqlx::query(
        "UPDATE payment_locks_correlations SET verification_state = 'completed', \
         last_observed_status = 'completed', completed_at = $2, updated_at = $2 \
         WHERE id = $1 AND verification_state = 'pending'",
    )
    .bind(correlation_id)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    if flipped.rows_affected() == 1 {
        insert_observation(tx, correlation_id, "completed", outcome, now).await?;
    }
    Ok(())
}

/// Moves the payment to `manual_review` from `from_state` (a completion that
/// can no longer confirm the order: verified after the marketplace window,
/// or refused by the confirmation invariants). The compare-and-swap makes a
/// redelivered completion harmless, and the correlation plus its observation
/// row retain the history — a late completion is never silently discarded.
async fn apply_manual_review(
    pool: &PgPool,
    row: &ClaimedCorrelation,
    from_state: &str,
    keys: crate::ConfirmKeys<'_>,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let payment: Option<PaymentRow> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE id = $1 FOR UPDATE"
    ))
    .bind(row.payment_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(payment) = payment else {
        let now = keys.clock.map_or(now, |clock| now.max(clock.now()));
        mark_correlation_completed(&mut tx, row.id, "none", now).await?;
        tx.commit().await?;
        return Ok(false);
    };
    let order = fetch_order_for_update(&mut tx, payment.order_id).await?;
    let lapsed_auction_hold = match order.as_ref() {
        Some(order) if payment.state == "awaiting_entitlement" => Box::pin(
            crate::bitcoin_review::materialize_lapsed_auction_hold(&mut tx, keys, order, || {
                keys.clock.map_or(now, |clock| now.max(clock.now()))
            }),
        )
        .await
        .map_err(|failure| {
            anyhow::anyhow!(
                "auction hold check for correlation {} failed: {:?}",
                row.id,
                std::mem::discriminant(&failure)
            )
        })?,
        _ => false,
    };
    let fallback_now = keys.clock.map_or(now, |clock| now.max(clock.now()));
    if payment.state == "expired" || lapsed_auction_hold {
        if let Some(order) = order {
            return Box::pin(apply_late_locks_lifecycle(
                tx,
                row,
                keys,
                &payment,
                &order,
                fallback_now,
            ))
            .await;
        }
    }
    let updated: Option<(i64, String)> = sqlx::query_as(
        "UPDATE payments SET state = 'manual_review', revision = revision + 1, \
         manual_review_entered_at = $3, updated_at = $3 \
         WHERE id = $1 AND state = $2 RETURNING revision, buyer_pubky",
    )
    .bind(row.payment_id)
    .bind(from_state)
    .bind(fallback_now)
    .fetch_optional(&mut *tx)
    .await?;
    let applied = match updated {
        Some((revision, buyer_pubky)) => {
            crate::executor::insert_event(
                &mut tx,
                row.id,
                &ids::payment_aggregate_id(row.payment_id),
                revision,
                &buyer_pubky,
                "payment.manual_review",
                fallback_now,
            )
            .await?;
            mark_correlation_completed(&mut tx, row.id, "manual_review", fallback_now).await?;
            true
        }
        None => {
            // The payment moved concurrently (e.g. confirmed or already under
            // review); keep the completed fact.
            mark_correlation_completed(&mut tx, row.id, "none", fallback_now).await?;
            false
        }
    };
    tx.commit().await?;
    Ok(applied)
}

async fn apply_late_locks_lifecycle(
    mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
    row: &ClaimedCorrelation,
    keys: crate::ConfirmKeys<'_>,
    payment: &PaymentRow,
    order: &crate::model::OrderRow,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    match Box::pin(apply_late_money(
        &mut tx,
        keys,
        payment,
        order,
        false,
        false,
        row.id,
        &payment.buyer_pubky,
        now,
    ))
    .await
    {
        Ok(outcome) => {
            let correlation_outcome = match outcome {
                LateMoneyOutcome::CompletedOrder { .. } => "payment_confirmed",
                LateMoneyOutcome::RefundRequired { .. }
                | LateMoneyOutcome::HeldLateSettlement { .. }
                | LateMoneyOutcome::SellerReview { .. }
                | LateMoneyOutcome::AmountMismatch { .. } => "manual_review",
            };
            mark_correlation_completed(
                &mut tx,
                row.id,
                correlation_outcome,
                outcome.processed_at(),
            )
            .await?;
            tx.commit().await?;
            tracing::info!(
                payment_id = %payment.id,
                correlation_id = %row.id,
                ?outcome,
                "verified locks completion after the payment window; applied late-money fork"
            );
            Ok(true)
        }
        Err(failure) => {
            tx.rollback().await?;
            anyhow::bail!(
                "late locks completion for {} failed: {:?}",
                row.id,
                std::mem::discriminant(&failure)
            );
        }
    }
}

/// Applies one independently verified completed Locks result. Advances
/// `awaiting_entitlement → confirmed` exactly once (payment CAS + the
/// `events_one_payment_confirmed` unique index); routes a completion that
/// arrives after marketplace expiry — or one whose order can no longer be
/// confirmed — to `manual_review`; treats an already-advanced payment as a
/// harmless duplicate.
async fn apply_completed_lifecycle(
    pool: &PgPool,
    row: &ClaimedCorrelation,
    keys: crate::ConfirmKeys<'_>,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let payment: Option<PaymentRow> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE id = $1 FOR UPDATE"
    ))
    .bind(row.payment_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(payment) = payment else {
        anyhow::bail!("correlation {} references a missing payment", row.id);
    };

    match payment.state.as_str() {
        "awaiting_entitlement" => {
            let Some(order) = fetch_order_for_update(&mut tx, payment.order_id).await? else {
                anyhow::bail!("correlation {} references a missing order", row.id);
            };
            let lapsed_auction_hold =
                Box::pin(crate::bitcoin_review::materialize_lapsed_auction_hold(
                    &mut tx,
                    keys,
                    &order,
                    || keys.clock.map_or(now, |clock| now.max(clock.now())),
                ))
                .await
                .map_err(|failure| {
                    anyhow::anyhow!(
                        "auction hold check for correlation {} failed: {:?}",
                        row.id,
                        std::mem::discriminant(&failure)
                    )
                })?;
            if lapsed_auction_hold {
                return Box::pin(apply_late_locks_lifecycle(
                    tx, row, keys, &payment, &order, now,
                ))
                .await;
            }
            let order_for_refund = order.clone();
            match Box::pin(confirm_order(
                &mut tx,
                &payment.buyer_pubky,
                row.id,
                &payment,
                order,
                keys,
                now,
            ))
            .await?
            {
                Ok((order, _receipt, _receipt_event_id, confirm_now)) => {
                    let (revision,): (i64,) = sqlx::query_as(
                        "UPDATE payments SET state = 'confirmed', revision = revision + 1, \
                         updated_at = $2 WHERE id = $1 RETURNING revision",
                    )
                    .bind(payment.id)
                    .bind(confirm_now)
                    .fetch_one(&mut *tx)
                    .await?;
                    let event_id = crate::executor::insert_event(
                        &mut tx,
                        row.id,
                        &ids::payment_aggregate_id(payment.id),
                        revision,
                        &payment.buyer_pubky,
                        "payment.confirmed",
                        confirm_now,
                    )
                    .await?;
                    insert_notification_intent(
                        &mut tx,
                        event_id,
                        "payment_confirmed",
                        &order.seller_pubky,
                        &payment.buyer_pubky,
                        &ids::order_aggregate_id(order.id),
                        None,
                        confirm_now,
                    )
                    .await?;
                    mark_correlation_completed(&mut tx, row.id, "payment_confirmed", confirm_now)
                        .await?;
                    tx.commit().await?;
                    tracing::info!(
                        payment_id = %payment.id,
                        correlation_id = %row.id,
                        "confirmed payment on verified locks completion"
                    );
                    Ok(true)
                }
                Err(failure)
                    if failure.reason()
                        == Some(crate::handlers::payment::REASON_AUCTION_WINDOW_ENDED) =>
                {
                    Box::pin(apply_late_locks_lifecycle(
                        tx,
                        row,
                        keys,
                        &payment,
                        &order_for_refund,
                        now,
                    ))
                    .await
                }
                Err(failure) => {
                    // The entitlement is real but the order can no longer be
                    // confirmed (e.g. annual cap). Roll back the partial
                    // confirmation effects, then retain the fact under manual
                    // review.
                    tx.rollback().await?;
                    tracing::warn!(
                        payment_id = %payment.id,
                        correlation_id = %row.id,
                        code = ?failure.code(),
                        "verified locks completion could not confirm the order; routing to manual review"
                    );
                    Box::pin(apply_manual_review(
                        pool,
                        row,
                        "awaiting_entitlement",
                        keys,
                        now,
                    ))
                    .await
                }
            }
        }
        "expired" => {
            let Some(order) = fetch_order_for_update(&mut tx, payment.order_id).await? else {
                anyhow::bail!("correlation {} references a missing order", row.id);
            };
            Box::pin(apply_late_locks_lifecycle(
                tx, row, keys, &payment, &order, now,
            ))
            .await
        }

        _ => {
            // Already confirmed or under review: a duplicate or reordered
            // completion has no further effect.
            mark_correlation_completed(&mut tx, row.id, "none", now).await?;
            tx.commit().await?;
            Ok(false)
        }
    }
}

/// Applies the independently verified lifecycle outcome for ONE claimed
/// correlation. Errors propagate to the caller's per-item handler — one
/// bad row must never stall the rest of the claimed batch.
async fn apply_locks_lookup_outcome(
    state: &AppState,
    locks: &LocksRuntime,
    row: &ClaimedCorrelation,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let bundle_id = locks
        .keys
        .decrypt_bundle_id(row.payment_id, &row.bundle_id_ciphertext)
        .map_err(|error| anyhow::anyhow!("correlation {} cannot be decrypted: {error}", row.id))?;
    let outcome = locks.client.lookup(&row.creator_pubky, &bundle_id).await;
    match outcome {
        LocksLookupOutcome::Completed(binding) => {
            let (Some(reference), Some(resource), Some(criterion_id)) = (
                row.client_reference_ciphertext.as_deref(),
                row.expected_resource_ciphertext.as_deref(),
                row.criterion_id.as_deref(),
            ) else {
                // A correlation registered before preparation existed has
                // nothing to compare the task against, so it cannot qualify;
                // the buyer may still have paid, so the fact is parked.
                return park_unverified_completion(
                    &state.pool,
                    row,
                    crate::locks::unverified::UNVERIFIABLE,
                    now,
                )
                .await;
            };
            let Some(expected) =
                locks
                    .keys
                    .open_expected_binding(row.payment_id, reference, resource, criterion_id)
            else {
                return match bound_unverified_retry(
                    &state.pool,
                    row,
                    crate::locks::unverified::UNOPENABLE,
                    now,
                )
                .await?
                {
                    Some(parked) => Ok(parked),
                    None => Err(anyhow::anyhow!(
                        "correlation {} binding facts cannot be opened",
                        row.id
                    )),
                };
            };
            match LocksClientBinding::verify(binding.as_ref(), &expected) {
                Ok(()) => {
                    apply_completed_lifecycle(&state.pool, row, state.confirm_keys(), now).await
                }
                Err(BindingRefusal::Missing) => {
                    park_unverified_completion(
                        &state.pool,
                        row,
                        BindingRefusal::Missing.outcome(),
                        now,
                    )
                    .await
                }
                Err(
                    refusal @ BindingRefusal::Mismatch {
                        client_reference,
                        lock_resource,
                        criterion_ids,
                    },
                ) => {
                    tracing::warn!(
                        correlation_id = %row.id,
                        payment_id = %row.payment_id,
                        client_reference,
                        lock_resource,
                        criterion_ids,
                        "completed locks task refused: the client binding differs from the prepared payment"
                    );
                    record_binding_refusal(&state.pool, row, refusal.outcome(), now).await?;
                    Ok(false)
                }
            }
        }
        LocksLookupOutcome::CompletedMalformedBinding => {
            Ok(
                bound_unverified_retry(&state.pool, row, crate::locks::unverified::MALFORMED, now)
                    .await?
                    .unwrap_or(false),
            )
        }
        LocksLookupOutcome::Status(LocksTaskStatus::Failed) => {
            record_upstream_terminal(&state.pool, row, "failed", "upstream_failed", now).await?;
            Ok(false)
        }
        LocksLookupOutcome::Status(LocksTaskStatus::Expired) => {
            record_upstream_terminal(&state.pool, row, "expired", "upstream_expired", now).await?;
            Ok(false)
        }
        LocksLookupOutcome::Status(LocksTaskStatus::Pending) => {
            record_status_observation(&state.pool, row, "pending", now).await?;
            Ok(false)
        }
        LocksLookupOutcome::Status(LocksTaskStatus::InProgress) => {
            record_status_observation(&state.pool, row, "in_progress", now).await?;
            Ok(false)
        }
        LocksLookupOutcome::NotFound => {
            record_status_observation(&state.pool, row, "not_found", now).await?;
            Ok(false)
        }
        LocksLookupOutcome::Unavailable => {
            // Transport/status trouble stays pending and retryable
            // (Locks v1 has no terminal payment failure); the claim
            // stamp already deferred the next attempt.
            Ok(false)
        }
    }
}

const WORKER_HTTP_CONCURRENCY: usize = 8;

/// One Locks verification pass: claims due pending correlations, performs
/// the independent lifecycle lookup for each, and applies the outcome.
/// Returns the number of payments advanced (confirmed or manual review).
/// A per-item failure (an undecryptable bundle id, an unopenable sealed
/// pickup row, a database error mid-effect) is logged with the correlation
/// identity and the pass CONTINUES with the rest of the claimed batch:
/// one bad row is never head-of-line for the others.
pub async fn verify_due_locks_lifecycles(
    state: &AppState,
    locks: &LocksRuntime,
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    let claimed = claim_due_correlations(&state.pool, now, state.config.locks_poll_seconds).await?;
    let outcomes = crate::run_bounded(&claimed, WORKER_HTTP_CONCURRENCY, |row| async move {
        match Box::pin(apply_locks_lookup_outcome(state, locks, row, now)).await {
            Ok(true) => 1u64,
            Ok(false) => 0u64,
            Err(error) => {
                tracing::error!(
                    correlation_id = %row.id,
                    payment_id = %row.payment_id,
                    error = %error,
                    "locks verification failed for a claimed correlation; continuing the batch"
                );
                0u64
            }
        }
    })
    .await;
    Ok(outcomes.into_iter().sum())
}

/// One claimed pending paykit-verified bitcoin order.
#[derive(Debug, sqlx::FromRow)]
struct ClaimedPaykitOrder {
    id: Uuid,
    payment_id: Uuid,
    buyer_pubky: String,
    seller_pubky: String,
    paykit_invoice_id: Uuid,
    paykit_api: String,
    paykit_request_reference: String,
    paykit_request_state: String,
    paykit_expires_at: Option<DateTime<Utc>>,
    paykit_allocation_mode: Option<String>,
    paykit_stack_id: Option<String>,
    paykit_stack_endpoint: Option<String>,
    /// The seller's Bitcoin confirmation option frozen at the payment start
    /// (`orders.seller_confirms_bitcoin`); NULL reads as not opted in.
    seller_confirms_bitcoin: Option<bool>,
    /// Who marks the order paid, frozen at the payment start
    /// (`orders.payment_confirmation`); NULL reads as `automatic`.
    payment_confirmation: Option<String>,
    /// Pre-HTTP claim/check/finality snapshot used to fence stale Paykit HTTP
    /// responses from overwriting newer finality transitions (for example a
    /// stale `final` response arriving after a newer check wrote `reverted`).
    paykit_last_checked_at: Option<DateTime<Utc>>,
    paykit_last_check_completed_at: Option<DateTime<Utc>>,
    payment_finality: Option<String>,
    payment_finality_at: Option<DateTime<Utc>>,
    payment_finality_fence: i64,
}

/// Returns `true` when another Paykit claim, completed check, invoice swap, or
/// finality transition overtook this poll while its HTTP request was in flight,
/// so applying its response to `orders.payment_finality` would risk promoting
/// a newly `reverted` transfer to terminal `final` or clobbering newer state.
fn is_stale_paykit_finality_poll(row: &ClaimedPaykitOrder, order: &crate::model::OrderRow) -> bool {
    let claim_changed = match (row.paykit_last_checked_at, order.paykit_last_checked_at) {
        (Some(claimed), Some(current)) => current != claimed,
        (Some(_), None) | (None, Some(_)) => true,
        (None, None) => false,
    };
    let newer_completed = match (
        row.paykit_last_checked_at,
        order.paykit_last_check_completed_at,
    ) {
        (Some(claimed), Some(completed)) => completed > claimed,
        _ => false,
    };
    let check_completed_moved =
        order.paykit_last_check_completed_at != row.paykit_last_check_completed_at;
    let finality_moved = order.payment_finality != row.payment_finality
        || order.payment_finality_at != row.payment_finality_at
        || order.payment_finality_fence != row.payment_finality_fence;
    let invoice_changed = order.paykit_invoice_id != Some(row.paykit_invoice_id);
    let method_rebound = !matches!(order.payment_method.as_deref(), Some("paykit" | "bitcoin"))
        || order.paykit_api.as_deref() != Some(row.paykit_api.as_str())
        || order.paykit_request_reference.as_deref() != Some(row.paykit_request_reference.as_str());
    claim_changed
        || newer_completed
        || check_completed_moved
        || finality_moved
        || invoice_changed
        || method_rebound
}

fn log_stale_paykit_poll(
    path: &'static str,
    row: &ClaimedPaykitOrder,
    order: &crate::model::OrderRow,
) {
    tracing::warn!(
        order_id = %row.id,
        path,
        pre_finality = ?row.payment_finality,
        current_finality = ?order.payment_finality,
        claimed_at = ?row.paykit_last_checked_at,
        current_checked_at = ?order.paykit_last_checked_at,
        pre_completed_at = ?row.paykit_last_check_completed_at,
        current_completed_at = ?order.paykit_last_check_completed_at,
        code = "usdt_finality_stale_poll_fenced",
        "fencing stale Paykit status response from mutating order payment/finality state"
    );
}

impl ClaimedPaykitOrder {
    /// Whether every on-time matching Paykit payment of this order, Bitcoin
    /// and USDT alike, waits for the seller's attestation
    /// (`PAYMENT_CONFIRMATION=seller` at the payment start). An order on the
    /// retired fork API keeps its creator's own mode.
    fn seller_confirms_payment(&self) -> bool {
        self.paykit_api == "upstream" && self.payment_confirmation.as_deref() == Some("seller")
    }

    /// Whether this order's Bitcoin payments wait for the seller: every
    /// payment of a seller-confirmed order, or the seller's own Bitcoin
    /// opt-in on an automatic one.
    fn seller_confirms_bitcoin_payment(&self) -> bool {
        self.seller_confirms_payment()
            || (self.paykit_api == "upstream" && self.seller_confirms_bitcoin == Some(true))
    }
}

/// Claims a batch of bitcoin orders due for a paykit status poll by stamping
/// `paykit_last_checked_at` — the only pre-effect write, so a crashed holder
/// loses nothing.
async fn claim_due_paykit_orders(
    pool: &PgPool,
    now: DateTime<Utc>,
    poll_seconds: i64,
) -> Result<Vec<ClaimedPaykitOrder>, sqlx::Error> {
    // Expired payments keep polling only while money was already DETECTED
    // on-chain: a settlement confirmed after the hold window elapsed must
    // surface as manual_review, never vanish. An expired order that never
    // saw a detection stops polling — except inside the §B.9 observation
    // tail, where a LATE FIRST observation can still arrive and must route
    // to manual_review, never to awaiting_seller_confirmation. Orders in
    // `awaiting_seller_confirmation` are claimed on the status-only path:
    // the poll refreshes facts and can never transition them to `paid`.
    // An order bound through `paykit` that is already paid keeps polling for
    // its USDT finality and, until the request's observation tail ends, for
    // money on the rail that did not pay it.
    sqlx::query_as(
        "UPDATE orders SET paykit_last_checked_at = $1, updated_at = updated_at \
         WHERE id IN (\
             SELECT o.id FROM orders o JOIN payments p ON p.order_id = o.id \
             WHERE p.adapter = 'paykit' \
             AND ((p.state = 'awaiting_entitlement' \
                   AND o.paykit_request_state IN ('pending', 'detected', 'awaiting_seller_confirmation')) \
                  OR (p.state = 'expired' AND o.paykit_request_state = 'detected' \
                      AND (COALESCE(o.paykit_expires_at, o.created_at) + INTERVAL '14 days' > $1 \
                           OR o.paykit_last_check_completed_at IS NULL \
                           OR o.paykit_last_check_completed_at < COALESCE(o.paykit_expires_at, o.created_at) + INTERVAL '14 days')) \
                  OR (p.state = 'expired' AND o.paykit_request_state = 'pending' \
                      AND o.paykit_expires_at IS NOT NULL \
                      AND o.paykit_expires_at + INTERVAL '24 hours' > $1) \
                  OR (p.state = 'confirmed' AND o.paykit_request_state = 'confirmed' \
                      AND o.payment_method = 'paykit' AND o.paykit_api = 'upstream' \
                      AND ((o.payment_finality IN ('pending', 'reverted') \
                            AND o.payment_finality_at + INTERVAL '7 days' > $1) \
                           OR ((o.paykit_second_rail_at IS NULL OR o.payment_asset = 'USDT') \
                               AND o.paykit_expires_at IS NOT NULL \
                               AND o.paykit_expires_at + INTERVAL '24 hours' > $1)))) \
             AND o.paykit_request_reference IS NOT NULL \
             AND (o.paykit_last_checked_at IS NULL OR o.paykit_last_checked_at <= $2) \
             ORDER BY o.paykit_last_checked_at ASC NULLS FIRST LIMIT $3 \
             FOR UPDATE OF o SKIP LOCKED\
         ) RETURNING id, payment_id, buyer_pubky, seller_pubky, paykit_invoice_id, paykit_api, \
         paykit_request_reference, paykit_request_state, paykit_expires_at, paykit_allocation_mode, \
         paykit_stack_id, paykit_stack_endpoint, seller_confirms_bitcoin, payment_confirmation, \
         paykit_last_checked_at, paykit_last_check_completed_at, payment_finality, \
         payment_finality_at, payment_finality_fence",
    )
    .bind(now)
    .bind(now - chrono::Duration::seconds(poll_seconds))
    .bind(PAYKIT_VERIFY_BATCH_SIZE)
    .fetch_all(pool)
    .await
}

/// Whether the observed amount differs from what the order offered. A
/// satoshi observation is compared only where the marketplace froze the
/// figure at bind (an FX-quoted order: `paykit_total_sats`). A USDT
/// observation is compared with the USDT amount paykit-server offered for the
/// request, and an observation that names no amount is never a mismatch here
/// (paykit-server's own `amount_matched` still decides).
pub(crate) fn observed_differs_from_offer(
    order: &crate::model::OrderRow,
    observation: &crate::payments::PaykitObservation,
) -> bool {
    match observation.asset {
        Some(AcceptedAsset::Usdt) => {
            let offered = order
                .paykit_payment_amounts
                .as_ref()
                .and_then(OfferedAssets::from_json)
                .and_then(|offered| offered.usdt_units);
            observation
                .observed_units
                .is_some_and(|observed| Some(observed) != offered)
        }
        _ => {
            order.bitcoin_quoted_sats.is_some()
                && observation
                    .observed_sats
                    .is_some_and(|observed| i64::try_from(observed).ok() != order.paykit_total_sats)
        }
    }
}

/// What one confirmed observation says about the money: whether the amount
/// matched, what was observed, whether paykit-server marked it late, and the
/// USDT leg when the observation is one.
#[derive(Clone, Copy)]
struct Settlement<'a> {
    amount_matched: bool,
    observation: &'a crate::payments::PaykitObservation,
    late_settlement: bool,
    usdt: Option<&'a PaykitUsdtObservation>,
}

impl<'a> Settlement<'a> {
    fn bitcoin(
        amount_matched: bool,
        observation: &'a crate::payments::PaykitObservation,
        late_settlement: bool,
    ) -> Self {
        Self {
            amount_matched,
            observation,
            late_settlement,
            usdt: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RailRecordOutcome {
    Recorded,
    NotApplicable,
    RefusedUnknownDenomination,
}

/// Records the rail that paid an order bound through `paykit`: the S1 asset
/// terms (`payment_asset`, network, amount, exponent, basis), the payment
/// row retyped to that asset, and, for USDT, the finality of the transfer.
/// Written once, under the caller's payment and order locks, by the first
/// settlement or review entry that sees money, so a later poll never moves
/// it. An order bound through the legacy `bitcoin` bind or the retired fork
/// API keeps its legacy shape and returns `NotApplicable`. An upstream
/// `paykit` order whose denomination cannot be mapped into rail/finality
/// accounting returns `RefusedUnknownDenomination` so the caller fails closed
/// instead of confirming an unfinalized payment without finality enforcement.
async fn record_settlement_rail(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    observation: &crate::payments::PaykitObservation,
    usdt: Option<&PaykitUsdtObservation>,
    now: DateTime<Utc>,
) -> anyhow::Result<RailRecordOutcome> {
    let Some(order) = fetch_order_for_update(tx, order_id).await? else {
        anyhow::bail!("paykit order {order_id} is missing while recording its rail");
    };
    if order.payment_method.as_deref() != Some("paykit") {
        return Ok(RailRecordOutcome::NotApplicable);
    }
    let asset = observation.asset.unwrap_or(AcceptedAsset::Btc);
    // A `paykit` order bound through the fork carries no denomination and no
    // request terms by design: its rail is Bitcoin and nothing is recorded.
    if order.paykit_asset.is_none() && order.paykit_amount_minor.is_none() && usdt.is_none() {
        return Ok(RailRecordOutcome::NotApplicable);
    }
    let Some(denomination) = order
        .paykit_asset
        .as_deref()
        .and_then(PaymentAsset::from_column)
    else {
        tracing::error!(
            order_id = %order.id,
            paykit_asset = ?order.paykit_asset,
            "ALERT paykit order carries a denomination this build does not know; \
             refusing automatic settlement so rail and finality accounting cannot fail open"
        );
        return Ok(RailRecordOutcome::RefusedUnknownDenomination);
    };
    let offered = order
        .paykit_payment_amounts
        .as_ref()
        .and_then(OfferedAssets::from_json)
        .or_else(|| {
            order
                .paykit_total_sats
                .and_then(|sats| u64::try_from(sats).ok())
                .map(|btc_sats| OfferedAssets {
                    btc_sats: Some(btc_sats),
                    usdt_units: None,
                })
        });
    let observed = match asset {
        AcceptedAsset::Btc => observation.observed_sats,
        AcceptedAsset::Usdt => observation.observed_units,
    };
    let Some(amount) = observed
        .or_else(|| offered.and_then(|offered| offered.amount(asset)))
        .and_then(|amount| i64::try_from(amount).ok())
    else {
        tracing::error!(
            order_id = %order.id,
            paykit_asset = ?order.paykit_asset,
            "ALERT paykit order settlement amount is missing or unrepresentable; \
             refusing automatic settlement"
        );
        return Ok(RailRecordOutcome::RefusedUnknownDenomination);
    };
    let Some(terms) = PaymentTerms::settled(denomination, asset, amount) else {
        tracing::error!(
            order_id = %order.id,
            paykit_asset = ?order.paykit_asset,
            amount,
            "ALERT paykit order settlement terms are invalid; refusing automatic settlement"
        );
        return Ok(RailRecordOutcome::RefusedUnknownDenomination);
    };
    if terms.store(tx, order_id).await? && asset == AcceptedAsset::Usdt {
        sqlx::query(
            "UPDATE payments SET amount_minor = $2, currency = 'USDT', exponent = 6, \
             updated_at = $3 WHERE order_id = $1",
        )
        .bind(order_id)
        .bind(amount)
        .bind(now)
        .execute(&mut **tx)
        .await?;
    }
    if let Some(usdt) = usdt {
        let finality = if usdt.finalized {
            let mut order_for_verify = order.clone();
            if order_for_verify.payment_amount_minor.is_none() {
                order_for_verify.payment_amount_minor = Some(amount);
            }
            match verify_finalized_usdt_transfer(&order_for_verify, usdt) {
                UsdtFinalityMatch::Original | UsdtFinalityMatch::Replacement { .. } => "final",
                UsdtFinalityMatch::LateReplacement {
                    replaced_txid,
                    replacement_txid,
                } => {
                    tracing::error!(
                        order_id = %order_id,
                        original_txid = ?replaced_txid,
                        replacement_txid = %replacement_txid,
                        code = "usdt_late_replacement_review",
                        "ALERT late USDT replacement transfer (paid_on_time = false) observed \
                         during settlement rail recording; keeping finality pending and routing \
                         for operator review"
                    );
                    flag_different_usdt_transfer(
                        tx,
                        &order_for_verify,
                        replaced_txid.as_deref(),
                        usdt,
                        now,
                    )
                    .await?;
                    "pending"
                }
                UsdtFinalityMatch::DifferentTransfer {
                    original_txid,
                    alternate_txid,
                } => {
                    tracing::error!(
                        order_id = %order_id,
                        original_txid = %original_txid,
                        alternate_txid = %alternate_txid,
                        code = "usdt_different_transfer_while_pending",
                        "ALERT initial finalized USDT observation carries a different tx hash \
                         than the previously recorded observation; keeping finality pending and \
                         routing for operator review"
                    );
                    flag_different_usdt_transfer(
                        tx,
                        &order_for_verify,
                        Some(&original_txid),
                        usdt,
                        now,
                    )
                    .await?;
                    "pending"
                }
                UsdtFinalityMatch::Rejected(reason) => {
                    tracing::error!(
                        order_id = %order_id,
                        tx_hash = %usdt.tx_hash,
                        reason,
                        code = "usdt_finality_initial_verification_rejected",
                        "ALERT initial finalized USDT observation failed transfer verification; \
                         recording pending finality so fulfillment stays blocked"
                    );
                    "pending"
                }
            }
        } else {
            "pending"
        };
        set_payment_finality(tx, order_id, finality, now).await?;
    }
    // Monotonically advance `paykit_last_check_completed_at` inside the same
    // settlement transaction for BOTH USDT and non-USDT rails so an older
    // stalled poll cannot overtake a freshly settled initial payment before
    // the post-tx completion stamp runs.
    sqlx::query(
        "UPDATE orders \
         SET paykit_last_check_completed_at = GREATEST(COALESCE(paykit_last_check_completed_at, $2), $2) \
         WHERE id = $1",
    )
    .bind(order_id)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(RailRecordOutcome::Recorded)
}

/// Moves a USDT payment's finality. `final` is terminal: a finalized transfer
/// cannot be reverted by a later poll, whatever the status then says.
/// Returns whether the value changed. A change bumps the order revision and
/// records one event, so clients that follow revisions see it.
async fn set_payment_finality(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    finality: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    Ok(
        set_payment_finality_returning_revision(tx, order_id, finality, None, now)
            .await?
            .is_some(),
    )
}

/// Promotes `orders.payment_finality` inside `tx`, optionally guarded by
/// `revision = required_revision`, records `payment.finality_changed`, and
/// returns the exact newly written `orders.revision`.
async fn set_payment_finality_returning_revision(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    finality: &str,
    required_revision: Option<i64>,
    now: DateTime<Utc>,
) -> anyhow::Result<Option<i64>> {
    let updated: Option<(i64,)> = sqlx::query_as(
        "UPDATE orders SET payment_finality = $2, payment_finality_at = $3, \
         paykit_last_check_completed_at = GREATEST(COALESCE(paykit_last_check_completed_at, $3), $3), \
         payment_finality_fence = payment_finality_fence + 1, \
         revision = revision + 1, updated_at = $3 \
         WHERE id = $1 AND payment_asset = 'USDT' \
         AND payment_finality IS DISTINCT FROM 'final' \
         AND payment_finality IS DISTINCT FROM $2 \
         AND ($4::bigint IS NULL OR revision = $4) \
         RETURNING revision",
    )
    .bind(order_id)
    .bind(finality)
    .bind(now)
    .bind(required_revision)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((revision,)) = updated else {
        return Ok(None);
    };
    crate::executor::insert_event(
        tx,
        Uuid::new_v4(),
        &ids::order_aggregate_id(order_id),
        revision,
        SYSTEM_ACTOR,
        "payment.finality_changed",
        now,
    )
    .await?;
    if finality == "reverted" {
        tracing::error!(
            order_id = %order_id,
            code = "usdt_payment_reverted",
            "ALERT an included USDT transfer disappeared before it was final; \
             physical fulfilment stays blocked"
        );
    }
    Ok(Some(revision))
}

/// Applies one confirmed paykit payment: `awaiting_entitlement → confirmed`
/// exactly once via the shared confirmation effects; a confirmation the
/// order can no longer accept (or an amount mismatch paykit observed) routes
/// the payment to `manual_review`. A LATE entry — the payment already
/// expired, OR the producer's mandatory `late_settlement` flag marking a
/// settlement outside the invoice's window — takes the late-money fork
/// (`apply_late_money`) with the observation frozen onto the order first, so
/// a later resolution's audit snapshot carries the facts the seller acted
/// on. A late amount mismatch never pays: it enters the same
/// `amount_mismatch` `manual_review` as on-time money, before any unit is
/// re-taken. Only an exact late payment can complete a still-free order
/// (`late_completion`), and on a seller-confirmed order not even that: it
/// waits as `late_settlement` for the seller. A unit that is gone is named
/// `refund_required`, and a still-held order waits as `late_settlement`.
async fn freeze_paykit_observation(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    observed_sats: Option<u64>,
) -> anyhow::Result<()> {
    let Some(observed_sats) = observed_sats else {
        return Ok(());
    };
    sqlx::query(
        "UPDATE orders SET paykit_observed_sats = $2 \
         WHERE id = $1 AND paykit_observed_sats IS NULL",
    )
    .bind(order_id)
    .bind(i64::try_from(observed_sats)?)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn apply_confirmed_paykit_payment(
    pool: &PgPool,
    row: &ClaimedPaykitOrder,
    facts: Settlement<'_>,
    keys: crate::ConfirmKeys<'_>,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let Settlement {
        amount_matched,
        observation,
        late_settlement,
        usdt,
    } = facts;
    let resolution_pins_present = match row.paykit_api.as_str() {
        "fork" => row.paykit_stack_id.is_some() && row.paykit_stack_endpoint.is_some(),
        "upstream" => row.paykit_stack_id.is_none() && row.paykit_stack_endpoint.is_none(),
        _ => false,
    };
    let mut tx = pool.begin().await?;
    let payment: Option<PaymentRow> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE id = $1 FOR UPDATE"
    ))
    .bind(row.payment_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(payment) = payment else {
        anyhow::bail!("paykit order {} references a missing payment", row.id);
    };
    if payment.adapter != "paykit" {
        tx.rollback().await?;
        tracing::warn!(
            order_id = %row.id,
            adapter = %payment.adapter,
            "refused stale paykit settlement after payment adapter changed"
        );
        return Ok(false);
    }
    // Canonical lock order: payment, then order. Recheck both the stale-poll
    // fence and the seller gate under the order lock BEFORE any rail,
    // observation, amount, finality, hold, or payment mutation.
    let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
        anyhow::bail!("paykit order {} is missing", row.id);
    };
    if is_stale_paykit_finality_poll(row, &order) {
        log_stale_paykit_poll("apply_confirmed_paykit_payment", row, &order);
        tx.rollback().await?;
        return Ok(false);
    }
    if order.paykit_request_state.as_deref() == Some("awaiting_seller_confirmation") {
        tx.rollback().await?;
        tracing::warn!(
            order_id = %row.id,
            "refused an automatic paykit settlement for an order awaiting seller confirmation"
        );
        return Ok(false);
    }
    let now = keys.clock.map_or(now, |clock| now.max(clock.now()));
    // The rail that took the money is recorded first, under the payment and
    // order locks, so every exit below (settled, late, mismatched, or
    // routed to review) carries the paid asset and amount, and a refund
    // follows the rail that was paid.
    if record_settlement_rail(&mut tx, row.id, observation, usdt, now).await?
        == RailRecordOutcome::RefusedUnknownDenomination
    {
        tx.rollback().await?;
        return apply_upstream_manual_review(
            pool,
            row,
            "unknown_paykit_denomination",
            Some(observation),
            now,
        )
        .await;
    }
    // Materialize any overdue auction hold (already swept, expired-but-unswept,
    // or crossing `expires_at` under `reservations FOR UPDATE`) BEFORE checking
    // `amount_matched` so swept and unswept expired reservations behave
    // identically and an underpaid late transfer never leaves an expired
    // reservation trapped active under `manual_review`.
    let lapsed_auction_hold = if payment.state == "awaiting_entitlement" {
        match fetch_order_for_update(&mut tx, row.id).await? {
            Some(order) => Box::pin(crate::bitcoin_review::materialize_lapsed_auction_hold(
                &mut tx,
                keys,
                &order,
                || keys.clock.map_or(now, |clock| now.max(clock.now())),
            ))
            .await
            .map_err(|failure| {
                anyhow::anyhow!(
                    "auction hold check for {} failed: {:?}",
                    row.id,
                    std::mem::discriminant(&failure)
                )
            })?,
            None => false,
        }
    } else {
        false
    };
    let now = keys.clock.map_or(now, |clock| now.max(clock.now()));
    if payment.state == "expired"
        || (late_settlement && payment.state == "awaiting_entitlement")
        || lapsed_auction_hold
    {
        if !resolution_pins_present {
            tx.rollback().await?;
            tracing::error!(
                order_id = %row.id,
                code = "paykit_resolution_pins_missing",
                "blocked late paykit manual-review entry for an unpinned legacy order"
            );
            return Ok(false);
        }
        let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
            anyhow::bail!("paykit order {} is missing", row.id);
        };
        let amount_mismatch = !amount_matched || observed_differs_from_offer(&order, observation);
        match Box::pin(apply_late_money(
            &mut tx,
            keys,
            &payment,
            &order,
            amount_mismatch,
            order.seller_confirms_paykit_payment(),
            row.id,
            &row.buyer_pubky,
            now,
        ))
        .await
        {
            Ok(outcome) => {
                let processed_at = outcome.processed_at();
                sqlx::query(
                    "UPDATE orders SET paykit_request_state = 'confirmed', \
                     paykit_seller_confirmation_entered_at = NULL, \
                     paykit_seller_confirmation_deadline = NULL, \
                     paykit_observation = $3, updated_at = $2 WHERE id = $1",
                )
                .bind(row.id)
                .bind(processed_at)
                .bind(crate::bitcoin_review::observation_json(
                    "confirmed",
                    amount_matched,
                    observation,
                    processed_at,
                    false,
                ))
                .execute(&mut *tx)
                .await?;
                freeze_paykit_observation(&mut tx, row.id, observation.observed_sats).await?;
                tx.commit().await?;
                tracing::warn!(
                    order_id = %row.id,
                    late_settlement,
                    local_expired = payment.state == "expired",
                    ?outcome,
                    "applied late-money fork for paykit settlement"
                );
                return Ok(true);
            }
            Err(failure) => {
                tx.rollback().await?;
                anyhow::bail!(
                    "late paykit settlement for {} failed: {:?}",
                    row.id,
                    std::mem::discriminant(&failure)
                );
            }
        }
    }
    if payment.state != "awaiting_entitlement" {
        tx.rollback().await?;
        return Ok(false);
    }
    if !amount_matched {
        // Money arrived but not the required amount: never silently confirm.
        let (revision,): (i64,) = sqlx::query_as(
            "UPDATE payments SET state = 'manual_review', revision = revision + 1, \
             review_reason = 'amount_mismatch', manual_review_entered_at = $2, updated_at = $2 \
             WHERE id = $1 RETURNING revision",
        )
        .bind(payment.id)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;
        let event_id = crate::executor::insert_event(
            &mut tx,
            row.id,
            &ids::payment_aggregate_id(payment.id),
            revision,
            &row.buyer_pubky,
            "payment.manual_review",
            now,
        )
        .await?;
        // An unpinned legacy order cannot take a seller resolution.
        if resolution_pins_present {
            crate::handlers::insert_bitcoin_manual_review_intent(
                &mut tx,
                event_id,
                &row.seller_pubky,
                row.id,
                crate::handlers::BitcoinReviewNotice::AmountMismatch,
                now,
            )
            .await?;
        }
        sqlx::query(
            "UPDATE orders SET paykit_request_state = 'confirmed', \
             paykit_seller_confirmation_entered_at = NULL, \
             paykit_seller_confirmation_deadline = NULL, \
             paykit_observation = $3, updated_at = $2 WHERE id = $1",
        )
        .bind(row.id)
        .bind(now)
        .bind(crate::bitcoin_review::observation_json(
            "confirmed",
            amount_matched,
            observation,
            now,
            false,
        ))
        .execute(&mut *tx)
        .await?;
        freeze_paykit_observation(&mut tx, row.id, observation.observed_sats).await?;
        tx.commit().await?;
        tracing::warn!(
            order_id = %row.id,
            "confirmed paykit payment did not match the required amount; routing to manual review"
        );
        return Ok(true);
    }
    let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
        anyhow::bail!("paykit order {} is missing", row.id);
    };
    // Exact-settlement enforcement applies only where the marketplace itself
    // froze the satoshi figure at bind (an FX-quoted order): the buyer was
    // invoiced `paykit_total_sats` (quote + nonce), so anything else the
    // observer reports is an under/over-payment a human must review. For
    // legacy SAT/BTC orders the invoice amount is the order total and
    // paykit-server's own `amount_matched` (handled above) remains the sole
    // amount arbiter — a later observation never un-pays through this path.
    let observed_amount_mismatch = observed_differs_from_offer(&order, observation);
    if observed_amount_mismatch {
        let (revision,): (i64,) = sqlx::query_as(
            "UPDATE payments SET state = 'manual_review', revision = revision + 1, \
             review_reason = 'amount_mismatch', manual_review_entered_at = $2, updated_at = $2 \
             WHERE id = $1 RETURNING revision",
        )
        .bind(payment.id)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;
        let event_id = crate::executor::insert_event(
            &mut tx,
            row.id,
            &ids::payment_aggregate_id(payment.id),
            revision,
            &row.buyer_pubky,
            "payment.manual_review",
            now,
        )
        .await?;
        // An unpinned legacy order cannot take a seller resolution.
        if resolution_pins_present {
            crate::handlers::insert_bitcoin_manual_review_intent(
                &mut tx,
                event_id,
                &row.seller_pubky,
                row.id,
                crate::handlers::BitcoinReviewNotice::AmountMismatch,
                now,
            )
            .await?;
        }
        sqlx::query(
            "UPDATE orders SET paykit_request_state = 'confirmed', \
             paykit_seller_confirmation_entered_at = NULL, \
             paykit_seller_confirmation_deadline = NULL, paykit_observation = $3, updated_at = $2 \
             WHERE id = $1",
        )
        .bind(row.id)
        .bind(now)
        .bind(crate::bitcoin_review::observation_json(
            "confirmed",
            amount_matched,
            observation,
            now,
            false,
        ))
        .execute(&mut *tx)
        .await?;
        freeze_paykit_observation(&mut tx, row.id, observation.observed_sats).await?;
        tx.commit().await?;
        tracing::warn!(
            order_id = %row.id,
            "confirmed paykit payment observed amount differs from the bind quote; routing to manual review"
        );
        return Ok(true);
    }
    // A digital order the seller can no longer deliver never takes a
    // receipt: the money routes to a seller refund and the observation is
    // consumed, so no retry sits on money already taken (§6 D3).
    if crate::handlers::digital_orders::unpinnable(&mut tx, &order).await? {
        let (_, refund_now) = Box::pin(crate::bitcoin_review::refund_required(
            &mut tx,
            &payment,
            &order,
            "digital delivery unavailable at payment",
            row.id,
            &row.buyer_pubky,
            || keys.clock.map_or(now, |clock| now.max(clock.now())),
        ))
        .await
        .map_err(|failure| {
            anyhow::anyhow!(
                "digital refund route for {} failed: {:?}",
                row.id,
                std::mem::discriminant(&failure)
            )
        })?;
        sqlx::query(
            "UPDATE orders SET paykit_request_state = 'confirmed', \
             paykit_seller_confirmation_entered_at = NULL, \
             paykit_seller_confirmation_deadline = NULL, paykit_observation = $3, updated_at = $2 \
             WHERE id = $1",
        )
        .bind(row.id)
        .bind(refund_now)
        .bind(crate::bitcoin_review::observation_json(
            "confirmed",
            amount_matched,
            observation,
            refund_now,
            false,
        ))
        .execute(&mut *tx)
        .await?;
        freeze_paykit_observation(&mut tx, row.id, observation.observed_sats).await?;
        tx.commit().await?;
        tracing::warn!(
            order_id = %row.id,
            "paykit payment confirmed for a digital order with no deliverable; refund required"
        );
        return Ok(true);
    }
    let order_for_refund = order.clone();
    match Box::pin(confirm_order(
        &mut tx,
        &row.buyer_pubky,
        row.id,
        &payment,
        order,
        keys,
        now,
    ))
    .await?
    {
        Ok((order, _receipt, _receipt_event_id, confirm_now)) => {
            let (revision,): (i64,) = sqlx::query_as(
                "UPDATE payments SET state = 'confirmed', revision = revision + 1, \
                 updated_at = $2 WHERE id = $1 RETURNING revision",
            )
            .bind(payment.id)
            .bind(confirm_now)
            .fetch_one(&mut *tx)
            .await?;
            let event_id = crate::executor::insert_event(
                &mut tx,
                row.id,
                &ids::payment_aggregate_id(payment.id),
                revision,
                &row.buyer_pubky,
                "payment.confirmed",
                confirm_now,
            )
            .await?;
            insert_notification_intent(
                &mut tx,
                event_id,
                "payment_confirmed",
                &order.seller_pubky,
                &row.buyer_pubky,
                &ids::order_aggregate_id(order.id),
                None,
                confirm_now,
            )
            .await?;
            sqlx::query(
                "UPDATE orders SET paykit_request_state = 'confirmed', \
                 paykit_seller_confirmation_entered_at = NULL, \
                 paykit_seller_confirmation_deadline = NULL, paykit_observation = $3, updated_at = $2 \
                 WHERE id = $1",
            )
            .bind(row.id)
            .bind(confirm_now)
            .bind(crate::bitcoin_review::observation_json(
                "confirmed",
                amount_matched,
                observation,
                confirm_now,
                false,
            ))
            .execute(&mut *tx)
            .await?;
            freeze_paykit_observation(&mut tx, row.id, observation.observed_sats).await?;
            tx.commit().await?;
            tracing::info!(
                order_id = %row.id,
                "confirmed payment on observed paykit settlement"
            );
            Ok(true)
        }
        Err(failure)
            if failure.reason() == Some(crate::handlers::payment::REASON_AUCTION_WINDOW_ENDED) =>
        {
            if !resolution_pins_present {
                tx.rollback().await?;
                tracing::error!(
                    order_id = %row.id,
                    code = "paykit_resolution_pins_missing",
                    "blocked late paykit manual-review entry for an unpinned legacy order"
                );
                return Ok(false);
            }
            // Winning reservation crossed `expires_at` while waiting on
            // downstream inventory locks inside `confirm_order`: route through
            // `apply_late_money` identically to an already-swept reservation
            // and keep the durable paykit observation.
            match Box::pin(apply_late_money(
                &mut tx,
                keys,
                &payment,
                &order_for_refund,
                false,
                order_for_refund.seller_confirms_paykit_payment(),
                row.id,
                &row.buyer_pubky,
                now,
            ))
            .await
            {
                Ok(outcome) => {
                    let processed_at = outcome.processed_at();
                    sqlx::query(
                        "UPDATE orders SET paykit_request_state = 'confirmed', \
                         paykit_seller_confirmation_entered_at = NULL, \
                         paykit_seller_confirmation_deadline = NULL, \
                         paykit_observation = $3, updated_at = $2 \
                         WHERE id = $1",
                    )
                    .bind(row.id)
                    .bind(processed_at)
                    .bind(crate::bitcoin_review::observation_json(
                        "confirmed",
                        amount_matched,
                        observation,
                        processed_at,
                        false,
                    ))
                    .execute(&mut *tx)
                    .await?;
                    freeze_paykit_observation(&mut tx, row.id, observation.observed_sats).await?;
                    tx.commit().await?;
                    tracing::warn!(
                        order_id = %row.id,
                        ?outcome,
                        "confirmed paykit payment crossed auction reservation expiry; applied late-money fork"
                    );
                    Ok(true)
                }
                Err(error) => {
                    tx.rollback().await?;
                    anyhow::bail!(
                        "expired auction late settlement for {} failed: {:?}",
                        row.id,
                        std::mem::discriminant(&error)
                    );
                }
            }
        }
        Err(failure) => {
            tx.rollback().await?;
            tracing::warn!(
                order_id = %row.id,
                code = ?failure.code(),
                "confirmed paykit payment could not confirm the order; routing to manual review"
            );
            let mut tx = pool.begin().await?;
            let payment: Option<PaymentRow> = sqlx::query_as(&format!(
                "SELECT {PAYMENT_COLUMNS} FROM payments WHERE id = $1 FOR UPDATE"
            ))
            .bind(payment.id)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(payment) = payment else {
                tx.rollback().await?;
                return Ok(false);
            };
            if payment.adapter != "paykit" {
                tx.rollback().await?;
                return Ok(false);
            }
            let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
                tx.rollback().await?;
                return Ok(false);
            };
            if is_stale_paykit_finality_poll(row, &order) {
                log_stale_paykit_poll("apply_confirmed_paykit_payment_fallback", row, &order);
                tx.rollback().await?;
                return Ok(false);
            }
            if order.paykit_request_state.as_deref() == Some("awaiting_seller_confirmation") {
                tx.rollback().await?;
                return Ok(false);
            }
            let fallback_now = keys.clock.map_or(now, |clock| now.max(clock.now()));
            if record_settlement_rail(&mut tx, row.id, observation, usdt, fallback_now).await?
                == RailRecordOutcome::RefusedUnknownDenomination
            {
                tx.rollback().await?;
                return apply_upstream_manual_review(
                    pool,
                    row,
                    "unknown_paykit_denomination",
                    Some(observation),
                    fallback_now,
                )
                .await;
            }
            let lapsed_auction_hold = if payment.state == "awaiting_entitlement" {
                Box::pin(crate::bitcoin_review::materialize_lapsed_auction_hold(
                    &mut tx,
                    keys,
                    &order,
                    || keys.clock.map_or(now, |clock| now.max(clock.now())),
                ))
                .await
                .map_err(|error| {
                    anyhow::anyhow!(
                        "auction hold check for {} failed: {:?}",
                        row.id,
                        std::mem::discriminant(&error)
                    )
                })?
            } else {
                false
            };
            let fallback_now = keys.clock.map_or(now, |clock| now.max(clock.now()));
            if payment.state == "expired" || lapsed_auction_hold {
                if !resolution_pins_present {
                    tx.rollback().await?;
                    tracing::error!(
                        order_id = %row.id,
                        code = "paykit_resolution_pins_missing",
                        "blocked late paykit manual-review entry for an unpinned legacy order"
                    );
                    return Ok(false);
                }
                let amount_mismatch =
                    !amount_matched || observed_differs_from_offer(&order, observation);
                match Box::pin(apply_late_money(
                    &mut tx,
                    keys,
                    &payment,
                    &order,
                    amount_mismatch,
                    order.seller_confirms_paykit_payment(),
                    row.id,
                    &row.buyer_pubky,
                    fallback_now,
                ))
                .await
                {
                    Ok(outcome) => {
                        let processed_at = outcome.processed_at();
                        sqlx::query(
                            "UPDATE orders SET paykit_request_state = 'confirmed', \
                             paykit_seller_confirmation_entered_at = NULL, \
                             paykit_seller_confirmation_deadline = NULL, \
                             paykit_observation = $3, updated_at = $2 \
                             WHERE id = $1",
                        )
                        .bind(row.id)
                        .bind(processed_at)
                        .bind(crate::bitcoin_review::observation_json(
                            "confirmed",
                            amount_matched,
                            observation,
                            processed_at,
                            false,
                        ))
                        .execute(&mut *tx)
                        .await?;
                        freeze_paykit_observation(&mut tx, row.id, observation.observed_sats)
                            .await?;
                        tx.commit().await?;
                        tracing::warn!(
                            order_id = %row.id,
                            ?outcome,
                            "paykit payment expired before manual-review fallback; applied late-money fork"
                        );
                        return Ok(true);
                    }
                    Err(error) => {
                        tx.rollback().await?;
                        anyhow::bail!(
                            "late paykit fallback for {} failed: {:?}",
                            row.id,
                            std::mem::discriminant(&error)
                        );
                    }
                }
            }
            if payment.state != "awaiting_entitlement" {
                tx.rollback().await?;
                return Ok(false);
            }
            let review_now = keys
                .clock
                .map_or(fallback_now, |clock| fallback_now.max(clock.now()));
            let updated: Option<(i64,)> = sqlx::query_as(
                "UPDATE payments SET state = 'manual_review', revision = revision + 1, \
                 manual_review_entered_at = $2, updated_at = $2 \
                 WHERE id = $1 AND state = 'awaiting_entitlement' \
                 RETURNING revision",
            )
            .bind(payment.id)
            .bind(review_now)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some((revision,)) = updated {
                let event_id = crate::executor::insert_event(
                    &mut tx,
                    row.id,
                    &ids::payment_aggregate_id(payment.id),
                    revision,
                    &row.buyer_pubky,
                    "payment.manual_review",
                    review_now,
                )
                .await?;
                // An unpinned legacy order cannot take a seller resolution.
                if resolution_pins_present {
                    crate::handlers::insert_bitcoin_manual_review_intent(
                        &mut tx,
                        event_id,
                        &row.seller_pubky,
                        row.id,
                        crate::handlers::BitcoinReviewNotice::ConfirmationFailed,
                        review_now,
                    )
                    .await?;
                }
            }
            sqlx::query(
                "UPDATE orders SET paykit_request_state = 'confirmed', \
                 paykit_seller_confirmation_entered_at = NULL, \
                 paykit_seller_confirmation_deadline = NULL, \
                 paykit_observation = $3, updated_at = $2 \
                 WHERE id = $1",
            )
            .bind(row.id)
            .bind(review_now)
            .bind(crate::bitcoin_review::observation_json(
                "confirmed",
                amount_matched,
                observation,
                review_now,
                false,
            ))
            .execute(&mut *tx)
            .await?;
            freeze_paykit_observation(&mut tx, row.id, observation.observed_sats).await?;
            tx.commit().await?;
            Ok(updated.is_some())
        }
    }
}

/// The display-only `detected` flip: an on-chain detection advances the
/// buyer-facing request state and nothing else — no payment authority.
async fn mark_paykit_detected(
    pool: &PgPool,
    row: &ClaimedPaykitOrder,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    if row.paykit_request_state != "detected" {
        sqlx::query(MARK_PAYKIT_DETECTED)
            .bind(row.id)
            .bind(now)
            .bind(row.paykit_invoice_id)
            .bind(row.paykit_last_checked_at)
            .bind(row.paykit_last_check_completed_at)
            .execute(pool)
            .await?;
    }
    Ok(false)
}

/// Applies one matching observation for a `shared_manual` order (§B.8.8):
/// entry to `awaiting_seller_confirmation` with the hold extended to the
/// 24-hour seller-confirmation window, or a status-only fact refresh once
/// inside. This path NEVER transitions the order to `paid` — the seller's
/// attestation is the only exit — and a late observation (payment already
/// expired) never enters the state; it takes the existing late path.
#[allow(clippy::too_many_arguments)]
async fn apply_shared_manual_observation(
    pool: &PgPool,
    row: &ClaimedPaykitOrder,
    observed_state: &str,
    amount_matched: bool,
    observation: &crate::payments::PaykitObservation,
    usdt: Option<&PaykitUsdtObservation>,
    keys: crate::ConfirmKeys<'_>,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let settlement = |late_settlement| Settlement {
        amount_matched,
        observation,
        late_settlement,
        usdt,
    };
    // A fork order resolves through the pinned stack; an upstream order has
    // no stack and carries neither pin.
    let resolution_pins_present = match row.paykit_api.as_str() {
        "fork" => row.paykit_stack_id.is_some() && row.paykit_stack_endpoint.is_some(),
        "upstream" => row.paykit_stack_id.is_none() && row.paykit_stack_endpoint.is_none(),
        _ => false,
    };
    if !resolution_pins_present {
        tracing::error!(
            order_id = %row.id,
            code = "paykit_resolution_pins_missing",
            "blocked shared_manual seller-confirmation entry for an unpinned legacy order"
        );
        return Ok(false);
    }
    let mut tx = pool.begin().await?;
    // Canonical lock order: payment, then order.
    let payment_info: Option<(String, String)> =
        sqlx::query_as("SELECT state, adapter FROM payments WHERE id = $1 FOR UPDATE")
            .bind(row.payment_id)
            .fetch_optional(&mut *tx)
            .await?;
    let Some((payment_state, payment_adapter)) = payment_info else {
        anyhow::bail!("paykit order {} references a missing payment", row.id);
    };
    if payment_adapter != "paykit" {
        tx.rollback().await?;
        return Ok(false);
    }
    if payment_state != "awaiting_entitlement" {
        // Late settlement (or an already-advanced payment): the
        // `late_settlement` edge fires and the
        // `awaiting_seller_confirmation` edge does not (Kimi P2). The
        // existing late path routes a confirmed observation to
        // manual_review; a detected one only advances the display state.
        tx.rollback().await?;
        if observed_state == "confirmed" {
            return Box::pin(apply_confirmed_paykit_payment(
                pool,
                row,
                settlement(false),
                keys,
                now,
            ))
            .await;
        }
        return mark_paykit_detected(pool, row, now).await;
    }
    let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
        anyhow::bail!("paykit order {} is missing", row.id);
    };
    if is_stale_paykit_finality_poll(row, &order) {
        log_stale_paykit_poll("apply_shared_manual_observation", row, &order);
        tx.rollback().await?;
        return Ok(false);
    }
    // A USDT amount that differs from what paykit-server offered is never
    // shown to the seller as waiting: it takes the amount-mismatch review.
    if usdt.is_some() && observed_differs_from_offer(&order, observation) {
        tx.rollback().await?;
        return Box::pin(apply_confirmed_paykit_payment(
            pool,
            row,
            settlement(false),
            keys,
            now,
        ))
        .await;
    }
    // Lock any winning auction reservation before extending it to the
    // 24-hour seller-confirmation window so an expired-but-unswept reservation
    // is never resurrected; confirmed money routes into the late-money/refund
    // path instead.
    let locked_auction_res_id: Option<Uuid> =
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
            let check_now = keys.clock.map_or(now, |clock| now.max(clock.now()));
            match active.filter(|(_, end)| *end > check_now) {
                Some((res_id, _)) => Some(res_id),
                None => {
                    if observed_state == "confirmed" {
                        tx.rollback().await?;
                        return Box::pin(apply_confirmed_paykit_payment(
                            pool,
                            row,
                            settlement(false),
                            keys,
                            check_now,
                        ))
                        .await;
                    }
                    // Unconfirmed detection after the auction window ended:
                    // persist the `detected` display state and durable
                    // observation facts (txid, amount, confirmations,
                    // observed_at) without entering
                    // `awaiting_seller_confirmation` and without extending or
                    // shielding `reservations` from `expire_due_reservations`.
                    let observation_doc = crate::bitcoin_review::observation_json(
                        observed_state,
                        amount_matched,
                        observation,
                        check_now,
                        false,
                    );
                    sqlx::query(
                        "UPDATE orders SET \
                         paykit_request_state = CASE WHEN paykit_request_state = 'pending' \
                             THEN 'detected' ELSE paykit_request_state END, \
                         paykit_observation = $2, \
                         updated_at = $3 \
                         WHERE id = $1 AND paykit_request_state IN ('pending', 'detected')",
                    )
                    .bind(row.id)
                    .bind(&observation_doc)
                    .bind(check_now)
                    .execute(&mut *tx)
                    .await?;
                    tx.commit().await?;
                    return Ok(false);
                }
            }
        } else {
            None
        };
    let now = keys.clock.map_or(now, |clock| now.max(clock.now()));
    let observation_doc = crate::bitcoin_review::observation_json(
        observed_state,
        amount_matched,
        observation,
        now,
        false,
    );
    let deadline =
        now + chrono::Duration::seconds(crate::bitcoin_review::SELLER_CONFIRMATION_WINDOW_SECONDS);
    // The entry edge: one conditional UPDATE from the non-late matching
    // observation. The hold is EXTENDED to the 24-hour window, not expired
    // (a buyer who demonstrably paid must not lose stock to a 3600 s
    // timeout while waiting for a human).
    let entered: Option<(i64,)> = sqlx::query_as(
        "UPDATE orders SET paykit_request_state = 'awaiting_seller_confirmation', \
         paykit_observation = $2, paykit_seller_confirmation_entered_at = $3, \
         paykit_seller_confirmation_deadline = $4, \
         hold_expires_at = CASE WHEN auction_aggregate_id IS NULL THEN $4 ELSE hold_expires_at END, \
         revision = revision + 1, updated_at = $3 \
         WHERE id = $1 AND paykit_request_state IN ('pending', 'detected') \
         RETURNING revision",
    )
    .bind(row.id)
    .bind(&observation_doc)
    .bind(now)
    .bind(deadline)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some((revision,)) = entered {
        // The rail the money arrived on is recorded at entry, so the seller's
        // confirmation, a review and a refund all follow it, and a USDT
        // transfer's finality keeps being tracked while the seller decides.
        if record_settlement_rail(&mut tx, row.id, observation, usdt, now).await?
            == RailRecordOutcome::RefusedUnknownDenomination
        {
            tx.rollback().await?;
            return apply_upstream_manual_review(
                pool,
                row,
                "unknown_paykit_denomination",
                Some(observation),
                now,
            )
            .await;
        }
        // The seller is the only exit to `paid`: tell them the payment was
        // seen and that it waits for their confirmation.
        let event_id = crate::executor::insert_event(
            &mut tx,
            Uuid::new_v4(),
            &ids::order_aggregate_id(row.id),
            revision,
            SYSTEM_ACTOR,
            "payment.awaiting_seller_confirmation",
            now,
        )
        .await?;
        let seen_kind = if usdt.is_some() {
            "usdt_payment_seen"
        } else {
            "bitcoin_payment_seen"
        };
        insert_notification_intent(
            &mut tx,
            event_id,
            seen_kind,
            &order.seller_pubky,
            SYSTEM_ACTOR,
            &ids::order_aggregate_id(row.id),
            None,
            now,
        )
        .await?;
        // A1: the FIRST authority-establishing observation is frozen onto
        // the order in the same transaction as the state change. Later
        // status refreshes update the JSON facts only; the seller-window
        // reaper's COALESCE freeze remains a fallback for rows that entered
        // before this freeze existed and can never win against this value.
        freeze_paykit_observation(&mut tx, row.id, observation.observed_sats).await?;
        // An auction order's hold is the winning reservation: extend it to
        // the same window so the sweep cannot release it mid-confirmation.
        if let Some(res_id) = locked_auction_res_id {
            sqlx::query(
                "UPDATE reservations SET expires_at = $2, updated_at = $3 \
                 WHERE id = $1 AND status = 'active'",
            )
            .bind(res_id)
            .bind(deadline)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        tracing::info!(
            order_id = %row.id,
            observed_state,
            "shared_manual observation entered awaiting_seller_confirmation (hold extended 24h)"
        );
        return Ok(true);
    }
    refresh_seller_confirmation_facts(&mut tx, row, &observation_doc, observation, now).await?;
    tx.commit().await?;
    Ok(false)
}

/// The status-only path for an order already inside
/// `awaiting_seller_confirmation`: refreshes the live facts (confirmations
/// progress, a refreshed observation after a disappearance) without ever
/// advancing the order and without touching the observation frozen at
/// entry (A1). The caller holds the payment row lock. Returns whether the
/// order was still inside.
async fn refresh_seller_confirmation_facts(
    tx: &mut Transaction<'_, Postgres>,
    row: &ClaimedPaykitOrder,
    observation_doc: &Value,
    observation: &crate::payments::PaykitObservation,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let refreshed = sqlx::query(
        "UPDATE orders SET paykit_observation = $2, updated_at = $3 \
         WHERE id = $1 AND paykit_request_state = 'awaiting_seller_confirmation'",
    )
    .bind(row.id)
    .bind(observation_doc)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    if refreshed.rows_affected() != 1 {
        return Ok(false);
    }
    if let Some(confirmations) = observation.confirmations {
        sqlx::query("UPDATE payments SET confirmations = $2, updated_at = $3 WHERE id = $1")
            .bind(row.payment_id)
            .bind(i32::try_from(confirmations).unwrap_or(i32::MAX))
            .bind(now)
            .execute(&mut **tx)
            .await?;
    }
    Ok(true)
}

/// Whether a seller-window report changed the order, and whether it is usable.
type SellerWindowReport<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<(bool, bool)>> + Send + 'a>>;

/// Applies one Paykit report to an order inside
/// `awaiting_seller_confirmation`. Once the seller gate is armed no report
/// pays the order or routes it to review: not an `exclusive` mode Paykit
/// now reports, not a late flag (Paykit judges lateness against the
/// invoice's own expiry, which the 24-hour window outlives; entry happened
/// on an on-time sighting), not an amount mismatch. Detected and confirmed
/// reports refresh the facts; a disappearance is marked. The seller's
/// attestation and the seller-window reaper stay the only exits. A report
/// that finds the order already gone from the state changes nothing, and
/// the next poll reads the order afresh.
///
/// Returns whether the order changed and whether the report is usable: a
/// detected or confirmed sighting on the order's own rail, the only report
/// the seller's wallet Receipt may pay on. A USDT report for an order that
/// entered on Bitcoin is judged, and applied, by its Bitcoin leg.
fn apply_report_inside_seller_window<'a>(
    pool: &'a PgPool,
    row: &'a ClaimedPaykitOrder,
    outcome: &'a PaykitStatusOutcome,
    now: DateTime<Utc>,
) -> SellerWindowReport<'a> {
    Box::pin(async move {
        let (observed_state, amount_matched, facts) = match outcome {
            PaykitStatusOutcome::Confirmed {
                amount_matched,
                facts,
            } => ("confirmed", *amount_matched, facts),
            PaykitStatusOutcome::AcceptancePending { facts } => ("confirmed", true, facts),
            PaykitStatusOutcome::Detected { facts } => {
                ("detected", facts.amount_matched.unwrap_or(true), facts)
            }
            PaykitStatusOutcome::UsdtObserved { usdt, bitcoin, .. } => {
                return match refresh_usdt_inside_seller_window(pool, row, usdt, now).await? {
                    SellerWindowUsdtOutcome::Applied(changed) => Ok((changed, true)),
                    SellerWindowUsdtOutcome::StaleFenced => Ok((false, false)),
                    SellerWindowUsdtOutcome::NotUsdt => {
                        apply_report_inside_seller_window(pool, row, bitcoin, now).await
                    }
                };
            }
            PaykitStatusOutcome::ManualReview { .. } => return Ok((false, false)),
            PaykitStatusOutcome::Undetected | PaykitStatusOutcome::ActiveUndetected { .. } => {
                return Ok((mark_shared_manual_disappeared(pool, row, now).await?, false))
            }
            PaykitStatusOutcome::NotFound | PaykitStatusOutcome::Unavailable => {
                return Ok((false, false))
            }
        };
        if !matches!(
            facts.allocation_mode.as_str(),
            "shared_manual" | "exclusive"
        ) {
            tracing::warn!(
                order_id = %row.id,
                allocation_mode = %facts.allocation_mode,
                "paykit status reported an unknown allocation_mode; failing closed"
            );
            return Ok((false, false));
        }
        let usable = refresh_inside_seller_window(
            pool,
            row,
            observed_state,
            amount_matched,
            &facts.observation,
            now,
        )
        .await?;
        Ok((false, usable))
    })
}

enum SellerWindowUsdtOutcome {
    NotUsdt,
    StaleFenced,
    Applied(bool),
}

/// Refreshes an order waiting for its seller from one report, under the
/// canonical payment-then-order lock. Returns false, having changed
/// nothing, when the payment or the order is no longer waiting or the poll
/// snapshot is stale.
async fn refresh_inside_seller_window(
    pool: &PgPool,
    row: &ClaimedPaykitOrder,
    observed_state: &str,
    amount_matched: bool,
    observation: &crate::payments::PaykitObservation,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let payment_info: Option<(String, String)> =
        sqlx::query_as("SELECT state, adapter FROM payments WHERE id = $1 FOR UPDATE")
            .bind(row.payment_id)
            .fetch_optional(&mut *tx)
            .await?;
    if !matches!(
        payment_info.as_ref().map(|(s, a)| (s.as_str(), a.as_str())),
        Some(("awaiting_entitlement", "paykit"))
    ) {
        tx.rollback().await?;
        return Ok(false);
    }
    let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
        tx.rollback().await?;
        return Ok(false);
    };
    if is_stale_paykit_finality_poll(row, &order) {
        log_stale_paykit_poll("refresh_inside_seller_window", row, &order);
        tx.rollback().await?;
        return Ok(false);
    }
    let observation_doc = crate::bitcoin_review::observation_json(
        observed_state,
        amount_matched,
        observation,
        now,
        false,
    );
    if !refresh_seller_confirmation_facts(&mut tx, row, &observation_doc, observation, now).await? {
        tx.rollback().await?;
        return Ok(false);
    }
    tx.commit().await?;
    tracing::info!(
        order_id = %row.id,
        observed_state,
        "paykit report inside the seller-confirmation window; refreshed facts only"
    );
    Ok(true)
}

/// A USDT report for an order waiting for its seller. An order that entered
/// on its USDT transfer refreshes the transfer's facts and finality, under the
/// canonical payment-then-order lock; a transfer the report no longer shows
/// in a block is marked `disappeared` and its finality `reverted`. Nothing
/// advances the order. An order that entered on Bitcoin gets `NotUsdt`: its
/// caller applies the report's Bitcoin leg instead, and once paid the settled
/// poll holds second-rail money for review.
async fn refresh_usdt_inside_seller_window(
    pool: &PgPool,
    row: &ClaimedPaykitOrder,
    usdt: &PaykitUsdtObservation,
    now: DateTime<Utc>,
) -> anyhow::Result<SellerWindowUsdtOutcome> {
    let mut tx = pool.begin().await?;
    let payment_info: Option<(String, String)> =
        sqlx::query_as("SELECT state, adapter FROM payments WHERE id = $1 FOR UPDATE")
            .bind(row.payment_id)
            .fetch_optional(&mut *tx)
            .await?;
    if !matches!(
        payment_info.as_ref().map(|(s, a)| (s.as_str(), a.as_str())),
        Some(("awaiting_entitlement", "paykit"))
    ) {
        tx.rollback().await?;
        return Ok(SellerWindowUsdtOutcome::Applied(false));
    }
    let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
        anyhow::bail!("paykit order {} is missing", row.id);
    };
    if order.payment_asset.as_deref() != Some("USDT") {
        tx.rollback().await?;
        return Ok(SellerWindowUsdtOutcome::NotUsdt);
    }
    if is_stale_paykit_finality_poll(row, &order) {
        log_stale_paykit_poll("refresh_usdt_inside_seller_window", row, &order);
        tx.rollback().await?;
        return Ok(SellerWindowUsdtOutcome::StaleFenced);
    }
    if !usdt.included() {
        let original_tx = order
            .paykit_observation
            .as_ref()
            .and_then(|v| v.get("txid"))
            .and_then(Value::as_str)
            .and_then(normalized_valid_usdt_tx_hash);
        let reported_tx = normalized_valid_usdt_tx_hash(&usdt.tx_hash);
        if let (Some(orig), Some(alt)) = (original_tx.as_deref(), reported_tx.as_deref()) {
            if orig != alt {
                if order.payment_finality.as_deref() != Some("reverted") {
                    tracing::error!(
                        order_id = %row.id,
                        original_txid = %orig,
                        alternate_txid = %alt,
                        code = "usdt_different_transfer_while_pending",
                        "ALERT seller-window USDT update carries a different non-included tx hash \
                         while original transfer is not reverted; preserving original observation \
                         and finality and routing for operator review"
                    );
                    let flagged =
                        flag_different_usdt_transfer(&mut tx, &order, Some(orig), usdt, now)
                            .await?;
                    if flagged {
                        tx.commit().await?;
                        return Ok(SellerWindowUsdtOutcome::Applied(true));
                    }
                    tx.rollback().await?;
                    return Ok(SellerWindowUsdtOutcome::Applied(false));
                }
                // Even when already reverted, never overwrite `orders.paykit_observation`
                // with a non-included alternate hash (doing so would make it match as
                // `Original` once included, bypassing replacement verification and `replaced_txid`).
                tx.rollback().await?;
                return Ok(SellerWindowUsdtOutcome::Applied(false));
            }
        }
        if order.payment_finality.as_deref() == Some("final") {
            tx.rollback().await?;
            return Ok(SellerWindowUsdtOutcome::Applied(false));
        }
        let observation = usdt.as_observation();
        let observation_doc = crate::bitcoin_review::observation_json(
            "confirmed",
            usdt.amount_matched,
            &observation,
            now,
            true,
        );
        if !refresh_seller_confirmation_facts(&mut tx, row, &observation_doc, &observation, now)
            .await?
        {
            tx.rollback().await?;
            return Ok(SellerWindowUsdtOutcome::Applied(false));
        }
        set_payment_finality(&mut tx, row.id, "reverted", now).await?;
        tx.commit().await?;
        return Ok(SellerWindowUsdtOutcome::Applied(true));
    }
    let verification = if usdt.finalized {
        verify_finalized_usdt_transfer(&order, usdt)
    } else {
        verify_included_usdt_transfer(&order, usdt)
    };
    let replaced_txid = match verification {
        UsdtFinalityMatch::Original => None,
        UsdtFinalityMatch::Replacement { replaced_txid } => Some(replaced_txid),
        UsdtFinalityMatch::LateReplacement {
            replaced_txid,
            replacement_txid,
        } => {
            tracing::error!(
                order_id = %row.id,
                original_txid = ?replaced_txid,
                replacement_txid = %replacement_txid,
                code = "usdt_late_replacement_review",
                "ALERT seller-window late USDT replacement transfer (paid_on_time = false) \
                 observed after revert; withholding observation and finality advancement and \
                 routing for operator review"
            );
            let flagged =
                flag_different_usdt_transfer(&mut tx, &order, replaced_txid.as_deref(), usdt, now)
                    .await?;
            if flagged {
                tx.commit().await?;
                return Ok(SellerWindowUsdtOutcome::Applied(true));
            }
            tx.rollback().await?;
            return Ok(SellerWindowUsdtOutcome::Applied(false));
        }
        UsdtFinalityMatch::DifferentTransfer {
            original_txid,
            alternate_txid,
        } => {
            tracing::error!(
                order_id = %row.id,
                original_txid = %original_txid,
                alternate_txid = %alternate_txid,
                code = "usdt_different_transfer_while_pending",
                "ALERT seller-window USDT update carries a different tx hash while original \
                 transfer is not reverted; preserving original observation and routing for \
                 operator review"
            );
            let flagged =
                flag_different_usdt_transfer(&mut tx, &order, Some(&original_txid), usdt, now)
                    .await?;
            if flagged {
                tx.commit().await?;
                return Ok(SellerWindowUsdtOutcome::Applied(true));
            }
            tx.rollback().await?;
            return Ok(SellerWindowUsdtOutcome::Applied(false));
        }
        UsdtFinalityMatch::Rejected(reason) => {
            tracing::error!(
                order_id = %row.id,
                tx_hash = %usdt.tx_hash,
                reason,
                code = "usdt_finality_seller_window_rejected",
                "ALERT seller-window USDT update failed transfer verification; \
                 withholding observation and finality advancement"
            );
            tx.rollback().await?;
            return Ok(SellerWindowUsdtOutcome::Applied(false));
        }
    };
    let observation = usdt.as_observation();
    let mut observation_doc = crate::bitcoin_review::observation_json(
        "confirmed",
        usdt.amount_matched,
        &observation,
        now,
        false,
    );
    if let Some(normalized) =
        crate::refund_destination::normalize_nonzero_transaction_hash(&usdt.tx_hash)
    {
        observation_doc["txid"] = serde_json::json!(normalized);
    }
    if let Some(Some(prior)) = &replaced_txid {
        observation_doc["replaced_txid"] = serde_json::json!(prior);
    }
    if !refresh_seller_confirmation_facts(&mut tx, row, &observation_doc, &observation, now).await?
    {
        tx.rollback().await?;
        return Ok(SellerWindowUsdtOutcome::Applied(false));
    }
    if replaced_txid.is_some() {
        if let Some(amount) = usdt
            .observed_units
            .and_then(|units| i64::try_from(units).ok())
            .filter(|&units| units > 0)
        {
            sqlx::query(
                "UPDATE orders SET payment_amount_minor = $2, updated_at = $3 WHERE id = $1",
            )
            .bind(row.id)
            .bind(amount)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE payments \
                 SET amount_minor = $2, currency = 'USDT', exponent = 6, updated_at = $3 \
                 WHERE order_id = $1",
            )
            .bind(row.id)
            .bind(amount)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
    }
    let finality = if usdt.finalized { "final" } else { "pending" };
    set_payment_finality(&mut tx, row.id, finality, now).await?;
    tx.commit().await?;
    Ok(SellerWindowUsdtOutcome::Applied(true))
}

/// A disappearance/reorg fact for an order awaiting seller confirmation:
/// the observation is marked `disappeared` and shown to the seller; the
/// order does not silently revert and does not advance (Q10). A USDT
/// transfer that is no longer reported also has its finality `reverted`.
async fn mark_shared_manual_disappeared(
    pool: &PgPool,
    row: &ClaimedPaykitOrder,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
        tx.rollback().await?;
        return Ok(false);
    };
    if is_stale_paykit_finality_poll(row, &order) {
        tracing::warn!(
            order_id = %row.id,
            pre_finality = ?row.payment_finality,
            current_finality = ?order.payment_finality,
            claimed_at = ?row.paykit_last_checked_at,
            current_checked_at = ?order.paykit_last_checked_at,
            current_completed_at = ?order.paykit_last_check_completed_at,
            code = "usdt_finality_stale_poll_fenced",
            "fencing stale Paykit disappearance response from reverting USDT finality"
        );
        tx.rollback().await?;
        return Ok(false);
    }
    let marked = sqlx::query(
        "UPDATE orders SET paykit_observation = jsonb_set(paykit_observation, '{disappeared}', 'true'), \
         updated_at = $2 \
         WHERE id = $1 AND paykit_request_state = 'awaiting_seller_confirmation' \
         AND paykit_observation IS NOT NULL",
    )
    .bind(row.id)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    if marked.rows_affected() == 1 {
        set_payment_finality(&mut tx, row.id, "reverted", now).await?;
    }
    tx.commit().await?;
    Ok(false)
}

/// Producer lifecycle corruption is never payment authority. Stop automatic
/// handling, preserve the current hold, and surface one durable review.
async fn apply_upstream_manual_review(
    pool: &PgPool,
    row: &ClaimedPaykitOrder,
    reason: &str,
    observation: Option<&crate::payments::PaykitObservation>,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    // Canonical lock order: payment, then order.
    let payment_info: Option<(String, String)> =
        sqlx::query_as("SELECT state, adapter FROM payments WHERE id = $1 FOR UPDATE")
            .bind(row.payment_id)
            .fetch_optional(&mut *tx)
            .await?;
    if !matches!(
        payment_info.as_ref().map(|(s, a)| (s.as_str(), a.as_str())),
        Some(("awaiting_entitlement" | "expired", "paykit"))
    ) {
        tx.rollback().await?;
        return Ok(false);
    }
    let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
        tx.rollback().await?;
        return Ok(false);
    };
    if is_stale_paykit_finality_poll(row, &order) {
        log_stale_paykit_poll("apply_upstream_manual_review", row, &order);
        tx.rollback().await?;
        return Ok(false);
    }
    let updated: Option<(i64,)> = sqlx::query_as(
        "UPDATE payments SET state = 'manual_review', revision = revision + 1, \
         review_reason = 'upstream_inconsistent', manual_review_entered_at = $2, updated_at = $2 \
         WHERE id = $1 AND state IN ('awaiting_entitlement', 'expired') RETURNING revision",
    )
    .bind(row.payment_id)
    .bind(now)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((revision,)) = updated else {
        tx.rollback().await?;
        return Ok(false);
    };
    let event_id = crate::executor::insert_event(
        &mut tx,
        row.id,
        &ids::payment_aggregate_id(row.payment_id),
        revision,
        &row.buyer_pubky,
        "payment.manual_review",
        now,
    )
    .await?;
    crate::handlers::insert_bitcoin_manual_review_intent(
        &mut tx,
        event_id,
        &row.seller_pubky,
        row.id,
        crate::handlers::BitcoinReviewNotice::ConfirmationFailed,
        now,
    )
    .await?;
    let observation_json = observation.map(|facts| {
        crate::bitcoin_review::observation_json("confirmed", false, facts, now, false)
    });
    sqlx::query(
        "UPDATE orders SET paykit_request_state = 'confirmed', \
         paykit_seller_confirmation_entered_at = NULL, \
         paykit_seller_confirmation_deadline = NULL, \
         paykit_observation = COALESCE($3, paykit_observation), \
         paykit_last_check_completed_at = GREATEST(COALESCE(paykit_last_check_completed_at, $2), $2), \
         updated_at = $2 WHERE id = $1",
    )
    .bind(row.id)
    .bind(now)
    .bind(observation_json)
    .execute(&mut *tx)
    .await?;
    if let Some(observation) = observation {
        freeze_paykit_observation(&mut tx, row.id, observation.observed_sats).await?;
    }
    tx.commit().await?;
    tracing::error!(
        order_id = %row.id,
        %reason,
        "ALERT upstream paykit lifecycle routed payment to manual review"
    );
    Ok(true)
}

/// Seller confirmation of Bitcoin payments. Upstream Paykit reports every
/// order as `exclusive`, so a Bitcoin payment on time would pay the order by
/// itself. For an order frozen as seller-confirmed at its payment start
/// (`orders.payment_confirmation = 'seller'`, or the seller's own opt-in in
/// `orders.seller_confirms_bitcoin` on an automatic order) the report is read
/// as `shared_manual` instead: on-time matching money enters the existing
/// seller-confirmation window and only the seller's attestation pays the
/// order, and Paykit's report only informs the seller. A late settlement still
/// takes the late path whatever the mode. The USDT leg is handled by
/// [`apply_usdt_observation`], and an automatic order whose seller did not opt
/// in (or whose option was never read) is untouched.
///
/// Only money that matches the order's amount waits for the seller. A
/// `confirmed` report whose amount does not match keeps the `exclusive` mode, so
/// it takes the same route as for any other seller (durable manual review with
/// the amount-mismatch reason), and an unmatched `detected` sighting stays a
/// display-only detection. The seller is never shown a short payment as
/// "waiting for your confirmation".
fn with_seller_confirmation(
    outcome: PaykitStatusOutcome,
    row: &ClaimedPaykitOrder,
) -> PaykitStatusOutcome {
    if !row.seller_confirms_bitcoin_payment() {
        return outcome;
    }
    fn shared(mut facts: crate::payments::PaykitStatusFacts) -> crate::payments::PaykitStatusFacts {
        if facts.allocation_mode == "exclusive" {
            facts.allocation_mode = "shared_manual".to_string();
        }
        facts
    }
    match outcome {
        PaykitStatusOutcome::Confirmed {
            amount_matched,
            facts,
        } => PaykitStatusOutcome::Confirmed {
            amount_matched,
            facts: if amount_matched { shared(facts) } else { facts },
        },
        PaykitStatusOutcome::AcceptancePending { facts } => {
            PaykitStatusOutcome::AcceptancePending {
                facts: shared(facts),
            }
        }
        PaykitStatusOutcome::Detected { facts } => PaykitStatusOutcome::Detected {
            facts: if facts.amount_matched == Some(false) {
                facts
            } else {
                shared(facts)
            },
        },
        PaykitStatusOutcome::UsdtObserved {
            usdt,
            bitcoin,
            payment_deadline,
            paid_asset,
        } => PaykitStatusOutcome::UsdtObserved {
            usdt,
            bitcoin: Box::new(with_seller_confirmation(*bitcoin, row)),
            payment_deadline,
            paid_asset,
        },
        other => other,
    }
}

/// Whether the order's payments wait for the seller: a fork order the
/// creator's mode pinned to `shared_manual`, or an upstream order frozen as
/// seller-confirmed (or whose seller opted in for Bitcoin).
fn waits_for_seller(row: &ClaimedPaykitOrder) -> bool {
    row.paykit_allocation_mode.as_deref() == Some("shared_manual")
        || row.seller_confirms_bitcoin_payment()
}

/// Applies the polled paykit status for ONE claimed order. Errors
/// propagate to the caller's per-item handler — one bad row must never
/// stall the rest of the claimed batch.
async fn apply_paykit_status_outcome(
    state: &AppState,
    source: &dyn PaykitStatusSource,
    row: &ClaimedPaykitOrder,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let api = match row.paykit_api.as_str() {
        "fork" => crate::payments::PaykitApi::Fork,
        "upstream" => crate::payments::PaykitApi::Upstream,
        _ => return Ok(false),
    };
    let (outcome, delivery) = source
        .status_for(
            &row.seller_pubky,
            &row.paykit_request_reference,
            api,
            row.paykit_invoice_id,
            row.paykit_expires_at,
        )
        .await;
    let outcome = with_seller_confirmation(outcome, row);
    let recovered_deadline = match &outcome {
        PaykitStatusOutcome::Confirmed { facts, .. }
        | PaykitStatusOutcome::AcceptancePending { facts }
        | PaykitStatusOutcome::Detected { facts } => facts.payment_deadline,
        PaykitStatusOutcome::ActiveUndetected { payment_deadline }
        | PaykitStatusOutcome::UsdtObserved {
            payment_deadline, ..
        } => Some(*payment_deadline),
        _ => None,
    };
    if row.paykit_api == "upstream" && row.paykit_expires_at.is_none() {
        if let Some(deadline) = recovered_deadline {
            sqlx::query(
                "UPDATE orders SET paykit_expires_at = $3, \
                 bitcoin_quote_expires_at = CASE \
                     WHEN bitcoin_quote_rate IS NULL THEN NULL ELSE $3 END \
                 WHERE id = $1 \
                 AND paykit_invoice_id = $2 AND paykit_expires_at IS NULL",
            )
            .bind(row.id)
            .bind(row.paykit_invoice_id)
            .bind(deadline)
            .execute(&state.pool)
            .await?;
        }
    }
    if let Some(delivery) = delivery {
        record_paykit_delivery(&state.pool, row, delivery).await?;
    }
    let definitive = !matches!(outcome, PaykitStatusOutcome::Unavailable);
    let applied = if row.paykit_request_state == "confirmed" {
        apply_settled_status(state, row, &outcome, now).await?
    } else if row.paykit_request_state == "awaiting_seller_confirmation" {
        // Only a usable report lets the Receipt pay: paykit-server reporting
        // the request as broken, gone or unreadable is no payment authority.
        let (changed, usable) =
            apply_report_inside_seller_window(&state.pool, row, &outcome, now).await?;
        if usable
            && row.seller_confirms_payment()
            && Box::pin(confirm_with_seller_wallet_receipt(state, source, row, now)).await?
        {
            true
        } else {
            changed
        }
    } else {
        Box::pin(apply_status_outcome(state, row, outcome, now)).await?
    };
    if definitive {
        mark_paykit_check_completed(&state.pool, row.id, row.paykit_invoice_id, now).await?;
    }
    Ok(applied)
}

async fn mark_paykit_check_completed(
    pool: &PgPool,
    order_id: Uuid,
    invoice_id: Uuid,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE orders SET paykit_last_check_completed_at = $3, updated_at = updated_at \
         WHERE id = $1 AND paykit_invoice_id = $2 \
           AND payment_method IN ('paykit', 'bitcoin') \
           AND paykit_last_checked_at IS NOT NULL \
           AND paykit_last_checked_at <= $3 \
           AND (paykit_last_check_completed_at IS NULL \
                OR paykit_last_check_completed_at < $3)",
    )
    .bind(order_id)
    .bind(invoice_id)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

/// Under `PAYMENT_CONFIRMATION=seller`, the Receipt the seller's wallet
/// issued for the request is the seller's confirmation: it pays an order
/// inside `awaiting_seller_confirmation` exactly as the seller's tap does,
/// through the same conditional UPDATE, so the tap, the seller-window reaper
/// and this path pay the order at most once. Without a Receipt (none yet, a
/// paykit-server without the route, a failed read) the order keeps waiting
/// for its seller. The Receipt pays only what the service's own observation
/// already matched: an observation marked short or gone, or a Receipt whose
/// amount differs from it, leaves the decision to the seller. Returns
/// whether the order was paid.
async fn confirm_with_seller_wallet_receipt(
    state: &AppState,
    source: &dyn PaykitStatusSource,
    row: &ClaimedPaykitOrder,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let SellerReceiptOutcome::Issued(receipt) = source
        .seller_receipt(&row.seller_pubky, row.paykit_invoice_id)
        .await
    else {
        return Ok(false);
    };
    let mut tx = state.pool.begin().await?;
    // Canonical lock order: payment, then order.
    sqlx::query("SELECT id FROM payments WHERE id = $1 FOR UPDATE")
        .bind(row.payment_id)
        .execute(&mut *tx)
        .await?;
    let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
        anyhow::bail!("paykit order {} is missing", row.id);
    };
    if order.paykit_request_state.as_deref() != Some("awaiting_seller_confirmation") {
        tx.rollback().await?;
        return Ok(false);
    }
    let observation = order
        .paykit_observation
        .clone()
        .unwrap_or_else(|| serde_json::json!({}));
    if !wallet_receipt_matches_observation(&receipt, &observation) {
        tx.rollback().await?;
        tracing::warn!(
            order_id = %row.id,
            receipt_id = %receipt.receipt_id,
            "a seller wallet receipt does not match the observed payment; the seller decides"
        );
        return Ok(false);
    }
    let receipt_doc = serde_json::to_value(&receipt)?;
    let seller_pubky = order.seller_pubky.clone();
    match Box::pin(crate::bitcoin_review::confirm_awaiting_payment(
        &mut tx,
        &seller_pubky,
        row.id,
        order,
        &observation,
        None,
        Some(&receipt_doc),
        state.confirm_keys(),
        now,
    ))
    .await
    {
        Ok(_) => {
            tx.commit().await?;
            tracing::info!(
                order_id = %row.id,
                receipt_id = %receipt.receipt_id,
                "the seller's wallet receipt confirmed the payment"
            );
            Ok(true)
        }
        Err(crate::bitcoin_review::SellerConfirmFailure::NotAwaiting) => {
            tx.rollback().await?;
            Ok(false)
        }
        Err(crate::bitcoin_review::SellerConfirmFailure::Effects(failure)) => {
            tx.rollback().await?;
            tracing::warn!(
                order_id = %row.id,
                reason = %failure.message(),
                "a seller wallet receipt could not pay the order; the seller decides"
            );
            Ok(false)
        }
        Err(crate::bitcoin_review::SellerConfirmFailure::MissingPin) => {
            tx.rollback().await?;
            anyhow::bail!("paykit order {} has no resolution pin", row.id)
        }
        Err(crate::bitcoin_review::SellerConfirmFailure::Internal(context, error)) => {
            tx.rollback().await?;
            anyhow::bail!("seller wallet receipt {context}: {error}")
        }
    }
}

/// Whether a wallet Receipt agrees with the observation the order entered
/// the seller window on. The window holds only matching, on-time money, so
/// the Receipt may pay only that: not an observation marked short or gone,
/// and not a Receipt stating a different amount on the observed rail
/// (`btc`/`SAT` in satoshis, `usdt` in millionths). A Receipt that states no
/// amount, or a rail whose observation carries no figure, defers to the
/// observation's match; an amount that is not a whole number, in another
/// currency or on the other rail pays nothing. A Receipt naming a txid must
/// name the observed one, compared as hex without regard to case; a `txid`
/// that is not a string pays nothing.
pub(crate) fn wallet_receipt_matches_observation(
    receipt: &crate::payments::SellerReceipt,
    observation: &Value,
) -> bool {
    if observation["amount_matched"] == Value::Bool(false)
        || observation["disappeared"] == Value::Bool(true)
    {
        return false;
    }
    match receipt.metadata.get("txid") {
        None => {}
        Some(Value::String(txid)) => match observation["txid"].as_str() {
            Some(observed) if observed.eq_ignore_ascii_case(txid) => {}
            _ => return false,
        },
        Some(_) => return false,
    }
    let Some(amount) = &receipt.amount else {
        return true;
    };
    let observed = match amount.currency.to_ascii_lowercase().as_str() {
        "btc" | "sat" if matches!(observation["asset"].as_str(), None | Some("BTC")) => {
            &observation["observed_sats"]
        }
        "usdt" if observation["asset"].as_str() == Some("USDT") => &observation["observed_units"],
        _ => return false,
    };
    let Ok(value) = amount.value.parse::<u64>() else {
        return false;
    };
    match observed.as_u64() {
        Some(observed) => value == observed,
        None => observed.is_null(),
    }
}

/// Applies one status to an order whose payment is still open.
async fn apply_status_outcome(
    state: &AppState,
    row: &ClaimedPaykitOrder,
    outcome: PaykitStatusOutcome,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    match outcome {
        PaykitStatusOutcome::UsdtObserved {
            usdt,
            bitcoin,
            paid_asset,
            ..
        } => apply_usdt_observation(state, row, &usdt, *bitcoin, paid_asset, now).await,
        PaykitStatusOutcome::Confirmed {
            amount_matched,
            facts,
        } => {
            // The producer's mandatory late-settlement flag governs BEFORE
            // any mode-based handling: a late confirmed settlement NEVER
            // enters awaiting_seller_confirmation (shared_manual) — it takes
            // the late-money fork with the observation frozen. A mismatched
            // amount, a gone unit or a still-held order waits in durable
            // manual review; only an exact payment completes a free unit.
            if facts.late_settlement {
                return Box::pin(apply_confirmed_paykit_payment(
                    &state.pool,
                    row,
                    Settlement::bitcoin(amount_matched, &facts.observation, true),
                    state.confirm_keys(),
                    now,
                ))
                .await;
            }
            // The creator's CURRENT mode decides (§B.11.4 A3): a downgrade
            // lands while an invoice is observing and the next matching
            // observation enters awaiting_seller_confirmation. An unknown
            // mode fails closed — no automatic paid handling, no entry.
            match facts.allocation_mode.as_str() {
                "shared_manual" => {
                    Box::pin(apply_shared_manual_observation(
                        &state.pool,
                        row,
                        "confirmed",
                        amount_matched,
                        &facts.observation,
                        None,
                        state.confirm_keys(),
                        now,
                    ))
                    .await
                }
                "exclusive" => {
                    Box::pin(apply_confirmed_paykit_payment(
                        &state.pool,
                        row,
                        Settlement::bitcoin(amount_matched, &facts.observation, false),
                        state.confirm_keys(),
                        now,
                    ))
                    .await
                }
                unknown => {
                    tracing::warn!(
                        order_id = %row.id,
                        allocation_mode = %unknown,
                        "paykit status reported an unknown allocation_mode; failing closed"
                    );
                    Ok(false)
                }
            }
        }
        PaykitStatusOutcome::AcceptancePending { facts } => {
            if row
                .paykit_expires_at
                .or(facts.payment_deadline)
                .is_some_and(|deadline| now >= deadline)
            {
                tracing::error!(
                    order_id = %row.id,
                    deadline = ?row.paykit_expires_at,
                    "ALERT matched upstream money never reached an accepted request state; \
                     routing to manual review"
                );
                Box::pin(apply_confirmed_paykit_payment(
                    &state.pool,
                    row,
                    Settlement::bitcoin(true, &facts.observation, true),
                    state.confirm_keys(),
                    now,
                ))
                .await
            } else {
                // Reconciliation may expose Bitcoin before request cursor.
                // Poll within existing deadline; never extend hold or pay.
                Ok(false)
            }
        }
        PaykitStatusOutcome::ManualReview {
            reason,
            observation,
        } => {
            apply_upstream_manual_review(&state.pool, row, &reason, observation.as_ref(), now).await
        }
        PaykitStatusOutcome::Detected { facts } => {
            // A LATE detection is fail-safe: display-only at most, never
            // the seller-confirmation entry and never a payment authority
            // transition.
            if facts.late_settlement {
                return mark_paykit_detected(&state.pool, row, now).await;
            }
            match facts.allocation_mode.as_str() {
                "shared_manual" => {
                    Box::pin(apply_shared_manual_observation(
                        &state.pool,
                        row,
                        "detected",
                        facts.amount_matched.unwrap_or(true),
                        &facts.observation,
                        None,
                        state.confirm_keys(),
                        now,
                    ))
                    .await
                }
                "exclusive" => mark_paykit_detected(&state.pool, row, now).await,
                unknown => {
                    tracing::warn!(
                        order_id = %row.id,
                        allocation_mode = %unknown,
                        "paykit status reported an unknown allocation_mode; failing closed"
                    );
                    Ok(false)
                }
            }
        }
        PaykitStatusOutcome::Undetected | PaykitStatusOutcome::ActiveUndetected { .. } => {
            if waits_for_seller(row) {
                mark_shared_manual_disappeared(&state.pool, row, now).await
            } else {
                Ok(false)
            }
        }
        // The request never reached paykit-server (NotFound stays
        // retryable: creation is idempotent and the binding transaction
        // only commits after a successful create).
        PaykitStatusOutcome::NotFound | PaykitStatusOutcome::Unavailable => Ok(false),
    }
}

/// A USDT0 transfer is in a block while Bitcoin shows no confirmed money:
/// the order settles on USDT. With confirmed money on both rails the order
/// takes the manual-review path instead and nothing settles on its own. A
/// USDT leg that is not in a block yet pays nothing and the Bitcoin leg
/// decides as a Bitcoin-only status would.
async fn apply_usdt_observation(
    state: &AppState,
    row: &ClaimedPaykitOrder,
    usdt: &PaykitUsdtObservation,
    bitcoin: PaykitStatusOutcome,
    paid_asset: Option<AcceptedAsset>,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    if usdt.included() && bitcoin_holds_money(&bitcoin) {
        return apply_dual_rail_review(state, row, usdt, &bitcoin, paid_asset, now).await;
    }
    if usdt.included() {
        let observation = usdt.as_observation();
        // A seller-confirmed order's on-time matching transfer waits for the
        // seller like Bitcoin does; late or short money keeps its review route.
        if row.seller_confirms_payment() && usdt.amount_matched && usdt.paid_on_time {
            return Box::pin(apply_shared_manual_observation(
                &state.pool,
                row,
                "confirmed",
                true,
                &observation,
                Some(usdt),
                state.confirm_keys(),
                now,
            ))
            .await;
        }
        return Box::pin(apply_confirmed_paykit_payment(
            &state.pool,
            row,
            Settlement {
                amount_matched: usdt.amount_matched,
                observation: &observation,
                late_settlement: !usdt.paid_on_time,
                usdt: Some(usdt),
            },
            state.confirm_keys(),
            now,
        ))
        .await;
    }
    mark_paykit_detected(&state.pool, row, now).await?;
    Box::pin(apply_status_outcome(state, row, bitcoin, now)).await
}

/// Whether the Bitcoin leg of a status holds money on chain.
fn bitcoin_holds_money(bitcoin: &PaykitStatusOutcome) -> bool {
    matches!(
        bitcoin,
        PaykitStatusOutcome::Confirmed { .. } | PaykitStatusOutcome::AcceptancePending { .. }
    )
}

/// The observation document of an order with money on both rails: the rail
/// that paid first as the observation, the other rail named beside it so the
/// seller sees both.
fn dual_rail_observation(
    first: &crate::payments::PaykitObservation,
    first_matched: bool,
    other: &crate::payments::PaykitObservation,
    now: DateTime<Utc>,
) -> Value {
    let mut document =
        crate::bitcoin_review::observation_json("confirmed", first_matched, first, now, false);
    document["other_rail_asset"] = serde_json::json!(other.asset.unwrap_or(AcceptedAsset::Btc));
    document["other_rail_amount"] = serde_json::json!(match other.asset {
        Some(AcceptedAsset::Usdt) => other.observed_units,
        _ => other.observed_sats,
    });
    document["other_rail_reference"] = serde_json::json!(other.txid);
    document
}

/// Money on both rails of one request, before the order settled: the order
/// goes to the existing manual-review path with both observations frozen. The
/// rail paykit-server names as paid first is the order's paid rail (so a
/// refund follows it); the seller sees the other rail beside it and returns
/// that payment from their own wallet. When paykit-server names no first
/// rail (neither payment qualified), the service does not guess: the paid
/// rail stays unrecorded, the observation says so, and a refund is refused
/// until the seller resolves the review as paid or abandoned. Nothing is
/// refunded and nothing settles automatically.
async fn apply_dual_rail_review(
    state: &AppState,
    row: &ClaimedPaykitOrder,
    usdt: &PaykitUsdtObservation,
    bitcoin: &PaykitStatusOutcome,
    paid_asset: Option<AcceptedAsset>,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let (PaykitStatusOutcome::Confirmed { facts, .. }
    | PaykitStatusOutcome::AcceptancePending { facts }) = bitcoin
    else {
        anyhow::bail!("a dual-rail review needs a Bitcoin leg holding money");
    };
    let bitcoin_matched = matches!(
        bitcoin,
        PaykitStatusOutcome::Confirmed {
            amount_matched: true,
            ..
        } | PaykitStatusOutcome::AcceptancePending { .. }
    );
    let usdt_observation = usdt.as_observation();
    let rail_known = paid_asset.is_some();
    let first_is_usdt = paid_asset == Some(AcceptedAsset::Usdt);
    let (first, first_matched, other) = if first_is_usdt {
        (&usdt_observation, usdt.amount_matched, &facts.observation)
    } else {
        (&facts.observation, bitcoin_matched, &usdt_observation)
    };
    let mut tx = state.pool.begin().await?;
    let payment: Option<PaymentRow> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE id = $1 FOR UPDATE"
    ))
    .bind(row.payment_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(payment) = payment else {
        anyhow::bail!("paykit order {} references a missing payment", row.id);
    };
    if payment.adapter != "paykit"
        || !matches!(payment.state.as_str(), "awaiting_entitlement" | "expired")
    {
        tx.rollback().await?;
        return Ok(false);
    }
    // Canonical lock order: payment, then order. Fence stale Paykit HTTP
    // responses BEFORE any rail, finality, payment, or order mutation.
    let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
        anyhow::bail!("paykit order {} is missing", row.id);
    };
    if is_stale_paykit_finality_poll(row, &order) {
        log_stale_paykit_poll("apply_dual_rail_review", row, &order);
        tx.rollback().await?;
        return Ok(false);
    }
    let mut rail_recorded = rail_known;
    if rail_known
        && record_settlement_rail(&mut tx, row.id, first, first_is_usdt.then_some(usdt), now)
            .await?
            == RailRecordOutcome::RefusedUnknownDenomination
    {
        rail_recorded = false;
    }
    let (revision,): (i64,) = sqlx::query_as(
        "UPDATE payments SET state = 'manual_review', revision = revision + 1, \
         review_reason = 'amount_mismatch', manual_review_entered_at = $2, updated_at = $2 \
         WHERE id = $1 RETURNING revision",
    )
    .bind(payment.id)
    .bind(now)
    .fetch_one(&mut *tx)
    .await?;
    let event_id = crate::executor::insert_event(
        &mut tx,
        row.id,
        &ids::payment_aggregate_id(payment.id),
        revision,
        &row.buyer_pubky,
        "payment.manual_review",
        now,
    )
    .await?;
    crate::handlers::insert_bitcoin_manual_review_intent(
        &mut tx,
        event_id,
        &row.seller_pubky,
        row.id,
        crate::handlers::BitcoinReviewNotice::AmountMismatch,
        now,
    )
    .await?;
    let mut document = dual_rail_observation(first, first_matched, other, now);
    if !rail_recorded {
        document["paid_rail_unknown"] = serde_json::json!(true);
    }
    sqlx::query(
        "UPDATE orders SET paykit_request_state = 'confirmed', \
         paykit_seller_confirmation_entered_at = NULL, \
         paykit_seller_confirmation_deadline = NULL, paykit_observation = $3, \
         paykit_second_rail_at = $2, \
         paykit_last_check_completed_at = GREATEST(COALESCE(paykit_last_check_completed_at, $2), $2), \
         updated_at = $2 WHERE id = $1",
    )
    .bind(row.id)
    .bind(now)
    .bind(document)
    .execute(&mut *tx)
    .await?;
    if rail_recorded {
        freeze_paykit_observation(&mut tx, row.id, first.observed_sats).await?;
    }
    tx.commit().await?;
    tracing::error!(
        order_id = %row.id,
        code = "paykit_both_rails_paid",
        "ALERT money confirmed on both the Bitcoin and the USDT rail of one request; \
         routed to manual review"
    );
    Ok(true)
}

/// How long a USDT payment is polled while its finality is `pending` or
/// `reverted`, from the moment it took that value. Past it the order is no
/// longer polled.
pub(crate) const USDT_FINALITY_POLL_DAYS: i64 = 7;

/// How long an expired Paykit order whose payment was already `detected`
/// keeps polling before one final post-cutoff check and operator handoff.
pub(crate) const EXPIRED_DETECTED_POLL_DAYS: i64 = 14;

/// Hands off expired Paykit orders whose payment remained `detected` past
/// [`EXPIRED_DETECTED_POLL_DAYS`] after at least one poll check at or past the
/// cutoff by persisting a durable `needs_review` (`detected_unconfirmed`,
/// `status = expired_detected_unconfirmed`) row in `paykit_superseded_attempts`
/// so detected payments are never silently dropped when background polling
/// retires them, and unchecked post-cutoff orders always complete their final
/// Paykit poll before escalation.
pub async fn escalate_stale_detected_expired_orders(
    pool: &PgPool,
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    const BATCH_SIZE: i64 = 50;
    const MAX_BATCHES: u32 = 20;
    let mut escalated = 0u64;
    let mut cursor: Option<(DateTime<Utc>, Uuid)> = None;
    for _ in 0..MAX_BATCHES {
        let stale: Vec<(Uuid, DateTime<Utc>)> = sqlx::query_as(
            "SELECT o.id, COALESCE(o.paykit_expires_at, o.created_at) AS detected_ref \
             FROM orders o JOIN payments p ON p.order_id = o.id \
             WHERE p.adapter = 'paykit' \
               AND p.state = 'expired' \
               AND o.paykit_request_state = 'detected' \
               AND COALESCE(o.paykit_expires_at, o.created_at) + make_interval(days => $2) <= $1 \
               AND o.paykit_last_check_completed_at IS NOT NULL \
               AND o.paykit_last_check_completed_at >= COALESCE(o.paykit_expires_at, o.created_at) + make_interval(days => $2) \
               AND o.paykit_invoice_id IS NOT NULL \
               AND NOT EXISTS (SELECT 1 FROM paykit_superseded_attempts h \
                               WHERE h.order_id = o.id AND h.invoice_id = o.paykit_invoice_id \
                                 AND h.state <> 'watching') \
               AND ($3::timestamptz IS NULL \
                    OR (COALESCE(o.paykit_expires_at, o.created_at), o.id) > ($3, $4)) \
             ORDER BY COALESCE(o.paykit_expires_at, o.created_at), o.id LIMIT $5",
        )
        .bind(now)
        .bind(i32::try_from(EXPIRED_DETECTED_POLL_DAYS)?)
        .bind(cursor.map(|(at, _)| at))
        .bind(cursor.map(|(_, id)| id))
        .bind(BATCH_SIZE)
        .fetch_all(pool)
        .await?;
        let fetched = stale.len() as i64;
        if let Some((last_id, last_at)) = stale.last().copied() {
            cursor = Some((last_at, last_id));
        }
        for (order_id, _) in stale {
            let mut tx = pool.begin().await?;
            // Skip orders currently being escalated or settled by a parallel worker.
            let payment_state: Option<(String,)> = sqlx::query_as(
                "SELECT state FROM payments WHERE order_id = $1 FOR UPDATE SKIP LOCKED",
            )
            .bind(order_id)
            .fetch_optional(&mut *tx)
            .await?;
            if payment_state.as_ref().map(|(s,)| s.as_str()) != Some("expired") {
                tx.rollback().await?;
                continue;
            }
            let Some(order) = fetch_order_for_update(&mut tx, order_id).await? else {
                tx.rollback().await?;
                continue;
            };
            let Some(invoice_id) = order.paykit_invoice_id else {
                tx.rollback().await?;
                continue;
            };
            if order.paykit_request_state.as_deref() != Some("detected") {
                tx.rollback().await?;
                continue;
            }
            let detected_ref = order.paykit_expires_at.unwrap_or(order.created_at);
            let cutoff = detected_ref + chrono::Duration::days(EXPIRED_DETECTED_POLL_DAYS);
            if cutoff > now
                || order
                    .paykit_last_check_completed_at
                    .is_none_or(|completed| completed < cutoff)
            {
                tx.rollback().await?;
                continue;
            }
            let already_handled: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM paykit_superseded_attempts \
                     WHERE order_id = $1 AND invoice_id = $2 AND state <> 'watching' \
                 )",
            )
            .bind(order_id)
            .bind(invoice_id)
            .fetch_one(&mut *tx)
            .await?;
            if already_handled {
                tx.rollback().await?;
                continue;
            }
            crate::paykit_attempts::record_released_attempt(&mut tx, order_id, now).await?;
            let held = sqlx::query(
                "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
                 review_reason = 'detected_unconfirmed', observation = $3, closed_at = $4 \
                 WHERE order_id = $1 AND invoice_id = $2 AND state = 'watching'",
            )
            .bind(order_id)
            .bind(invoice_id)
            .bind(serde_json::json!({
                "status": "expired_detected_unconfirmed",
                "paykit_expires_at": order.paykit_expires_at,
                "detected_since": detected_ref,
                "observed_at": now,
                "order_observation": order.paykit_observation,
            }))
            .bind(now)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            if held.rows_affected() == 1 {
                escalated += 1;
                tracing::error!(
                    order_id = %order_id,
                    invoice_id = %invoice_id,
                    code = "expired_detected_paykit_handoff",
                    "ALERT an expired Paykit order with a detected payment reached the 14-day \
                     polling cutoff without confirming; handed off for operator review"
                );
            } else {
                tracing::error!(
                    order_id = %order_id,
                    invoice_id = %invoice_id,
                    code = "expired_detected_paykit_escalation_not_recorded",
                    "ALERT an expired Paykit order with a detected payment reached the 14-day \
                     polling cutoff and could not be held for review; inspect order directly"
                );
            }
        }
        if fetched < BATCH_SIZE {
            break;
        }
    }
    Ok(escalated)
}

/// Escalates USDT payments whose finality stayed `pending` (included, never
/// finalized) or `reverted` (reorganised away, never returned) for
/// [`USDT_FINALITY_POLL_DAYS`]: polling stops (the claim bounds it), and one
/// durable operator row is written (`needs_review`, `detected_unconfirmed`,
/// `observation.status` `usdt_finality_pending` or `usdt_finality_reverted`),
/// listed by `paykit-attempts-admin list`. The order stays paid and its
/// finality stays as it was, so physical fulfilment stays blocked until an
/// operator has checked the transfer. A reappearing transfer takes a new
/// finality value, which restarts the clock.
/// Idempotent: an order that already has a held row for its invoice is left
/// alone. Returns how many orders were escalated.
pub async fn escalate_stale_usdt_finality(
    pool: &PgPool,
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    const BATCH_SIZE: i64 = 50;
    const MAX_BATCHES: u32 = 20;
    let mut escalated = 0u64;
    let mut cursor: Option<(DateTime<Utc>, Uuid)> = None;
    for _ in 0..MAX_BATCHES {
        let stale: Vec<(Uuid, DateTime<Utc>)> = sqlx::query_as(
            "SELECT o.id, o.payment_finality_at FROM orders o JOIN payments p ON p.order_id = o.id \
             WHERE o.payment_method = 'paykit' \
             AND o.payment_finality IN ('pending', 'reverted') \
             AND o.payment_finality_at IS NOT NULL \
             AND o.payment_finality_at + make_interval(days => $2) <= $1 \
             AND p.state = 'confirmed' AND o.paykit_invoice_id IS NOT NULL \
             AND NOT EXISTS ( \
                 SELECT 1 FROM paykit_superseded_attempts h \
                 WHERE h.order_id = o.id AND h.invoice_id = o.paykit_invoice_id \
                   AND ( \
                       (h.review_reason = 'detected_unconfirmed' \
                        AND h.observation->>'status' IN ('usdt_finality_pending', 'usdt_finality_reverted') \
                        AND (h.state = 'needs_review' \
                             OR (h.state = 'resolved' \
                                 AND (h.resolution_outcome = 'refunded' \
                                      OR COALESCE(h.resolved_at, h.closed_at) >= o.payment_finality_at)))) \
                       OR (h.state = 'needs_review' \
                           AND (h.review_reason = 'payment_settled' \
                                OR (h.review_reason = 'upstream_inconsistent' \
                                    AND h.observation->>'status' = 'usdt_different_transfer')) \
                           AND COALESCE(h.observation ? 'usdt_finality_stale', false)) \
                   ) \
             ) \
             AND NOT EXISTS ( \
                 SELECT 1 FROM paykit_attempt_resolutions r \
                 WHERE r.order_id = o.id AND r.invoice_id = o.paykit_invoice_id \
                   AND r.review_reason = 'detected_unconfirmed' \
                   AND r.observation_status IN ('usdt_finality_pending', 'usdt_finality_reverted') \
                   AND (r.action = 'refunded' OR r.recorded_at >= o.payment_finality_at) \
             ) \
             AND ($3::timestamptz IS NULL OR (o.payment_finality_at, o.id) > ($3, $4)) \
             ORDER BY o.payment_finality_at, o.id LIMIT $5",
        )
        .bind(now)
        .bind(i32::try_from(USDT_FINALITY_POLL_DAYS)?)
        .bind(cursor.map(|(at, _)| at))
        .bind(cursor.map(|(_, id)| id))
        .bind(BATCH_SIZE)
        .fetch_all(pool)
        .await?;
        let fetched = stale.len() as i64;
        if let Some((last_id, last_at)) = stale.last().copied() {
            cursor = Some((last_at, last_id));
        }
        for (order_id, _) in stale {
            let mut tx = pool.begin().await?;
            let payment_state: Option<(String,)> = sqlx::query_as(
                "SELECT state FROM payments WHERE order_id = $1 FOR UPDATE SKIP LOCKED",
            )
            .bind(order_id)
            .fetch_optional(&mut *tx)
            .await?;
            if payment_state.as_ref().map(|(s,)| s.as_str()) != Some("confirmed") {
                tx.rollback().await?;
                continue;
            }
            let Some(order) = fetch_order_for_update(&mut tx, order_id).await? else {
                tx.rollback().await?;
                continue;
            };
            let (Some(invoice_id), Some(since)) =
                (order.paykit_invoice_id, order.payment_finality_at)
            else {
                tx.rollback().await?;
                continue;
            };
            let Some(finality) = order
                .payment_finality
                .as_deref()
                .filter(|finality| matches!(*finality, "pending" | "reverted"))
            else {
                tx.rollback().await?;
                continue;
            };
            if since + chrono::Duration::days(USDT_FINALITY_POLL_DAYS) > now {
                tx.rollback().await?;
                continue;
            }
            let prior_finality_resolved: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM paykit_attempt_resolutions \
                     WHERE order_id = $1 AND invoice_id = $2 \
                       AND review_reason = 'detected_unconfirmed' \
                       AND observation_status IN ('usdt_finality_pending', 'usdt_finality_reverted') \
                       AND (action = 'refunded' OR recorded_at >= $3) \
                 )",
            )
            .bind(order_id)
            .bind(invoice_id)
            .bind(since)
            .fetch_one(&mut *tx)
            .await?;
            if prior_finality_resolved {
                tx.rollback().await?;
                continue;
            }
            crate::paykit_attempts::record_released_attempt(&mut tx, order_id, now).await?;
            let existing: Option<PriorAttemptResolutionRow> = sqlx::query_as(
                "SELECT state, review_reason, observation->>'status' AS observation_status, \
                        observation, closed_at, resolution_outcome, resolution_note, \
                        resolved_by, resolved_at \
                 FROM paykit_superseded_attempts \
                 WHERE order_id = $1 AND invoice_id = $2 FOR UPDATE",
            )
            .bind(order_id)
            .bind(invoice_id)
            .fetch_optional(&mut *tx)
            .await?;
            let mut details = serde_json::json!({
                "status": format!("usdt_finality_{finality}"),
                "finality": finality,
                "paid_asset": order.payment_asset,
                "finality_since": since,
                "observed_at": now,
            });
            let recorded = match existing {
                Some(prior)
                    if prior.review_reason.as_deref() == Some("detected_unconfirmed")
                        && matches!(
                            prior.observation_status.as_deref(),
                            Some("usdt_finality_pending" | "usdt_finality_reverted")
                        )
                        && (prior.state == "needs_review"
                            || (prior.state == "resolved"
                                && (prior.resolution_outcome.as_deref() == Some("refunded")
                                    || prior
                                        .resolved_at
                                        .or(prior.closed_at)
                                        .is_none_or(|ts| ts >= since)))) =>
                {
                    tx.rollback().await?;
                    continue;
                }
                Some(prior)
                    if prior.state == "needs_review"
                        && (prior.review_reason.as_deref() == Some("payment_settled")
                            || (prior.review_reason.as_deref()
                                == Some("upstream_inconsistent")
                                && prior.observation_status.as_deref()
                                    == Some("usdt_different_transfer"))) =>
                {
                    // Preserve unresolved second-rail or different-transfer reviews
                    // without clobbering their obligations; annotate once so
                    // operators see both concerns, and once resolved the next
                    // sweep reopens this row as a dedicated `usdt_finality_*` review.
                    let annotated = sqlx::query(
                        "UPDATE paykit_superseded_attempts \
                         SET observation = jsonb_set( \
                             COALESCE(observation, '{}'::jsonb), \
                             '{usdt_finality_stale}', \
                             $3, \
                             true \
                         ) \
                         WHERE order_id = $1 AND invoice_id = $2 \
                           AND state = 'needs_review' \
                           AND (review_reason = 'payment_settled' \
                                OR (review_reason = 'upstream_inconsistent' \
                                    AND observation->>'status' = 'usdt_different_transfer')) \
                           AND NOT COALESCE(observation ? 'usdt_finality_stale', false)",
                    )
                    .bind(order_id)
                    .bind(invoice_id)
                    .bind(&details)
                    .execute(&mut *tx)
                    .await?;
                    if annotated.rows_affected() == 0 {
                        tx.rollback().await?;
                        continue;
                    }
                    true
                }
                Some(prior)
                    if matches!(
                        prior.state.as_str(),
                        "watching" | "late_money" | "closed_unpaid"
                    ) || (prior.state == "resolved"
                        && (prior.review_reason.as_deref() == Some("payment_settled")
                            || (prior.review_reason.as_deref()
                                == Some("upstream_inconsistent")
                                && prior.observation_status.as_deref()
                                    == Some("usdt_different_transfer"))
                            || (prior.review_reason.as_deref()
                                == Some("detected_unconfirmed")
                                && matches!(
                                    prior.observation_status.as_deref(),
                                    Some("usdt_finality_pending" | "usdt_finality_reverted")
                                )
                                && prior.resolution_outcome.as_deref() != Some("refunded")
                                && prior
                                    .resolved_at
                                    .or(prior.closed_at)
                                    .is_some_and(|ts| ts < since)))) =>
                {
                    let prior_json =
                        archive_prior_resolution(&mut tx, order_id, invoice_id, &prior).await?;
                    let carried_resolved_alts = collect_resolved_alternate_txids_for_prior(&prior);
                    let carried_dismissed_alts =
                        collect_dismissed_unconfirmed_alternate_txids_for_prior(&prior);
                    let prior_terminal_attempt =
                        matches!(prior.state.as_str(), "late_money" | "closed_unpaid").then(|| {
                            serde_json::json!({
                                "state": prior.state,
                                "closed_at": prior.closed_at,
                                "observation": prior.observation,
                            })
                        });
                    let is_top_level_diff = prior.review_reason.as_deref()
                        == Some("upstream_inconsistent")
                        && prior.observation_status.as_deref() == Some("usdt_different_transfer");
                    let unresolved_nested_diff = prior.observation.as_ref().and_then(|obs| {
                        obs.get("usdt_different_transfer")
                            .or_else(|| obs.get("prior_usdt_different_transfer"))
                            .and_then(|v| {
                                crate::paykit_attempts::filter_unresolved_alternate_diff(
                                    v,
                                    &carried_resolved_alts,
                                    &carried_dismissed_alts,
                                )
                            })
                            .or_else(|| {
                                is_top_level_diff.then_some(obs).and_then(|v| {
                                    crate::paykit_attempts::filter_unresolved_alternate_diff(
                                        v,
                                        &carried_resolved_alts,
                                        &carried_dismissed_alts,
                                    )
                                })
                            })
                    });
                    // If this row is already resolved with no remaining unresolved
                    // nested alternates, check immutable `paykit_attempt_resolutions`
                    // so a finality episode already dismissed or refunded before an
                    // in-place nested-alternate handoff is never spuriously reopened.
                    if prior.state == "resolved" && unresolved_nested_diff.is_none() {
                        let finality_already_resolved: bool = sqlx::query_scalar(
                            "SELECT EXISTS ( \
                                 SELECT 1 FROM paykit_attempt_resolutions \
                                 WHERE order_id = $1 AND invoice_id = $2 \
                                   AND review_reason = 'detected_unconfirmed' \
                                   AND observation_status IN ('usdt_finality_pending', 'usdt_finality_reverted') \
                                   AND (action = 'refunded' OR recorded_at >= $3) \
                             )",
                        )
                        .bind(order_id)
                        .bind(invoice_id)
                        .bind(since)
                        .fetch_one(&mut *tx)
                        .await?;
                        if finality_already_resolved {
                            tx.rollback().await?;
                            continue;
                        }
                    }
                    let carried_alt_refunds = prior
                        .observation
                        .as_ref()
                        .map(crate::paykit_attempts::collect_alternate_refunds)
                        .unwrap_or_default();
                    let (target_reason, target_obs) =
                        if let Some(mut diff_obs) = unresolved_nested_diff {
                            // Reopening a resolved row that still carries an unresolved
                            // nested `usdt_different_transfer` obligation MUST open
                            // directly as `upstream_inconsistent` / `usdt_different_transfer`
                            // with stale finality context attached, so later finality
                            // promotion never auto-dismisses the unresolved alternate(s).
                            if let Some(map) = diff_obs.as_object_mut() {
                                map.insert(
                                    "status".into(),
                                    serde_json::json!("usdt_different_transfer"),
                                );
                                map.insert("usdt_finality_stale".into(), details.clone());
                                if let Some(pr) = prior_json {
                                    map.insert("prior_resolution".into(), pr);
                                }
                                if let Some(pt) = prior_terminal_attempt {
                                    map.insert("prior_attempt".into(), pt);
                                }
                                if !carried_alt_refunds.is_empty() {
                                    map.insert(
                                        "alternate_refunds".into(),
                                        serde_json::Value::Object(carried_alt_refunds),
                                    );
                                }
                                if !carried_resolved_alts.is_empty() {
                                    map.insert(
                                        "refunded_alternate_txids".into(),
                                        serde_json::json!(carried_resolved_alts),
                                    );
                                    map.insert(
                                        "resolved_alternate_txids".into(),
                                        serde_json::json!(carried_resolved_alts),
                                    );
                                }
                                if !carried_dismissed_alts.is_empty() {
                                    map.insert(
                                        "dismissed_unconfirmed_alternate_txids".into(),
                                        serde_json::json!(carried_dismissed_alts),
                                    );
                                }
                            }
                            ("upstream_inconsistent", diff_obs)
                        } else {
                            if let Some(pr) = prior_json {
                                details["prior_resolution"] = pr;
                            }
                            if let Some(pt) = prior_terminal_attempt {
                                details["prior_attempt"] = pt;
                            }
                            if !carried_alt_refunds.is_empty() {
                                details["alternate_refunds"] =
                                    serde_json::Value::Object(carried_alt_refunds);
                            }
                            if !carried_resolved_alts.is_empty() {
                                details["refunded_alternate_txids"] =
                                    serde_json::json!(carried_resolved_alts);
                                details["resolved_alternate_txids"] =
                                    serde_json::json!(carried_resolved_alts);
                            }
                            if !carried_dismissed_alts.is_empty() {
                                details["dismissed_unconfirmed_alternate_txids"] =
                                    serde_json::json!(carried_dismissed_alts);
                            }
                            ("detected_unconfirmed", details)
                        };
                    let held = sqlx::query(
                        "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
                         review_reason = $5, observation = $3, closed_at = $4, \
                         resolution_outcome = NULL, resolution_note = NULL, \
                         resolved_by = NULL, resolved_at = NULL \
                         WHERE order_id = $1 AND invoice_id = $2 \
                           AND (state IN ('watching', 'late_money', 'closed_unpaid') \
                                OR (state = 'resolved' \
                                    AND (review_reason = 'payment_settled' \
                                         OR (review_reason = 'upstream_inconsistent' \
                                             AND observation->>'status' = 'usdt_different_transfer') \
                                         OR (review_reason = 'detected_unconfirmed' \
                                             AND observation->>'status' IN ('usdt_finality_pending', 'usdt_finality_reverted') \
                                             AND resolution_outcome IS DISTINCT FROM 'refunded' \
                                             AND COALESCE(resolved_at, closed_at) < $6))))",
                    )
                    .bind(order_id)
                    .bind(invoice_id)
                    .bind(&target_obs)
                    .bind(now)
                    .bind(target_reason)
                    .bind(since)
                    .execute(&mut *tx)
                    .await?;
                    held.rows_affected() == 1
                }
                _ => false,
            };
            tx.commit().await?;
            if recorded {
                escalated += 1;
                tracing::error!(
                    order_id = %order_id,
                    invoice_id = %invoice_id,
                    finality,
                    code = "usdt_finality_pending_too_long",
                    "ALERT a USDT payment was included but never finalized (or was reorganised away \
                     and never returned) within the polling bound; held for review, fulfilment \
                     stays blocked"
                );
            } else {
                // `record_released_attempt` writes no row for an order without
                // complete pins, so nothing was held. The order is no longer
                // polled and would otherwise be silent; say so on every pass.
                tracing::error!(
                    order_id = %order_id,
                    invoice_id = %invoice_id,
                    finality,
                    code = "usdt_finality_escalation_not_recorded",
                    "ALERT a USDT payment past its finality polling bound could not be held for \
                     review (no review row could be written); fulfilment stays blocked"
                );
            }
        }
        if fetched < BATCH_SIZE {
            break;
        }
    }
    Ok(escalated)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum UsdtFinalityMatch {
    /// Original settled USDT transfer confirmed included/finalized.
    Original,
    /// Authoritative on-time replacement USDT transfer AFTER the prior transfer
    /// was proven disappeared (`orders.payment_finality == "reverted"`), or an
    /// initial settlement with no prior transfer recorded yet, satisfying all
    /// order settlement terms (full required units, included, amount_matched,
    /// paid_on_time).
    Replacement { replaced_txid: Option<String> },
    /// Exact-amount replacement USDT transfer observed after a prior transfer
    /// was proven disappeared (`orders.payment_finality == "reverted"`), but
    /// marked late (`paid_on_time == false`). Must NEVER auto-promote finality
    /// or overwrite the primary observation; route for explicit operator review
    /// consistent with initial `late_settlement` handling.
    LateReplacement {
        replaced_txid: Option<String>,
        replacement_txid: String,
    },
    /// Paykit reported a differently hashed valid USDT transfer while the
    /// original transfer has NOT been proven disappeared (`payment_finality != "reverted"`).
    /// Must NOT overwrite `orders.paykit_observation` / payment amounts, reduce
    /// refund caps, promote finality, or dismiss open finality reviews; route
    /// to operator review preserving both transfers.
    DifferentTransfer {
        original_txid: String,
        alternate_txid: String,
    },
    /// Transfer does not satisfy order settlement terms and must not advance
    /// or restart finality tracking.
    Rejected(&'static str),
}

fn normalized_valid_usdt_tx_hash(input: &str) -> Option<String> {
    crate::refund_destination::normalize_nonzero_transaction_hash(input)
}

/// Returns `Some((original_txid, alternate_txid))` when `order` already carries
/// a valid nonzero `paykit_observation.txid` while NOT `reverted`, and `usdt`
/// reports a DIFFERENT valid nonzero `tx_hash` (including zero-confirmation /
/// non-included reports).
fn different_usdt_transfer_while_unreverted(
    order: &crate::model::OrderRow,
    usdt: &PaykitUsdtObservation,
) -> Option<(String, String)> {
    if order.payment_finality.as_deref() == Some("reverted") {
        return None;
    }
    let original_tx = order
        .paykit_observation
        .as_ref()
        .and_then(|v| v.get("txid"))
        .and_then(Value::as_str)
        .and_then(normalized_valid_usdt_tx_hash)?;
    let alternate_tx = normalized_valid_usdt_tx_hash(&usdt.tx_hash)?;
    (original_tx != alternate_tx).then_some((original_tx, alternate_tx))
}

fn verify_included_usdt_transfer(
    order: &crate::model::OrderRow,
    usdt: &PaykitUsdtObservation,
) -> UsdtFinalityMatch {
    if !usdt.included() {
        return UsdtFinalityMatch::Rejected("not_included");
    }
    let Some(normalized_tx) = normalized_valid_usdt_tx_hash(&usdt.tx_hash) else {
        return UsdtFinalityMatch::Rejected("invalid_tx_hash");
    };
    let original_tx = order
        .paykit_observation
        .as_ref()
        .and_then(|v| v.get("txid"))
        .and_then(Value::as_str)
        .and_then(normalized_valid_usdt_tx_hash);
    if original_tx.as_deref() == Some(normalized_tx.as_str()) {
        return UsdtFinalityMatch::Original;
    }
    // A differently hashed transfer while the prior transfer has NOT been
    // proven disappeared (`payment_finality != "reverted"`) may be a second
    // payment rather than a reorg replacement: never infer replacement from a
    // hash change alone.
    if let Some(orig) = original_tx.clone() {
        if order.payment_finality.as_deref() != Some("reverted") {
            return UsdtFinalityMatch::DifferentTransfer {
                original_txid: orig,
                alternate_txid: normalized_tx,
            };
        }
    } else if order.payment_finality.as_deref() == Some("pending") {
        return UsdtFinalityMatch::Rejected("missing_original_txid_while_pending");
    }
    if !usdt.amount_matched {
        return UsdtFinalityMatch::Rejected("replacement_amount_not_matched");
    }
    let required_units = order
        .paykit_payment_amounts
        .as_ref()
        .and_then(OfferedAssets::from_json)
        .and_then(|offered| offered.usdt_units)
        .or_else(|| {
            order
                .payment_amount_minor
                .and_then(|amount| u64::try_from(amount).ok())
                .filter(|&amount| amount > 0)
        });
    let Some(required) = required_units else {
        return UsdtFinalityMatch::Rejected("missing_required_usdt_units");
    };
    let obs = usdt.as_observation();
    if observed_differs_from_offer(order, &obs) {
        return UsdtFinalityMatch::Rejected("replacement_differs_from_offer");
    }
    if usdt.observed_units != Some(required) {
        return UsdtFinalityMatch::Rejected("replacement_amount_short_or_missing");
    }
    // A replacement transfer arriving AFTER a prior transfer reverted must
    // satisfy `paid_on_time` just like an initial USDT settlement; a late
    // replacement (`paid_on_time == false`) must never auto-promote finality
    // without manual review.
    if !usdt.paid_on_time && (original_tx.is_some() || order.payment_finality.is_some()) {
        return UsdtFinalityMatch::LateReplacement {
            replaced_txid: original_tx,
            replacement_txid: normalized_tx,
        };
    }
    UsdtFinalityMatch::Replacement {
        replaced_txid: original_tx,
    }
}

fn verify_finalized_usdt_transfer(
    order: &crate::model::OrderRow,
    usdt: &PaykitUsdtObservation,
) -> UsdtFinalityMatch {
    if !usdt.finalized {
        return UsdtFinalityMatch::Rejected("not_finalized");
    }
    verify_included_usdt_transfer(order, usdt)
}

async fn persist_replacement_usdt_observation(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    usdt: &PaykitUsdtObservation,
    replaced_txid: Option<&str>,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    let mut document = crate::bitcoin_review::observation_json(
        "confirmed",
        usdt.amount_matched,
        &usdt.as_observation(),
        now,
        false,
    );
    if let Some(normalized) = normalized_valid_usdt_tx_hash(&usdt.tx_hash) {
        document["txid"] = serde_json::json!(normalized);
    }
    if let Some(prior) = replaced_txid {
        document["replaced_txid"] = serde_json::json!(prior);
    }
    let replacement_amount: Option<i64> = usdt
        .observed_units
        .and_then(|units| i64::try_from(units).ok())
        .filter(|&units| units > 0);
    sqlx::query(
        "UPDATE orders \
         SET paykit_observation = $2, \
             payment_amount_minor = COALESCE($3, payment_amount_minor), \
             updated_at = $4 \
         WHERE id = $1",
    )
    .bind(order_id)
    .bind(document)
    .bind(replacement_amount)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    if let Some(amount) = replacement_amount {
        sqlx::query(
            "UPDATE payments \
             SET amount_minor = $2, currency = 'USDT', exponent = 6, updated_at = $3 \
             WHERE order_id = $1",
        )
        .bind(order_id)
        .bind(amount)
        .bind(now)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Applies one status to an order bound through `paykit` whose payment is
/// already settled. It keeps two facts current and never un-pays the order:
///
/// - the finality of a USDT payment: `pending` until paykit-server reports
///   a transfer satisfying the order's settlement rules finalized, `reverted`
///   if an included transfer disappears first, and back to `pending` or `final`
///   when a valid transfer reappears. `final` is terminal;
/// - money on the rail that did not pay the order, which can no longer be
///   taken, is held for review exactly like money on a released attempt of a
///   settled order.
async fn apply_settled_status(
    state: &AppState,
    row: &ClaimedPaykitOrder,
    outcome: &PaykitStatusOutcome,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let (usdt, bitcoin): (Option<&PaykitUsdtObservation>, Option<&PaykitStatusOutcome>) =
        match outcome {
            PaykitStatusOutcome::UsdtObserved { usdt, bitcoin, .. } => {
                (Some(usdt), Some(bitcoin.as_ref()))
            }
            PaykitStatusOutcome::Confirmed { .. }
            | PaykitStatusOutcome::AcceptancePending { .. }
            | PaykitStatusOutcome::Detected { .. }
            | PaykitStatusOutcome::Undetected
            | PaykitStatusOutcome::ActiveUndetected { .. } => (None, Some(outcome)),
            PaykitStatusOutcome::NotFound
            | PaykitStatusOutcome::Unavailable
            | PaykitStatusOutcome::ManualReview { .. } => return Ok(false),
        };
    let mut tx = state.pool.begin().await?;
    let payment_info: Option<(String, String)> =
        sqlx::query_as("SELECT state, adapter FROM payments WHERE id = $1 FOR UPDATE")
            .bind(row.payment_id)
            .fetch_optional(&mut *tx)
            .await?;
    if !matches!(
        payment_info.as_ref().map(|(s, a)| (s.as_str(), a.as_str())),
        Some(("confirmed", "paykit"))
    ) {
        tx.rollback().await?;
        return Ok(false);
    }
    let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
        anyhow::bail!("paykit order {} is missing", row.id);
    };
    if order.payment_method.as_deref() != Some("paykit") {
        tx.rollback().await?;
        return Ok(false);
    }
    if is_stale_paykit_finality_poll(row, &order) {
        log_stale_paykit_poll("apply_settled_status", row, &order);
        tx.rollback().await?;
        return Ok(false);
    }
    let paid_on = order.payment_asset.as_deref();
    let mut changed = false;
    if paid_on == Some("USDT") && order.payment_finality.as_deref() != Some("final") {
        match usdt {
            Some(usdt) if usdt.finalized => match verify_finalized_usdt_transfer(&order, usdt) {
                UsdtFinalityMatch::LateReplacement {
                    replaced_txid,
                    replacement_txid,
                } => {
                    tracing::error!(
                        order_id = %row.id,
                        original_txid = ?replaced_txid,
                        replacement_txid = %replacement_txid,
                        finalized = usdt.finalized,
                        confirmations = usdt.confirmations,
                        code = "usdt_late_replacement_review",
                        "ALERT finalized late USDT replacement transfer (paid_on_time = false) \
                         observed after revert; withholding finality promotion and routing for \
                         operator review"
                    );
                    changed |= flag_different_usdt_transfer(
                        &mut tx,
                        &order,
                        replaced_txid.as_deref(),
                        usdt,
                        now,
                    )
                    .await?;
                }
                UsdtFinalityMatch::DifferentTransfer {
                    original_txid,
                    alternate_txid,
                } => {
                    tracing::error!(
                        order_id = %row.id,
                        original_txid = %original_txid,
                        alternate_txid = %alternate_txid,
                        code = "usdt_different_transfer_while_pending",
                        "ALERT finalized USDT transfer carries a different tx hash while original \
                         transfer is not reverted; withholding promotion and routing for review"
                    );
                    changed |= flag_different_usdt_transfer(
                        &mut tx,
                        &order,
                        Some(&original_txid),
                        usdt,
                        now,
                    )
                    .await?;
                }
                UsdtFinalityMatch::Rejected(reason) => {
                    tracing::error!(
                        order_id = %row.id,
                        tx_hash = %usdt.tx_hash,
                        reason,
                        code = "usdt_finality_replacement_mismatch",
                        "ALERT finalized USDT transfer does not match order settlement \
                         terms; withholding finality promotion"
                    );
                }
                verification @ (UsdtFinalityMatch::Original
                | UsdtFinalityMatch::Replacement { .. }) => {
                    let refunded = crate::paykit_attempts::has_refunded_usdt_finality_decision(
                        &mut tx,
                        row.id,
                        row.paykit_invoice_id,
                    )
                    .await?;
                    if refunded {
                        tracing::warn!(
                            order_id = %row.id,
                            "skipping USDT finality promotion because operator recorded refund"
                        );
                    } else {
                        let mut promoted_final = false;
                        match verification {
                            UsdtFinalityMatch::Original => {
                                if set_payment_finality(&mut tx, row.id, "final", now).await? {
                                    changed = true;
                                    promoted_final = true;
                                }
                            }
                            UsdtFinalityMatch::Replacement { replaced_txid } => {
                                if set_payment_finality(&mut tx, row.id, "final", now).await? {
                                    persist_replacement_usdt_observation(
                                        &mut tx,
                                        row.id,
                                        usdt,
                                        replaced_txid.as_deref(),
                                        now,
                                    )
                                    .await?;
                                    changed = true;
                                    promoted_final = true;
                                }
                            }
                            UsdtFinalityMatch::LateReplacement { .. }
                            | UsdtFinalityMatch::DifferentTransfer { .. }
                            | UsdtFinalityMatch::Rejected(_) => unreachable!(),
                        }
                        if promoted_final {
                            crate::paykit_attempts::close_usdt_finality_review_on_promotion(
                                &mut tx,
                                row.id,
                                row.paykit_invoice_id,
                                "finality confirmed on settled poll",
                                SYSTEM_ACTOR,
                                now,
                            )
                            .await?;
                        }
                    }
                }
            },
            Some(usdt) if usdt.included() => match verify_included_usdt_transfer(&order, usdt) {
                UsdtFinalityMatch::LateReplacement {
                    replaced_txid,
                    replacement_txid,
                } => {
                    tracing::error!(
                        order_id = %row.id,
                        original_txid = ?replaced_txid,
                        replacement_txid = %replacement_txid,
                        finalized = usdt.finalized,
                        confirmations = usdt.confirmations,
                        code = "usdt_late_replacement_review",
                        "ALERT included late USDT replacement transfer (paid_on_time = false) \
                         observed after revert; withholding pending transition and routing for \
                         operator review"
                    );
                    changed |= flag_different_usdt_transfer(
                        &mut tx,
                        &order,
                        replaced_txid.as_deref(),
                        usdt,
                        now,
                    )
                    .await?;
                }
                UsdtFinalityMatch::DifferentTransfer {
                    original_txid,
                    alternate_txid,
                } => {
                    tracing::error!(
                        order_id = %row.id,
                        original_txid = %original_txid,
                        alternate_txid = %alternate_txid,
                        code = "usdt_different_transfer_while_pending",
                        "ALERT included USDT transfer carries a different tx hash while original \
                         transfer is not reverted; preserving original observation and routing \
                         for review"
                    );
                    changed |= flag_different_usdt_transfer(
                        &mut tx,
                        &order,
                        Some(&original_txid),
                        usdt,
                        now,
                    )
                    .await?;
                }
                UsdtFinalityMatch::Rejected(reason) => {
                    tracing::error!(
                        order_id = %row.id,
                        tx_hash = %usdt.tx_hash,
                        reason,
                        code = "usdt_finality_replacement_mismatch",
                        "ALERT included USDT transfer does not match order settlement \
                         terms; withholding pending finality transition"
                    );
                }
                verification @ (UsdtFinalityMatch::Original
                | UsdtFinalityMatch::Replacement { .. }) => {
                    let refunded = crate::paykit_attempts::has_refunded_usdt_finality_decision(
                        &mut tx,
                        row.id,
                        row.paykit_invoice_id,
                    )
                    .await?;
                    if refunded {
                        tracing::warn!(
                            order_id = %row.id,
                            "skipping USDT pending finality transition because operator recorded refund"
                        );
                    } else {
                        match verification {
                            UsdtFinalityMatch::Original => {
                                changed |=
                                    set_payment_finality(&mut tx, row.id, "pending", now).await?;
                            }
                            UsdtFinalityMatch::Replacement { replaced_txid } => {
                                if set_payment_finality(&mut tx, row.id, "pending", now).await? {
                                    persist_replacement_usdt_observation(
                                        &mut tx,
                                        row.id,
                                        usdt,
                                        replaced_txid.as_deref(),
                                        now,
                                    )
                                    .await?;
                                    changed = true;
                                }
                            }
                            UsdtFinalityMatch::LateReplacement { .. }
                            | UsdtFinalityMatch::DifferentTransfer { .. }
                            | UsdtFinalityMatch::Rejected(_) => unreachable!(),
                        }
                    }
                }
            },
            // A non-included (e.g. 0-confirmation) USDT observation with a
            // DIFFERENT valid hash must NEVER manufacture `reverted` while the
            // original transfer is not proven gone: preserve A and route B to
            // operator review. Only the same original transfer losing inclusion
            // (or explicit absence `None`) authorizes transitioning to `reverted`.
            Some(usdt) => {
                if let Some((original_txid, alternate_txid)) =
                    different_usdt_transfer_while_unreverted(&order, usdt)
                {
                    tracing::error!(
                        order_id = %row.id,
                        original_txid = %original_txid,
                        alternate_txid = %alternate_txid,
                        code = "usdt_different_transfer_while_pending",
                        "ALERT non-included USDT transfer carries a different tx hash while \
                         original transfer is not reverted; preserving pending finality and \
                         routing for operator review"
                    );
                    changed |= flag_different_usdt_transfer(
                        &mut tx,
                        &order,
                        Some(&original_txid),
                        usdt,
                        now,
                    )
                    .await?;
                } else {
                    let original_tx = order
                        .paykit_observation
                        .as_ref()
                        .and_then(|v| v.get("txid"))
                        .and_then(Value::as_str)
                        .and_then(normalized_valid_usdt_tx_hash);
                    let same_original = original_tx.is_none()
                        || original_tx.as_deref()
                            == normalized_valid_usdt_tx_hash(&usdt.tx_hash).as_deref();
                    if same_original {
                        changed |= set_payment_finality(&mut tx, row.id, "reverted", now).await?;
                    }
                }
            }
            // An included transfer that the status no longer carries was
            // reorganised away. Only a definitive answer reverts it.
            None => {
                changed |= set_payment_finality(&mut tx, row.id, "reverted", now).await?;
            }
        }
    } else if paid_on == Some("USDT") && order.payment_finality.as_deref() == Some("final") {
        // Finality is terminal, but a different USDT tx hash observed during
        // the post-settlement observation tail (either a duplicate USDT payment
        // or an earlier reverted transfer reappearing after a replacement
        // finalized) must still be routed to operator review without mutating
        // `payment_finality`, `paykit_observation`, or payment amounts.
        if let Some(usdt) = usdt {
            if let Some((original_txid, alternate_txid)) =
                different_usdt_transfer_while_unreverted(&order, usdt)
            {
                tracing::error!(
                    order_id = %row.id,
                    original_txid = %original_txid,
                    alternate_txid = %alternate_txid,
                    finalized = usdt.finalized,
                    confirmations = usdt.confirmations,
                    code = "usdt_different_transfer_after_final",
                    "ALERT USDT transfer with a different tx hash observed after order \
                     finality became final; keeping finality and primary observation intact \
                     and routing for operator review"
                );
                changed |=
                    flag_different_usdt_transfer(&mut tx, &order, Some(&original_txid), usdt, now)
                        .await?;
            }
        }
    }
    let other_rail = match (paid_on, usdt, bitcoin) {
        (Some("USDT"), _, Some(bitcoin)) if bitcoin_holds_money(bitcoin) => {
            let (PaykitStatusOutcome::Confirmed { facts, .. }
            | PaykitStatusOutcome::AcceptancePending { facts }) = bitcoin
            else {
                anyhow::bail!("a Bitcoin leg holding money carries facts");
            };
            Some(facts.observation.clone())
        }
        (Some("USDT"), _, _) => None,
        (_, Some(usdt), _) if usdt.included() => Some(usdt.as_observation()),
        _ => None,
    };
    if let Some(observation) = other_rail {
        changed |= flag_second_rail(&mut tx, &order, &observation, now).await?;
    }
    if changed {
        tx.commit().await?;
    } else {
        tx.rollback().await?;
    }
    Ok(changed)
}

/// On-demand recovery for a paid USDT order whose `payment_finality` stayed
/// `pending` or `reverted` past [`USDT_FINALITY_POLL_DAYS`] (after automatic
/// background polling stopped). Queries `paykit-server` OUTSIDE any open
/// database transaction; records confirmed second-rail Bitcoin independently of
/// whether USDT finality can promote, and promotes `orders.payment_finality`
/// to `final` (guarded by `revision = pre_revision`, settlement verification of
/// the finalized transfer, and absence of a recorded `refunded` operator
/// decision) inside one single transaction, returning `Some(promoted_revision)`
/// ONLY when `promoted_revision == pre_revision + 1`.
pub async fn recheck_stale_usdt_finality_once(
    state: &AppState,
    order_id: Uuid,
    actor: &str,
    allow_buyer: bool,
    expected_revision: Option<i64>,
    now: DateTime<Utc>,
) -> anyhow::Result<Option<i64>> {
    let Some(paykit) = state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
    else {
        return Ok(None);
    };
    let row: Option<(ClaimedPaykitOrder, i64, Option<String>, Option<String>)> = sqlx::query(
        "SELECT o.id, p.id AS payment_id, o.buyer_pubky, o.seller_pubky, o.paykit_invoice_id, \
                o.paykit_api, o.paykit_request_reference, o.paykit_request_state, \
                o.paykit_expires_at, o.paykit_allocation_mode, o.paykit_stack_id, \
                o.paykit_stack_endpoint, o.seller_confirms_bitcoin, o.payment_confirmation, \
                o.paykit_last_checked_at, o.paykit_last_check_completed_at, \
                o.payment_finality, o.payment_finality_at, o.payment_finality_fence, \
                o.revision, o.paykit_observation->>'txid' AS original_txid \
         FROM orders o JOIN payments p ON p.order_id = o.id \
         WHERE o.id = $1 AND (o.seller_pubky = $2 OR ($5 AND o.buyer_pubky = $2)) \
           AND o.payment_method = 'paykit' AND o.payment_asset = 'USDT' \
           AND o.paykit_api = 'upstream' \
           AND p.state = 'confirmed' AND o.paykit_request_state = 'confirmed' \
           AND o.payment_finality IN ('pending', 'reverted') \
           AND o.payment_finality_at IS NOT NULL \
           AND o.payment_finality_at + make_interval(days => $3) <= $4 \
           AND o.paykit_request_reference IS NOT NULL",
    )
    .bind(order_id)
    .bind(actor)
    .bind(i32::try_from(USDT_FINALITY_POLL_DAYS)?)
    .bind(now)
    .bind(allow_buyer)
    .try_map(|row: sqlx::postgres::PgRow| {
        use sqlx::{FromRow, Row};
        Ok((
            ClaimedPaykitOrder::from_row(&row)?,
            row.try_get::<i64, _>("revision")?,
            row.try_get::<Option<String>, _>("payment_finality")?,
            row.try_get::<Option<String>, _>("original_txid")?,
        ))
    })
    .fetch_optional(&state.pool)
    .await?;
    let Some((row, pre_revision, pre_finality, pre_original_tx_raw)) = row else {
        return Ok(None);
    };
    if expected_revision.is_some_and(|expected| expected != pre_revision) {
        return Ok(None);
    }
    let (outcome, delivery) = paykit
        .status_for(
            &row.seller_pubky,
            &row.paykit_request_reference,
            crate::payments::PaykitApi::Upstream,
            row.paykit_invoice_id,
            row.paykit_expires_at,
        )
        .await;
    if let Some(delivery) = delivery {
        let _ = record_paykit_delivery(&state.pool, &row, delivery).await;
    }
    let (usdt_obs, btc_obs): (
        Option<&PaykitUsdtObservation>,
        Option<&crate::payments::PaykitObservation>,
    ) = match &outcome {
        PaykitStatusOutcome::UsdtObserved { usdt, bitcoin, .. } => {
            let btc = match bitcoin.as_ref() {
                PaykitStatusOutcome::Confirmed { facts, .. }
                | PaykitStatusOutcome::AcceptancePending { facts } => Some(&facts.observation),
                _ => None,
            };
            (Some(usdt), btc)
        }
        PaykitStatusOutcome::Confirmed { facts, .. }
        | PaykitStatusOutcome::AcceptancePending { facts } => (None, Some(&facts.observation)),
        _ => (None, None),
    };
    let pre_original_tx = pre_original_tx_raw
        .as_deref()
        .and_then(normalized_valid_usdt_tx_hash);
    let has_finalized_usdt = usdt_obs.is_some_and(|usdt| usdt.finalized);
    let has_different_usdt = pre_finality.as_deref() != Some("reverted")
        && usdt_obs.is_some_and(|usdt| {
            matches!(
                (pre_original_tx.as_deref(), normalized_valid_usdt_tx_hash(&usdt.tx_hash)),
                (Some(orig), Some(alt)) if orig != alt.as_str()
            )
        });
    let has_late_replacement_usdt = pre_finality.as_deref() == Some("reverted")
        && usdt_obs.is_some_and(|usdt| {
            usdt.included()
                && !usdt.paid_on_time
                && normalized_valid_usdt_tx_hash(&usdt.tx_hash)
                    .is_some_and(|alt| pre_original_tx.as_deref() != Some(alt.as_str()))
        });
    if !has_finalized_usdt && !has_different_usdt && !has_late_replacement_usdt && btc_obs.is_none()
    {
        return Ok(None);
    }

    // Open one transaction to record any confirmed second-rail Bitcoin
    // independently of finality promotion, and to promote finality only when
    // revision, transfer settlement rules, and non-refunded operator status all
    // hold under lock.
    let mut tx = state.pool.begin().await?;
    let payment_info: Option<(String, String)> =
        sqlx::query_as("SELECT state, adapter FROM payments WHERE id = $1 FOR UPDATE")
            .bind(row.payment_id)
            .fetch_optional(&mut *tx)
            .await?;
    if !matches!(
        payment_info.as_ref().map(|(s, a)| (s.as_str(), a.as_str())),
        Some(("confirmed", "paykit"))
    ) {
        tx.rollback().await?;
        return Ok(None);
    }
    let Some(order) = fetch_order_for_update(&mut tx, row.id).await? else {
        tx.rollback().await?;
        return Ok(None);
    };
    if order.payment_method.as_deref() != Some("paykit")
        || order.payment_asset.as_deref() != Some("USDT")
        || order.paykit_api.as_deref() != Some("upstream")
        || order.paykit_request_state.as_deref() != Some("confirmed")
        || order.paykit_invoice_id != Some(row.paykit_invoice_id)
    {
        tx.rollback().await?;
        return Ok(None);
    }

    // Fence stale live rechecks BEFORE recording second-rail Bitcoin,
    // different-transfer reviews, or finality promotion so an overtaken HTTP
    // response can never write a spurious mandatory-refund review or mutate
    // `paykit_second_rail_at`.
    if is_stale_paykit_finality_poll(&row, &order) {
        log_stale_paykit_poll("recheck_stale_usdt_finality_once", &row, &order);
        tx.rollback().await?;
        return Ok(None);
    }

    // Record confirmed second-rail Bitcoin independently of whether USDT
    // finality promotes so an operator always sees Bitcoin owed back even
    // while USDT remains pending, reverted, disappeared, underpaid, or refunded.
    let second_rail_recorded = if let Some(observation) = btc_obs {
        flag_second_rail(&mut tx, &order, observation, now).await?
    } else {
        false
    };

    // Record any differently hashed USDT transfer (included or zero-confirmation,
    // finalized or not) while the original transfer is not reverted, even if
    // `btc_obs` is None or `order.revision` moved concurrently.
    let different_recorded = if let Some(usdt) = usdt_obs {
        if let Some((original_txid, alternate_txid)) =
            different_usdt_transfer_while_unreverted(&order, usdt)
        {
            tracing::error!(
                order_id = %order.id,
                original_txid = %original_txid,
                alternate_txid = %alternate_txid,
                finalized = usdt.finalized,
                confirmations = usdt.confirmations,
                code = "usdt_different_transfer_while_pending",
                "ALERT live USDT finality recheck observed a different tx hash while original \
                 transfer is not reverted; withholding finality promotion and routing for \
                 operator review"
            );
            let recorded =
                flag_different_usdt_transfer(&mut tx, &order, Some(&original_txid), usdt, now)
                    .await?;
            if second_rail_recorded || recorded {
                tx.commit().await?;
            } else {
                tx.rollback().await?;
            }
            return Ok(None);
        }
        if !usdt.finalized {
            if let UsdtFinalityMatch::LateReplacement {
                replaced_txid,
                replacement_txid,
            } = verify_included_usdt_transfer(&order, usdt)
            {
                tracing::error!(
                    order_id = %order.id,
                    original_txid = ?replaced_txid,
                    replacement_txid = %replacement_txid,
                    finalized = usdt.finalized,
                    confirmations = usdt.confirmations,
                    code = "usdt_late_replacement_review",
                    "ALERT live USDT finality recheck observed an included late replacement \
                     transfer (paid_on_time = false) after revert; withholding promotion and \
                     routing for operator review"
                );
                let recorded = flag_different_usdt_transfer(
                    &mut tx,
                    &order,
                    replaced_txid.as_deref(),
                    usdt,
                    now,
                )
                .await?;
                if second_rail_recorded || recorded {
                    tx.commit().await?;
                } else {
                    tx.rollback().await?;
                }
                return Ok(None);
            }
        }
        false
    } else {
        false
    };

    if !has_finalized_usdt || order.revision != pre_revision {
        if second_rail_recorded || different_recorded {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
        }
        return Ok(None);
    }
    let usdt = usdt_obs.expect("has_finalized_usdt implies Some(usdt)");

    let replacement_txid = match verify_finalized_usdt_transfer(&order, usdt) {
        UsdtFinalityMatch::Original => None,
        UsdtFinalityMatch::Replacement { replaced_txid } => Some(replaced_txid),
        UsdtFinalityMatch::LateReplacement {
            replaced_txid,
            replacement_txid,
        } => {
            tracing::error!(
                order_id = %order.id,
                original_txid = ?replaced_txid,
                replacement_txid = %replacement_txid,
                finalized = usdt.finalized,
                confirmations = usdt.confirmations,
                code = "usdt_late_replacement_review",
                "ALERT live USDT finality recheck observed a finalized late replacement transfer \
                 (paid_on_time = false) after revert; withholding finality promotion and routing \
                 for operator review"
            );
            let recorded =
                flag_different_usdt_transfer(&mut tx, &order, replaced_txid.as_deref(), usdt, now)
                    .await?;
            if second_rail_recorded || recorded {
                tx.commit().await?;
            } else {
                tx.rollback().await?;
            }
            return Ok(None);
        }
        UsdtFinalityMatch::DifferentTransfer {
            original_txid,
            alternate_txid,
        } => {
            tracing::error!(
                order_id = %order.id,
                original_txid = %original_txid,
                alternate_txid = %alternate_txid,
                code = "usdt_different_transfer_while_pending",
                "ALERT live USDT finality recheck observed a different finalized tx hash while \
                 original transfer is not reverted; withholding finality promotion and routing \
                 for operator review"
            );
            let recorded =
                flag_different_usdt_transfer(&mut tx, &order, Some(&original_txid), usdt, now)
                    .await?;
            if second_rail_recorded || recorded {
                tx.commit().await?;
            } else {
                tx.rollback().await?;
            }
            return Ok(None);
        }
        UsdtFinalityMatch::Rejected(reason) => {
            tracing::error!(
                order_id = %order.id,
                tx_hash = %usdt.tx_hash,
                reason,
                code = "usdt_finality_replacement_mismatch",
                "ALERT live USDT finality recheck refused finalized transfer that does not \
                 satisfy order settlement terms; fulfilment stays blocked"
            );
            if second_rail_recorded {
                tx.commit().await?;
            } else {
                tx.rollback().await?;
            }
            return Ok(None);
        }
    };

    if crate::paykit_attempts::has_refunded_usdt_finality_decision(
        &mut tx,
        order.id,
        row.paykit_invoice_id,
    )
    .await?
    {
        tracing::warn!(
            order_id = %order.id,
            invoice_id = %row.paykit_invoice_id,
            "withholding live USDT finality promotion because operator already recorded refund"
        );
        if second_rail_recorded {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
        }
        return Ok(None);
    }

    let Some(promoted_revision) =
        set_payment_finality_returning_revision(&mut tx, row.id, "final", Some(pre_revision), now)
            .await?
    else {
        if second_rail_recorded {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
        }
        return Ok(None);
    };
    if let Some(replaced_txid) = replacement_txid {
        persist_replacement_usdt_observation(&mut tx, row.id, usdt, replaced_txid.as_deref(), now)
            .await?;
    }
    sqlx::query(
        "UPDATE orders \
         SET paykit_last_checked_at = GREATEST(COALESCE(paykit_last_checked_at, $2), $2), \
             paykit_last_check_completed_at = GREATEST(COALESCE(paykit_last_check_completed_at, $2), $2) \
         WHERE id = $1",
    )
    .bind(row.id)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    crate::paykit_attempts::close_usdt_finality_review_on_promotion(
        &mut tx,
        order_id,
        row.paykit_invoice_id,
        "finality confirmed on live recheck",
        SYSTEM_ACTOR,
        now,
    )
    .await?;
    tx.commit().await?;
    tracing::info!(
        order_id = %order_id,
        promoted_revision,
        "stale USDT finality resolved to final on live participant recheck"
    );
    Ok((promoted_revision == pre_revision + 1).then_some(promoted_revision))
}

#[derive(sqlx::FromRow)]
struct PriorAttemptResolutionRow {
    state: String,
    review_reason: Option<String>,
    observation_status: Option<String>,
    observation: Option<Value>,
    closed_at: Option<DateTime<Utc>>,
    resolution_outcome: Option<String>,
    resolution_note: Option<String>,
    resolved_by: Option<String>,
    resolved_at: Option<DateTime<Utc>>,
}

/// Archives a resolved `paykit_superseded_attempts` decision in immutable
/// `paykit_attempt_resolutions` (when not already present) and builds the
/// structured `prior_resolution` object to embed in the reopened observation.
async fn archive_prior_resolution(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    invoice_id: Uuid,
    prior: &PriorAttemptResolutionRow,
) -> Result<Option<Value>, sqlx::Error> {
    if prior.state != "resolved" {
        return Ok(None);
    }
    let (Some(outcome), Some(note), Some(operator), Some(resolved_at)) = (
        prior.resolution_outcome.as_deref(),
        prior.resolution_note.as_deref(),
        prior.resolved_by.as_deref(),
        prior.resolved_at,
    ) else {
        return Ok(None);
    };
    let already_archived: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
             SELECT 1 FROM paykit_attempt_resolutions \
             WHERE order_id = $1 AND invoice_id = $2 \
               AND action = $3 AND note = $4 \
               AND operator = $5 AND recorded_at = $6 \
         )",
    )
    .bind(order_id)
    .bind(invoice_id)
    .bind(outcome)
    .bind(note)
    .bind(operator)
    .bind(resolved_at)
    .fetch_one(&mut **tx)
    .await?;
    if !already_archived {
        crate::paykit_attempts::record_attempt_resolution(
            tx,
            order_id,
            invoice_id,
            outcome,
            prior.review_reason.as_deref(),
            prior.observation_status.as_deref(),
            note,
            operator,
            resolved_at,
        )
        .await?;
    }
    let mut prior_json = serde_json::json!({
        "outcome": outcome,
        "note": note,
        "resolved_by": operator,
        "resolved_at": resolved_at,
        "review_reason": prior.review_reason,
        "status": prior.observation_status,
    });
    if let Some(obs) = prior.observation.as_ref() {
        let txids = recorded_alternate_txids(obs);
        if !txids.is_empty() {
            prior_json["alternate_txids"] = serde_json::json!(txids);
        }
        if let Some(alt_txid) = obs.get("alternate_txid").and_then(Value::as_str) {
            prior_json["alternate_txid"] = serde_json::json!(alt_txid);
        }
        if let Some(refunded) = obs.get("refunded_alternate_txids") {
            prior_json["refunded_alternate_txids"] = refunded.clone();
        }
        if let Some(alt_refunds) = obs.get("alternate_refunds") {
            prior_json["alternate_refunds"] = alt_refunds.clone();
        }
    }
    Ok(Some(prior_json))
}

fn alternate_transfer_status(usdt: &PaykitUsdtObservation) -> &'static str {
    if usdt.finalized {
        "finalized"
    } else if usdt.included() {
        "included"
    } else {
        "unconfirmed"
    }
}

fn alternate_transfer_entry(
    alternate_txid: &str,
    usdt: &PaykitUsdtObservation,
    now: DateTime<Utc>,
) -> Value {
    serde_json::json!({
        "txid": alternate_txid,
        "amount_minor": usdt.observed_units,
        "finalized": usdt.finalized,
        "included": usdt.included(),
        "status": alternate_transfer_status(usdt),
        "amount_matched": usdt.amount_matched,
        "paid_on_time": usdt.paid_on_time,
        "late_settlement": !usdt.paid_on_time,
        "confirmations": usdt.confirmations,
        "observed_at": now,
    })
}

/// Extracts existing alternate transfer entries from a standalone or nested
/// `usdt_different_transfer` observation JSON object (supporting both the
/// deduplicated `alternate_transfers` array and single-alternate legacy shape).
fn extract_alternate_transfers(diff_obj: &Value) -> Vec<Value> {
    if let Some(arr) = diff_obj
        .get("alternate_transfers")
        .and_then(Value::as_array)
    {
        if !arr.is_empty() {
            return arr.clone();
        }
    }
    if let Some(txid) = diff_obj.get("alternate_txid").and_then(Value::as_str) {
        let mut entry = serde_json::json!({
            "txid": txid,
            "amount_minor": diff_obj.get("alternate_amount_minor").cloned().unwrap_or(Value::Null),
            "finalized": diff_obj.get("alternate_finalized").cloned().unwrap_or(Value::Null),
            "amount_matched": diff_obj.get("alternate_amount_matched").and_then(Value::as_bool).unwrap_or(false),
            "confirmations": diff_obj.get("alternate_confirmations").cloned().unwrap_or(Value::Null),
            "observed_at": diff_obj.get("observed_at").cloned().unwrap_or(Value::Null),
        });
        if let Some(inc) = diff_obj.get("alternate_included") {
            entry["included"] = inc.clone();
        }
        if let Some(st) = diff_obj.get("alternate_status") {
            entry["status"] = st.clone();
        }
        return vec![entry];
    }
    Vec::new()
}

/// Collects every normalized lowercase alternate `txid` present on a
/// `usdt_different_transfer` observation or `prior_resolution` object.
fn recorded_alternate_txids(obj: &Value) -> Vec<String> {
    let mut txids = Vec::new();
    let mut push_unique = |s: &str| {
        let norm = s.to_ascii_lowercase();
        if !txids.contains(&norm) {
            txids.push(norm);
        }
    };
    if let Some(arr) = obj.get("alternate_txids").and_then(Value::as_array) {
        for v in arr {
            if let Some(s) = v.as_str() {
                push_unique(s);
            }
        }
    }
    if let Some(arr) = obj.get("alternate_transfers").and_then(Value::as_array) {
        for entry in arr {
            if let Some(s) = entry.get("txid").and_then(Value::as_str) {
                push_unique(s);
            }
        }
    }
    if let Some(s) = obj.get("alternate_txid").and_then(Value::as_str) {
        push_unique(s);
    }
    txids
}

/// Collects every alternate USDT `txid` permanently resolved via `refunded` on
/// this `(order_id, invoice_id)` row, combining cumulative
/// `resolved_alternate_txids`, refunded `prior_resolution` entries, and (when
/// the current row itself is a `refunded` `usdt_different_transfer`) its
/// recorded alternates. Dismissed zero-confirmation alternates are excluded so
/// they reopen if later included in a block.
fn collect_resolved_alternate_txids_for_prior(prior: &PriorAttemptResolutionRow) -> Vec<String> {
    let mut txids = prior
        .observation
        .as_ref()
        .map(crate::paykit_attempts::collect_resolved_alternate_txids)
        .unwrap_or_default();
    if let Some(obs) = prior.observation.as_ref() {
        if prior.state == "resolved"
            && prior.review_reason.as_deref() == Some("upstream_inconsistent")
            && prior.observation_status.as_deref() == Some("usdt_different_transfer")
        {
            match prior.resolution_outcome.as_deref() {
                Some("refunded") => {
                    // When explicit per-transfer refund coverage (`refunded_alternate_txids`
                    // or `alternate_refunds`) is present, `collect_resolved_alternate_txids`
                    // already harvested the exact covered txids. For legacy single-alternate
                    // rows without explicit coverage, only auto-mark when there is at most
                    // one recorded alternate txid so unrefunded transfers on a multi-alternate
                    // row are never silently suppressed.
                    let has_explicit_coverage = obs.get("refunded_alternate_txids").is_some()
                        || obs.get("alternate_refunds").is_some();
                    if !has_explicit_coverage {
                        let recorded = recorded_alternate_txids(obs);
                        if recorded.len() == 1 {
                            let norm = recorded[0].to_ascii_lowercase();
                            if !txids.contains(&norm) {
                                txids.push(norm);
                            }
                        }
                    }
                }
                Some("dismissed") => {
                    let dismissed_here = recorded_alternate_txids(obs);
                    txids.retain(|tx| !dismissed_here.iter().any(|d| d.eq_ignore_ascii_case(tx)));
                }
                _ => {}
            }
        }
    }
    txids
}

/// Collects every alternate USDT `txid` previously dismissed while explicitly
/// zero-confirmation on this `(order_id, invoice_id)` row (excluding any txid
/// already permanently refunded).
fn collect_dismissed_unconfirmed_alternate_txids_for_prior(
    prior: &PriorAttemptResolutionRow,
) -> Vec<String> {
    let refunded = collect_resolved_alternate_txids_for_prior(prior);
    let mut txids = prior
        .observation
        .as_ref()
        .map(crate::paykit_attempts::collect_dismissed_unconfirmed_alternate_txids)
        .unwrap_or_default();
    txids.retain(|tx| !refunded.iter().any(|r| r.eq_ignore_ascii_case(tx)));
    if let Some(obs) = prior.observation.as_ref() {
        if prior.state == "resolved"
            && prior.resolution_outcome.as_deref() == Some("dismissed")
            && prior.review_reason.as_deref() == Some("upstream_inconsistent")
            && prior.observation_status.as_deref() == Some("usdt_different_transfer")
        {
            for tx in recorded_alternate_txids(obs) {
                let norm = tx.to_ascii_lowercase();
                if !refunded.iter().any(|r| r.eq_ignore_ascii_case(&norm)) && !txids.contains(&norm)
                {
                    txids.push(norm);
                }
            }
        }
    }
    txids
}

/// Merges `new_entry` (for `alternate_txid`) into `existing` keyed by
/// normalized lowercase `txid`, preserving every distinct prior alternate
/// transfer so a third transfer C never erases unresolved alternate B.
/// Returns `(merged_entries, changed)` where `changed` is `false` when the
/// same `txid` is already recorded with identical finality, inclusion state
/// (`confirmations > 0`), amount, and `amount_matched`.
fn merge_alternate_transfers(
    mut existing: Vec<Value>,
    alternate_txid: &str,
    usdt: &PaykitUsdtObservation,
    now: DateTime<Utc>,
) -> (Vec<Value>, bool) {
    let new_entry = alternate_transfer_entry(alternate_txid, usdt, now);
    let new_included = usdt.included();
    for slot in &mut existing {
        let same_tx = slot
            .get("txid")
            .and_then(Value::as_str)
            .is_some_and(|tx| tx.eq_ignore_ascii_case(alternate_txid));
        if same_tx {
            if slot.get("finalized").and_then(Value::as_bool) == Some(true) && !usdt.finalized {
                return (existing, false);
            }
            let same_finalized =
                slot.get("finalized").and_then(Value::as_bool) == Some(usdt.finalized);
            let same_included = slot
                .get("confirmations")
                .and_then(Value::as_u64)
                .map(|c| c > 0)
                == Some(new_included);
            let same_amount =
                slot.get("amount_minor").and_then(Value::as_u64) == usdt.observed_units;
            let same_matched =
                slot.get("amount_matched").and_then(Value::as_bool) == Some(usdt.amount_matched);
            if same_finalized && same_included && same_amount && same_matched {
                return (existing, false);
            }
            *slot = new_entry;
            return (existing, true);
        }
    }
    existing.push(new_entry);
    (existing, true)
}

/// Routes an unexpected differently hashed USDT transfer observed while the
/// original transfer is not proven `reverted` to operator review in
/// `paykit_superseded_attempts` (`review_reason = 'upstream_inconsistent'`,
/// `observation.status = 'usdt_different_transfer'`), preserving BOTH the
/// original transfer (`original_txid` + `original_amount_minor`) AND every
/// distinct unresolved alternate transfer in `alternate_transfers`.
///
/// Coexists cleanly with second-rail (`payment_settled`) and stale finality
/// (`usdt_finality_*`) rows: never clobbers an open `payment_settled` review
/// (merging into its nested `usdt_different_transfer.alternate_transfers`),
/// preserves prior resolutions in `paykit_attempt_resolutions`, and stays
/// idempotent once an alternate transfer has already been recorded or resolved.
async fn flag_different_usdt_transfer(
    tx: &mut Transaction<'_, Postgres>,
    order: &crate::model::OrderRow,
    original_txid: Option<&str>,
    usdt: &PaykitUsdtObservation,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let Some(invoice_id) = order.paykit_invoice_id else {
        tracing::error!(
            order_id = %order.id,
            original_txid = ?original_txid,
            alternate_txid = %usdt.tx_hash,
            code = "usdt_different_transfer_missing_invoice",
            "ALERT different USDT transfer observed without paykit_invoice_id; cannot write \
             superseded attempt review row"
        );
        return Ok(false);
    };
    crate::paykit_attempts::record_released_attempt(tx, order.id, now).await?;
    let existing: Option<PriorAttemptResolutionRow> = sqlx::query_as(
        "SELECT state, review_reason, observation->>'status' AS observation_status, \
                observation, closed_at, resolution_outcome, resolution_note, \
                resolved_by, resolved_at \
         FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2 FOR UPDATE",
    )
    .bind(order.id)
    .bind(invoice_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(prior) = existing else {
        return Ok(false);
    };
    let alternate_txid = normalized_valid_usdt_tx_hash(&usdt.tx_hash)
        .unwrap_or_else(|| usdt.tx_hash.to_ascii_lowercase());
    let original_amount_minor = order.payment_amount_minor.or_else(|| {
        order
            .paykit_observation
            .as_ref()
            .and_then(|v| v.get("observed_units"))
            .and_then(Value::as_i64)
    });
    let already_resolved_txids = collect_resolved_alternate_txids_for_prior(&prior);
    let dismissed_unconfirmed_txids =
        collect_dismissed_unconfirmed_alternate_txids_for_prior(&prior);
    if already_resolved_txids
        .iter()
        .any(|tx| tx.eq_ignore_ascii_case(&alternate_txid))
    {
        // Operator already permanently refunded this alternate transfer (either
        // on this row or in an earlier cycle); never reopen or flicker it back
        // into another open review.
        return Ok(false);
    }
    let explicitly_unconfirmed_now = !usdt.included() && !usdt.finalized && usdt.confirmations == 0;
    if explicitly_unconfirmed_now
        && dismissed_unconfirmed_txids
            .iter()
            .any(|tx| tx.eq_ignore_ascii_case(&alternate_txid))
    {
        // This alternate was dismissed while zero-confirmation and is STILL
        // explicitly unconfirmed: suppress duplicate zero-conf reopen spam.
        // If it later confirms (`included() || finalized`), it falls through
        // and reopens as a mandatory-refund review.
        return Ok(false);
    }
    // Since we are actively recording `alternate_txid` (e.g. a previously
    // dismissed zero-conf transfer that has now entered a block), remove it
    // from the dismissed-unconfirmed set while preserving other entries.
    let remaining_dismissed_unconfirmed: Vec<String> = dismissed_unconfirmed_txids
        .iter()
        .filter(|tx| !tx.eq_ignore_ascii_case(&alternate_txid))
        .cloned()
        .collect();
    let existing_alternate_refunds = prior
        .observation
        .as_ref()
        .map(crate::paykit_attempts::collect_alternate_refunds)
        .filter(|m| !m.is_empty())
        .map(Value::Object);
    let build_details = |alternates: Vec<Value>| {
        let mut doc = serde_json::json!({
            "status": "usdt_different_transfer",
            "paid_asset": order.payment_asset,
            "payment_finality": order.payment_finality,
            "original_txid": original_txid,
            "original_amount_minor": original_amount_minor,
            "alternate_txid": alternate_txid,
            "alternate_amount_minor": usdt.observed_units,
            "alternate_finalized": usdt.finalized,
            "alternate_included": usdt.included(),
            "alternate_status": alternate_transfer_status(usdt),
            "alternate_amount_matched": usdt.amount_matched,
            "alternate_paid_on_time": usdt.paid_on_time,
            "late_settlement": !usdt.paid_on_time,
            "alternate_confirmations": usdt.confirmations,
            "alternate_transfers": alternates,
            "observed_at": now,
        });
        if !already_resolved_txids.is_empty() {
            doc["refunded_alternate_txids"] = serde_json::json!(already_resolved_txids);
            doc["resolved_alternate_txids"] = serde_json::json!(already_resolved_txids);
        }
        if let Some(ref alt_refunds) = existing_alternate_refunds {
            doc["alternate_refunds"] = alt_refunds.clone();
        }
        if !remaining_dismissed_unconfirmed.is_empty() {
            doc["dismissed_unconfirmed_alternate_txids"] =
                serde_json::json!(remaining_dismissed_unconfirmed);
        }
        doc
    };

    match prior.state.as_str() {
        "needs_review"
            if prior.review_reason.as_deref() == Some("upstream_inconsistent")
                && prior.observation_status.as_deref() == Some("usdt_different_transfer") =>
        {
            let prev_entries = prior
                .observation
                .as_ref()
                .map(extract_alternate_transfers)
                .unwrap_or_default();
            let (merged, changed) =
                merge_alternate_transfers(prev_entries, &alternate_txid, usdt, now);
            if !changed {
                return Ok(false);
            }
            let mut details = build_details(merged);
            if let Some(obs) = prior.observation.as_ref() {
                if let Some(stale) = obs.get("usdt_finality_stale") {
                    details["usdt_finality_stale"] = stale.clone();
                }
                if let Some(pr) = obs.get("prior_resolution") {
                    details["prior_resolution"] = pr.clone();
                }
            }
            let updated = sqlx::query(
                "UPDATE paykit_superseded_attempts SET observation = $3 \
                 WHERE order_id = $1 AND invoice_id = $2 AND state = 'needs_review' \
                   AND review_reason = 'upstream_inconsistent' \
                   AND observation->>'status' = 'usdt_different_transfer'",
            )
            .bind(order.id)
            .bind(invoice_id)
            .bind(&details)
            .execute(&mut **tx)
            .await?;
            Ok(updated.rows_affected() == 1)
        }
        "needs_review" if prior.review_reason.as_deref() == Some("payment_settled") => {
            // Preserve the open mandatory-refund second-rail review without
            // overwriting its review_reason; merge into nested
            // `usdt_different_transfer.alternate_transfers` so multiple distinct
            // alternates are all retained for operator review.
            let prev_entries = prior
                .observation
                .as_ref()
                .and_then(|obs| obs.get("usdt_different_transfer"))
                .map(extract_alternate_transfers)
                .unwrap_or_default();
            let (merged, changed) =
                merge_alternate_transfers(prev_entries, &alternate_txid, usdt, now);
            if !changed {
                return Ok(false);
            }
            let details = build_details(merged);
            let annotated = sqlx::query(
                "UPDATE paykit_superseded_attempts \
                 SET observation = jsonb_set( \
                     COALESCE(observation, '{}'::jsonb), \
                     '{usdt_different_transfer}', \
                     $3, \
                     true \
                 ) \
                 WHERE order_id = $1 AND invoice_id = $2 \
                   AND state = 'needs_review' AND review_reason = 'payment_settled'",
            )
            .bind(order.id)
            .bind(invoice_id)
            .bind(&details)
            .execute(&mut **tx)
            .await?;
            Ok(annotated.rows_affected() == 1)
        }
        "needs_review"
            if prior.review_reason.as_deref() == Some("detected_unconfirmed")
                && matches!(
                    prior.observation_status.as_deref(),
                    Some("usdt_finality_pending" | "usdt_finality_reverted")
                ) =>
        {
            let prev_entries = prior
                .observation
                .as_ref()
                .and_then(|obs| {
                    obs.get("prior_usdt_different_transfer")
                        .or_else(|| obs.get("usdt_different_transfer"))
                        .and_then(|v| {
                            crate::paykit_attempts::filter_unresolved_alternate_diff(
                                v,
                                &already_resolved_txids,
                                &remaining_dismissed_unconfirmed,
                            )
                        })
                })
                .map(|v| extract_alternate_transfers(&v))
                .unwrap_or_default();
            let (merged, _) = merge_alternate_transfers(prev_entries, &alternate_txid, usdt, now);
            let mut details = build_details(merged);
            if let Some(obs) = prior.observation.as_ref() {
                details["usdt_finality_stale"] = obs.clone();
                if let Some(pr) = obs.get("prior_resolution") {
                    details["prior_resolution"] = pr.clone();
                }
            }
            let upgraded = sqlx::query(
                "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
                 review_reason = 'upstream_inconsistent', observation = $3, closed_at = $4 \
                 WHERE order_id = $1 AND invoice_id = $2 AND state = 'needs_review' \
                   AND review_reason = 'detected_unconfirmed' \
                   AND observation->>'status' IN ('usdt_finality_pending', 'usdt_finality_reverted')",
            )
            .bind(order.id)
            .bind(invoice_id)
            .bind(&details)
            .bind(now)
            .execute(&mut **tx)
            .await?;
            Ok(upgraded.rows_affected() == 1)
        }
        "watching" | "resolved" | "late_money" | "closed_unpaid" => {
            // If reopening a resolved row that still carried unresolved
            // alternates -- whether a legacy top-level multi-alternate
            // `usdt_different_transfer` row without explicit per-transfer
            // coverage OR a resolved `payment_settled` / `detected_unconfirmed`
            // row with nested alternates -- seed every unrefunded, non-dismissed
            // sibling before merging this observation so no sibling is dropped.
            let seed_entries = if prior.state == "resolved" {
                let is_top_level_diff = prior.review_reason.as_deref()
                    == Some("upstream_inconsistent")
                    && prior.observation_status.as_deref() == Some("usdt_different_transfer");
                let mut entries: Vec<Value> = Vec::new();
                if let Some(obs) = prior.observation.as_ref() {
                    let mut sources: Vec<&Value> = Vec::new();
                    if is_top_level_diff {
                        sources.push(obs);
                    }
                    if let Some(nested) = obs
                        .get("prior_usdt_different_transfer")
                        .or_else(|| obs.get("usdt_different_transfer"))
                    {
                        sources.push(nested);
                    }
                    for src in sources {
                        if let Some(filtered) =
                            crate::paykit_attempts::filter_unresolved_alternate_diff(
                                src,
                                &already_resolved_txids,
                                &remaining_dismissed_unconfirmed,
                            )
                        {
                            for entry in extract_alternate_transfers(&filtered) {
                                let dup =
                                    entry.get("txid").and_then(Value::as_str).is_some_and(|tx| {
                                        entries.iter().any(|e| {
                                            e.get("txid")
                                                .and_then(Value::as_str)
                                                .is_some_and(|seen| seen.eq_ignore_ascii_case(tx))
                                        })
                                    });
                                if !dup {
                                    entries.push(entry);
                                }
                            }
                        }
                    }
                }
                entries
            } else {
                Vec::new()
            };
            let (merged, _) = merge_alternate_transfers(seed_entries, &alternate_txid, usdt, now);
            let mut details = build_details(merged);
            if matches!(prior.state.as_str(), "late_money" | "closed_unpaid") {
                details["prior_attempt"] = serde_json::json!({
                    "state": prior.state,
                    "closed_at": prior.closed_at,
                    "observation": prior.observation,
                });
            }
            if let Some(prior_json) =
                archive_prior_resolution(tx, order.id, invoice_id, &prior).await?
            {
                details["prior_resolution"] = prior_json;
            }
            let held = sqlx::query(
                "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
                 review_reason = 'upstream_inconsistent', observation = $3, closed_at = $4, \
                 resolution_outcome = NULL, resolution_note = NULL, \
                 resolved_by = NULL, resolved_at = NULL \
                 WHERE order_id = $1 AND invoice_id = $2 \
                   AND state IN ('watching', 'resolved', 'late_money', 'closed_unpaid')",
            )
            .bind(order.id)
            .bind(invoice_id)
            .bind(&details)
            .bind(now)
            .execute(&mut **tx)
            .await?;
            Ok(held.rows_affected() == 1)
        }
        _ => Ok(false),
    }
}

/// Holds money seen on the rail that did not pay an order for an operator.
/// The order and its payment are untouched. Once per order. If an earlier USDT
/// finality or different-transfer review row on `(order_id, invoice_id)` was
/// already resolved, its operator decision and note are preserved durably in
/// `paykit_attempt_resolutions` and embedded in `observation.prior_resolution`
/// before reopening the row for second-rail review.
async fn flag_second_rail(
    tx: &mut Transaction<'_, Postgres>,
    order: &crate::model::OrderRow,
    observation: &crate::payments::PaykitObservation,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let first = sqlx::query(
        "UPDATE orders SET paykit_second_rail_at = $2, updated_at = $2 \
         WHERE id = $1 AND paykit_second_rail_at IS NULL",
    )
    .bind(order.id)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    if first.rows_affected() != 1 {
        return Ok(false);
    }
    crate::paykit_attempts::record_released_attempt(tx, order.id, now).await?;
    let mut details = serde_json::json!({
        "status": "second_rail",
        "paid_asset": order.payment_asset,
        "observed_at": now,
        "observation": observation,
    });
    if let Some(invoice_id) = order.paykit_invoice_id {
        let already_resolved_second_rail: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM paykit_attempt_resolutions \
                 WHERE order_id = $1 AND invoice_id = $2 \
                   AND review_reason = 'payment_settled' \
             )",
        )
        .bind(order.id)
        .bind(invoice_id)
        .fetch_one(&mut **tx)
        .await?;
        if already_resolved_second_rail {
            return Ok(false);
        }
        let existing: Option<PriorAttemptResolutionRow> = sqlx::query_as(
            "SELECT state, review_reason, observation->>'status' AS observation_status, \
                    observation, closed_at, resolution_outcome, resolution_note, \
                    resolved_by, resolved_at \
             FROM paykit_superseded_attempts \
             WHERE order_id = $1 AND invoice_id = $2 FOR UPDATE",
        )
        .bind(order.id)
        .bind(invoice_id)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(prior) = existing {
            let carried_resolved_alts = collect_resolved_alternate_txids_for_prior(&prior);
            let carried_dismissed_alts =
                collect_dismissed_unconfirmed_alternate_txids_for_prior(&prior);
            let carried_alt_refunds = prior
                .observation
                .as_ref()
                .map(crate::paykit_attempts::collect_alternate_refunds)
                .unwrap_or_default();
            if !carried_alt_refunds.is_empty() {
                details["alternate_refunds"] = Value::Object(carried_alt_refunds);
            }
            if !carried_resolved_alts.is_empty() {
                details["refunded_alternate_txids"] = serde_json::json!(carried_resolved_alts);
                details["resolved_alternate_txids"] = serde_json::json!(carried_resolved_alts);
            }
            if !carried_dismissed_alts.is_empty() {
                details["dismissed_unconfirmed_alternate_txids"] =
                    serde_json::json!(carried_dismissed_alts);
            }
            let is_usdt_finality_row = prior.review_reason.as_deref()
                == Some("detected_unconfirmed")
                && matches!(
                    prior.observation_status.as_deref(),
                    Some("usdt_finality_pending" | "usdt_finality_reverted")
                );
            let is_usdt_diff_row = prior.review_reason.as_deref() == Some("upstream_inconsistent")
                && prior.observation_status.as_deref() == Some("usdt_different_transfer");
            if prior.state == "resolved" && (is_usdt_finality_row || is_usdt_diff_row) {
                if let Some(prior_json) =
                    archive_prior_resolution(tx, order.id, invoice_id, &prior).await?
                {
                    details["prior_resolution"] = prior_json;
                }
                if is_usdt_diff_row {
                    if let Some(filtered) = prior.observation.as_ref().and_then(|obs| {
                        crate::paykit_attempts::filter_unresolved_alternate_diff(
                            obs,
                            &carried_resolved_alts,
                            &carried_dismissed_alts,
                        )
                    }) {
                        details["usdt_different_transfer"] = filtered;
                    }
                }
            } else if prior.state == "needs_review" && is_usdt_diff_row {
                if let Some(filtered) = prior.observation.as_ref().and_then(|obs| {
                    crate::paykit_attempts::filter_unresolved_alternate_diff(
                        obs,
                        &carried_resolved_alts,
                        &carried_dismissed_alts,
                    )
                }) {
                    details["usdt_different_transfer"] = filtered;
                }
            } else if prior.state == "needs_review" && is_usdt_finality_row {
                if let Some(filtered) = prior.observation.as_ref().and_then(|obs| {
                    obs.get("prior_usdt_different_transfer")
                        .or_else(|| obs.get("usdt_different_transfer"))
                        .and_then(|v| {
                            crate::paykit_attempts::filter_unresolved_alternate_diff(
                                v,
                                &carried_resolved_alts,
                                &carried_dismissed_alts,
                            )
                        })
                }) {
                    details["usdt_different_transfer"] = filtered;
                }
            } else if matches!(prior.state.as_str(), "late_money" | "closed_unpaid") {
                details["prior_attempt"] = serde_json::json!({
                    "state": prior.state,
                    "closed_at": prior.closed_at,
                    "observation": prior.observation,
                });
            }
        }
    }
    let updated = sqlx::query(
        "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
         review_reason = 'payment_settled', observation = $3, closed_at = $4, \
         resolution_outcome = NULL, resolution_note = NULL, \
         resolved_by = NULL, resolved_at = NULL \
         WHERE order_id = $1 AND invoice_id = $2 \
           AND (state IN ('watching', 'late_money', 'closed_unpaid') \
                OR (state IN ('needs_review', 'resolved') \
                    AND ((review_reason = 'detected_unconfirmed' \
                          AND observation->>'status' IN ('usdt_finality_pending', 'usdt_finality_reverted')) \
                         OR (review_reason = 'upstream_inconsistent' \
                             AND observation->>'status' = 'usdt_different_transfer'))))",
    )
    .bind(order.id)
    .bind(order.paykit_invoice_id)
    .bind(&details)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        tracing::error!(
            order_id = %order.id,
            invoice_id = ?order.paykit_invoice_id,
            paid_asset = ?order.payment_asset,
            other_rail = ?observation.asset,
            code = "paykit_second_rail_review_row_not_updated",
            "ALERT second-rail money arrived after settlement but no paykit_superseded_attempts \
             review row could be transitioned to needs_review"
        );
    } else {
        tracing::error!(
            order_id = %order.id,
            paid_asset = ?order.payment_asset,
            other_rail = ?observation.asset,
            code = "paykit_second_rail_paid_after_settlement",
            "ALERT money confirmed on the rail that did not pay a settled order; held for review"
        );
    }
    Ok(true)
}

/// Records whether the polled request reached the buyer's wallet, for the
/// attempt the claim polled (a re-bind since then is left alone). A final
/// state (`delivered`, `failed`) is never moved back to `pending`.
async fn record_paykit_delivery(
    pool: &PgPool,
    row: &ClaimedPaykitOrder,
    delivery: crate::payments::PaykitDeliveryState,
) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE orders SET paykit_delivery_state = $3 \
         WHERE id = $1 AND paykit_request_reference = $2 \
         AND paykit_delivery_state IS DISTINCT FROM $3 \
         AND (paykit_delivery_state IS NULL OR paykit_delivery_state = 'pending')",
    )
    .bind(row.id)
    .bind(&row.paykit_request_reference)
    .bind(delivery.as_str())
    .execute(pool)
    .await?;
    Ok(())
}

/// One paykit verification pass: claims due bitcoin orders, polls the
/// paykit-server status for each, and applies the outcome. Returns the
/// number of payments advanced (confirmed or manual review). A per-item
/// failure is logged with the order identity and the pass CONTINUES with
/// the rest of the claimed batch — one bad row is never head-of-line for
/// the others.
pub async fn verify_due_paykit_payments(
    state: &AppState,
    source: &dyn PaykitStatusSource,
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    if let Err(error) = escalate_stale_usdt_finality(&state.pool, now).await {
        tracing::error!(error = %error, "USDT finality escalation pass failed");
    }
    let claimed =
        claim_due_paykit_orders(&state.pool, now, state.config.paykit_poll_seconds).await?;
    let outcomes = crate::run_bounded(&claimed, WORKER_HTTP_CONCURRENCY, |row| async move {
        match Box::pin(apply_paykit_status_outcome(state, source, row, now)).await {
            Ok(true) => 1u64,
            Ok(false) => 0u64,
            Err(error) => {
                tracing::error!(
                    order_id = %row.id,
                    payment_id = %row.payment_id,
                    error = %error,
                    "paykit verification failed for a claimed order; continuing the batch"
                );
                0u64
            }
        }
    })
    .await;
    let mut applied: u64 = outcomes.into_iter().sum();
    if let Err(error) = Box::pin(escalate_stale_detected_expired_orders(&state.pool, now)).await {
        tracing::error!(
            error = %error,
            "expired detected paykit escalation pass failed"
        );
    }
    match Box::pin(crate::paykit_attempts::verify_due_released_attempts(
        state, source, now,
    ))
    .await
    {
        Ok(routed) => applied += routed,
        Err(error) => tracing::error!(
            error = %error,
            "released paykit attempt verification pass failed"
        ),
    }
    Ok(applied)
}

/// Expires pending orders whose armed inventory-hold window has elapsed on
/// server time ("only a payment locks an item"): the hold releases
/// (`reserved → available`, crediting a stamped drop first under the shared
/// lock order), the payment moves to `expired` (the machine's
/// `payment_window` edge from `awaiting_entitlement`), and the order is
/// cancelled with the stored reason "payment window elapsed" — post-expiry
/// the buyer simply checks out again. A held order with `hold_expires_at`
/// NULL (pre-#50 rows the 0012 backfill missed) is already elapsed.
///
/// This is a marketplace policy transition, independent of upstream state; a
/// Locks correlation keeps polling (bounded by the Lock Server's own task
/// ageing), so a completion verified later still surfaces as
/// `manual_review`. Payments already under `manual_review` are deliberately
/// NOT swept: a human decides those — their money may be real, so their
/// hold is never auto-released. The one exception is a Locks payment parked
/// because its completed task could not be verified against the prepared
/// payment ([`SWEEPABLE_PAYMENT`]): nothing ties that money to this order,
/// so its order is cancelled and its stock released at the window, while
/// the payment stays in `manual_review`. A sandbox payment the buyer drove to
/// `detected` has no `detected → expired` edge; its lapsed order still
/// cancels and restocks, and the payment record stays untouched exactly as
/// buyer cancellation leaves it. Confirmed orders are `paid` and never
/// match the sweep.
pub async fn expire_due_payment_windows(
    state: &AppState,
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    let pool = &state.pool;
    let mut tx = pool.begin().await?;
    // A `preparing` bitcoin order is excluded here: its expiry must first
    // settle the prepared invoice with paykit (§B.11.2 hold-expiry rule,
    // the coordinator-decided cell), handled per order below. An order in
    // `awaiting_seller_confirmation` is likewise excluded: its hold was
    // extended to the 24-hour seller-confirmation window at entry, and the
    // seller-window reaper (which routes the payment to `manual_review`
    // with the hold PRESERVED) owns it — the buyer demonstrably paid on
    // chain, so the ordinary sweep must never release that stock.
    // Discovery locks only the payment rows; each order is locked after
    // its payment (see `lock_sweep_order`).
    let due: Vec<(Uuid, Uuid, String, String)> = sqlx::query_as(&format!(
        "SELECT o.id, p.id, p.state, o.buyer_pubky \
         FROM orders o JOIN payments p ON p.order_id = o.id \
         WHERE {HELD_DUE_ORDER} AND {SWEEPABLE_PAYMENT} \
         ORDER BY o.hold_expires_at NULLS FIRST FOR UPDATE OF p SKIP LOCKED"
    ))
    .bind(now)
    .fetch_all(&mut *tx)
    .await?;

    let mut expired = 0u64;
    for (order_id, payment_id, payment_state, buyer_pubky) in due {
        if !lock_sweep_order(&mut tx, HELD_DUE_ORDER, order_id, now).await? {
            continue;
        }
        expire_held_order(
            &mut tx,
            order_id,
            payment_id,
            &payment_state,
            &buyer_pubky,
            now,
        )
        .await?;
        expired += 1;
    }
    tx.commit().await?;

    // §B.11.2 hold-expiry rule for `preparing` orders (coordinator
    // decision; design §B.11.2 leaves this cell undefined — W9.3
    // reconcile): the prepared invoice is settled with paykit BEFORE the
    // ordinary expiry effects run, each order in its own transaction so no
    // HTTP call rides the batch transaction.
    let preparing: Vec<(Uuid,)> = sqlx::query_as(
        "SELECT o.id FROM orders o JOIN payments p ON p.order_id = o.id \
         WHERE o.state = 'pending_payment' AND o.stock_held \
         AND (o.hold_expires_at IS NULL OR o.hold_expires_at <= $1) \
         AND p.state = 'awaiting_entitlement' AND o.paykit_activation_state = 'preparing' \
         ORDER BY o.hold_expires_at NULLS FIRST",
    )
    .bind(now)
    .fetch_all(pool)
    .await?;
    for (order_id,) in preparing {
        match expire_preparing_order(state, order_id, now).await {
            Ok(true) => expired += 1,
            Ok(false) => {}
            Err(error) => {
                tracing::error!(
                    order_id = %order_id,
                    error = %error,
                    "preparing-order hold expiry failed; continuing the batch"
                );
            }
        }
    }
    let lapsed_auction = expire_lapsed_auction_orders(state, now).await?;
    let idle = expire_idle_unbound_checkouts(state, now).await?;
    Ok(expired + lapsed_auction + idle)
}

/// Cancels an auction winner's unpaid order once its winning reservation has
/// lapsed. An auction order never takes a bind hold (`stock_held` stays
/// false), so the held-window sweep above cannot match it, and the
/// reservation sweep only returns the unit: without this step the order and
/// its awaiting payment stayed open indefinitely after the hold ended. The
/// reservation sweep already released the stock, so the expiry effects here
/// skip the release; a paid order, an order awaiting seller confirmation,
/// and a payment under manual review never match (their reservation is
/// preserved or converted, never `expired`), except a Locks payment parked
/// because its completion could not be verified ([`SWEEPABLE_PAYMENT`]),
/// whose order is cancelled like an unpaid one while the payment stays in
/// `manual_review`.
async fn expire_lapsed_auction_orders(state: &AppState, now: DateTime<Utc>) -> anyhow::Result<u64> {
    let mut tx = state.pool.begin().await?;
    let due: Vec<(Uuid, Uuid, String, String)> = sqlx::query_as(&format!(
        "SELECT o.id, p.id, p.state, o.buyer_pubky \
         FROM orders o JOIN payments p ON p.order_id = o.id \
         WHERE {LAPSED_AUCTION_ORDER} AND {SWEEPABLE_PAYMENT} \
         ORDER BY o.created_at FOR UPDATE OF p SKIP LOCKED"
    ))
    .bind(now)
    .fetch_all(&mut *tx)
    .await?;

    let mut expired = 0u64;
    for (order_id, payment_id, payment_state, buyer_pubky) in due {
        if !lock_sweep_order(&mut tx, LAPSED_AUCTION_ORDER, order_id, now).await? {
            continue;
        }
        expire_held_order(
            &mut tx,
            order_id,
            payment_id,
            &payment_state,
            &buyer_pubky,
            now,
        )
        .await?;
        expired += 1;
    }
    tx.commit().await?;
    Ok(expired)
}

/// The shared expiry effects for one due order, inside the caller's
/// transaction: the hold releases (`reserved → available`, crediting a
/// stamped drop first under the shared lock order), an
/// `awaiting_entitlement` payment moves to `expired`, and the order is
/// cancelled with the stored reason "payment window elapsed".
async fn expire_held_order(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    payment_id: Uuid,
    payment_state: &str,
    buyer_pubky: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let Some(order) = fetch_order_for_update(tx, order_id).await? else {
        return Ok(());
    };
    // A Locks-correlated payment's expiry keeps its reconciliation
    // trail: the correlation id is the traceable command id and the
    // observation history records the window elapsing.
    let correlation: Option<(Uuid,)> =
        sqlx::query_as("SELECT id FROM payment_locks_correlations WHERE order_id = $1")
            .bind(order_id)
            .fetch_optional(&mut **tx)
            .await?;
    let command_id = correlation
        .map(|(id,)| id)
        .unwrap_or_else(uuid::Uuid::new_v4);

    if payment_state == "awaiting_entitlement" {
        let (revision,): (i64,) = sqlx::query_as(
            "UPDATE payments SET state = 'expired', revision = revision + 1, \
             updated_at = $2 WHERE id = $1 RETURNING revision",
        )
        .bind(payment_id)
        .bind(now)
        .fetch_one(&mut **tx)
        .await?;
        crate::executor::insert_event(
            tx,
            command_id,
            &ids::payment_aggregate_id(payment_id),
            revision,
            buyer_pubky,
            "payment.expired",
            now,
        )
        .await?;
        if let Some((correlation_id,)) = correlation {
            insert_observation(tx, correlation_id, "window_elapsed", "payment_expired", now)
                .await?;
        }
    }

    // A drop-stamped hold credits its drop first (drop lock before the
    // listing lock, the shared order): while live the unit restocks and
    // the buyer's per-drop cap frees; an ended drop keeps honest books
    // but nothing reopens. An auction order's reservation sweep already
    // credited its drop, so the order sweep never credits it again.
    if let (Some(drop_aggregate_id), None) = (&order.drop_aggregate_id, &order.auction_aggregate_id)
    {
        let units: i64 = order
            .lines
            .as_array()
            .expect("order lines are an array")
            .iter()
            .map(|line| {
                line["quantity"]
                    .as_i64()
                    .expect("order line carries its quantity")
            })
            .sum();
        if !crate::handlers::drops::credit_drop_release(
            tx,
            drop_aggregate_id,
            &order.buyer_pubky,
            units,
            now,
        )
        .await?
        {
            if order.hold_expires_at.is_none() {
                tracing::warn!(
                    order_id = %order_id,
                    drop_aggregate_id = %drop_aggregate_id,
                    "legacy null-expiry hold: drop units unaccounted; still expiring"
                );
            } else {
                anyhow::bail!("expired order {order_id} could not credit drop {drop_aggregate_id}");
            }
        }
    }
    // An auction order's hold is its winning reservation, which the
    // reservation sweep already returned: releasing again would double-credit.
    if order.auction_aggregate_id.is_none() {
        if let Err(failure) = crate::handlers::holds::release_lines(
            tx,
            &order,
            crate::handlers::holds::HeldQuantity::Reserved,
            now,
        )
        .await?
        {
            if order.hold_expires_at.is_none() {
                tracing::warn!(
                    order_id = %order_id,
                    error = ?failure,
                    "legacy null-expiry hold: listing unaccounted; still expiring"
                );
            } else {
                anyhow::bail!("expired order {order_id} could not release its hold: {failure:?}");
            }
        }
    }

    debug_assert!(marketplace_domain::state_machines::can_transition(
        &marketplace_domain::state_machines::order_machine(),
        "pending_payment",
        "cancelled"
    ));
    let (order_revision,): (i64,) = sqlx::query_as(
        "UPDATE orders SET state = 'cancelled', revision = revision + 1, \
         cancellation_reason = 'payment window elapsed', stock_held = false, \
         hold_expires_at = NULL, updated_at = $2 WHERE id = $1 RETURNING revision",
    )
    .bind(order_id)
    .bind(now)
    .fetch_one(&mut **tx)
    .await?;
    crate::executor::insert_event(
        tx,
        command_id,
        &ids::order_aggregate_id(order_id),
        order_revision,
        buyer_pubky,
        "order.cancelled",
        now,
    )
    .await?;

    tracing::info!(
        order_id = %order_id,
        payment_id = %payment_id,
        "expired hold window: released stock, expired payment, cancelled order"
    );
    Ok(())
}

/// An upstream order's hold once its request is active, given its deadline
/// as `$3`: the deadline plus `UPSTREAM_HOLD_CLOCK_SKEW_SECONDS`, never
/// later than the bind hold. An auction order keeps its reservation hold.
const UPSTREAM_ACTIVATED_HOLD: &str = "CASE WHEN auction_aggregate_id IS NULL \
     THEN LEAST(hold_expires_at, $3 + INTERVAL '60 seconds') ELSE hold_expires_at END";

/// Marks a pending Paykit order `detected`; `$1` is the order, `$2` now. A
/// held upstream order gets its bind hold back (latest prepare expiry +
/// payment window + skew margin): Bitcoin is on time by first sighting, so a
/// payment seen before the request's deadline may still confirm after it.
const MARK_PAYKIT_DETECTED: &str = "UPDATE orders SET paykit_request_state = 'detected', \
     hold_expires_at = CASE WHEN paykit_api = 'upstream' AND auction_aggregate_id IS NULL \
         AND state = 'pending_payment' AND stock_held \
         THEN GREATEST(hold_expires_at, paykit_prepare_expires_at \
             + make_interval(secs => paykit_payment_window_seconds + 60)) \
         ELSE hold_expires_at END, \
     updated_at = $2 \
     WHERE id = $1 AND paykit_invoice_id = $3 AND paykit_request_state = 'pending' \
       AND payment_method IN ('paykit', 'bitcoin') \
       AND paykit_last_checked_at IS NOT DISTINCT FROM $4 \
       AND paykit_last_check_completed_at IS NOT DISTINCT FROM $5";

/// The payment half of the window sweeps: a payment the window may still
/// expire, or a Locks payment parked by [`park_unverified_completion`]. A
/// parked payment's money is not verified for this order, so its hold ends
/// with the window exactly as a refused one does; the payment itself stays
/// in `manual_review` (`expire_held_order` moves only `awaiting_entitlement`).
/// Every other `manual_review` payment keeps its hold for a human.
const SWEEPABLE_PAYMENT: &str = "(p.state IN ('awaiting_entitlement', 'detected', 'expired') \
     OR (p.state = 'manual_review' AND p.adapter = 'locks' AND EXISTS ( \
         SELECT 1 FROM payment_locks_correlations c WHERE c.payment_id = p.id \
         AND c.verification_state = 'upstream_failed' \
         AND c.last_observed_status IN ('binding_missing', 'binding_unverifiable', \
             'binding_malformed', 'binding_unopenable'))))";

/// The order half of the held-window expiry predicate; `$1` is `now`.
const HELD_DUE_ORDER: &str = "o.state = 'pending_payment' AND o.stock_held \
     AND (o.hold_expires_at IS NULL OR o.hold_expires_at <= $1) \
     AND o.paykit_activation_state IS DISTINCT FROM 'preparing' \
     AND o.paykit_request_state IS DISTINCT FROM 'awaiting_seller_confirmation'";

/// The order half of the lapsed auction-winner predicate; `$1` is `now`. The
/// order's own winning reservation (`events.command_id` on `order.created`)
/// must be `expired` (swept), and the order must not be mid-activation or
/// waiting on its seller.
const LAPSED_AUCTION_ORDER: &str = "o.state = 'pending_payment' \
     AND o.auction_aggregate_id IS NOT NULL \
     AND o.paykit_activation_state IS DISTINCT FROM 'preparing' \
     AND o.paykit_request_state IS DISTINCT FROM 'awaiting_seller_confirmation' \
     AND EXISTS (SELECT 1 FROM events e \
         JOIN reservations r ON r.id = e.command_id \
         WHERE e.aggregate_id = 'order:' || o.id::text \
         AND e.revision = 1 AND e.kind = 'order.created' \
         AND r.listing_aggregate_id = o.auction_aggregate_id \
         AND r.buyer_pubky = o.buyer_pubky \
         AND r.status = 'expired' AND r.expires_at <= $1)";

/// The order half of the idle unbound-checkout predicate; `$1` is the
/// creation cutoff.
const IDLE_UNBOUND_ORDER: &str = "o.state = 'pending_payment' AND NOT o.stock_held \
     AND o.payment_method IS NULL AND o.auction_aggregate_id IS NULL \
     AND o.drop_aggregate_id IS NULL AND o.created_at <= $1";

/// Locks one sweep candidate's order after the discovery statement locked
/// its payment, re-checking the order half of the predicate that statement
/// read without locking the order. `false` skips the candidate this tick:
/// the order no longer matches, or another transaction holds it. A joined
/// `FOR UPDATE OF o, p` would lock the order row first and keep it even
/// when the payment is skipped, inverting the payment-then-order order.
async fn lock_sweep_order(
    tx: &mut Transaction<'_, Postgres>,
    predicate: &str,
    order_id: Uuid,
    bound: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let locked: Option<(Uuid,)> = sqlx::query_as(&format!(
        "SELECT o.id FROM orders o WHERE {predicate} AND o.id = $2 \
         FOR UPDATE OF o SKIP LOCKED"
    ))
    .bind(bound)
    .bind(order_id)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(locked.is_some())
}

/// Cancels leftover unbound checkouts (`pending_payment`, no hold, no
/// payment method, not auction/drop) after `CHECKOUT_HOLD_WINDOW_SECONDS`.
/// No inventory moves: ordinary create never reserved a unit. Bound
/// invoices are excluded — TTL is their only safety net.
async fn expire_idle_unbound_checkouts(
    state: &AppState,
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    let cutoff = now - chrono::Duration::seconds(state.config.checkout_hold_window_seconds);
    let mut tx = state.pool.begin().await?;
    // Payment first, then each order (see `lock_sweep_order`).
    let due: Vec<(Uuid, Uuid, String)> = sqlx::query_as(&format!(
        "SELECT o.id, p.id, o.buyer_pubky \
         FROM orders o JOIN payments p ON p.order_id = o.id \
         WHERE {IDLE_UNBOUND_ORDER} \
         AND p.state = 'awaiting_entitlement' \
         ORDER BY o.created_at FOR UPDATE OF p SKIP LOCKED"
    ))
    .bind(cutoff)
    .fetch_all(&mut *tx)
    .await?;

    let mut cancelled = 0u64;
    for (order_id, payment_id, buyer_pubky) in due {
        if !lock_sweep_order(&mut tx, IDLE_UNBOUND_ORDER, order_id, cutoff).await? {
            continue;
        }
        let command_id = Uuid::new_v4();
        let (payment_revision,): (i64,) = sqlx::query_as(
            "UPDATE payments SET state = 'expired', revision = revision + 1, \
             updated_at = $2 WHERE id = $1 RETURNING revision",
        )
        .bind(payment_id)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;
        crate::executor::insert_event(
            &mut tx,
            command_id,
            &ids::payment_aggregate_id(payment_id),
            payment_revision,
            &buyer_pubky,
            "payment.expired",
            now,
        )
        .await?;
        debug_assert!(marketplace_domain::state_machines::can_transition(
            &marketplace_domain::state_machines::order_machine(),
            "pending_payment",
            "cancelled"
        ));
        let (order_revision,): (i64,) = sqlx::query_as(
            "UPDATE orders SET state = 'cancelled', revision = revision + 1, \
             cancellation_reason = 'checkout idle elapsed', stock_held = false, \
             hold_expires_at = NULL, updated_at = $2 WHERE id = $1 RETURNING revision",
        )
        .bind(order_id)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;
        crate::executor::insert_event(
            &mut tx,
            command_id,
            &ids::order_aggregate_id(order_id),
            order_revision,
            &buyer_pubky,
            "order.cancelled",
            now,
        )
        .await?;
        tracing::info!(
            order_id = %order_id,
            payment_id = %payment_id,
            "expired unbound checkout idle: cancelled leftover with no hold"
        );
        cancelled += 1;
    }
    tx.commit().await?;
    Ok(cancelled)
}

/// How long past the hold deadline a `preparing` order may wait for an
/// unreachable paykit before the marketplace voids locally and defers the
/// void to a `paykit.void` outbox row.
const PREPARING_VOID_GRACE_SECONDS: i64 = 30 * 60;

/// §B.11.2's hold-expiry cell for a `preparing` bitcoin order (coordinator
/// decision; design §B.11.2 leaves this cell undefined — W9.3 reconcile):
/// the prepared invoice is voided at its persisted endpoint BEFORE the
/// ordinary expiry effects run. Returns true when the order expired.
///
/// - `200` / `prepare_expired` / `unknown_invoice`: the prepare is gone —
///   `voided`, the activate row stamped, ordinary expiry effects, and the
///   `payment.bitcoin_prepare_voided` intent, in one transaction.
/// - `invoice_finalized`: paykit already activated the invoice (a lost
///   2xx) — mark `active` + `paykit_request_state='pending'` and let the
///   ordinary expiry for a pending bitcoin order run next tick (paykit's
///   `expires_at` equals the hold deadline, so the invoice expires too).
/// - unreachable: the activate row's lease is released for the next tick;
///   past `hold_expires_at + 30 min` the marketplace voids locally and
///   defers the remote void to a `paykit.void` outbox row (alert
///   `paykit_unreachable_at_void`).
async fn expire_preparing_order(
    state: &AppState,
    order_id: Uuid,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let pool = &state.pool;
    // Take the activate row's lease first: a delivery in flight settles the
    // invoice itself, so this order is skipped this tick.
    let leased: Option<(i64,)> = sqlx::query_as(
        "UPDATE outbox SET lease_until = $2 WHERE id = (\
             SELECT id FROM outbox WHERE kind = 'paykit.activate' \
             AND payload->>'order_id' = $3 AND delivered_at IS NULL \
             ORDER BY id LIMIT 1\
         ) AND delivered_at IS NULL AND (lease_until IS NULL OR lease_until <= $1) \
         RETURNING id",
    )
    .bind(now)
    .bind(now + chrono::Duration::seconds(state.config.worker_lease_seconds))
    .bind(order_id.to_string())
    .fetch_optional(pool)
    .await?;
    let Some((outbox_row_id,)) = leased else {
        return Ok(false);
    };
    #[derive(sqlx::FromRow)]
    struct PreparingPin {
        paykit_invoice_id: Option<Uuid>,
        paykit_api: Option<String>,
        paykit_stack_id: Option<String>,
        paykit_stack_endpoint: Option<String>,
        seller_pubky: String,
        hold_expires_at: Option<DateTime<Utc>>,
        payment_id: Uuid,
    }
    let pin: Option<PreparingPin> = sqlx::query_as(
        "SELECT o.paykit_invoice_id, o.paykit_api, o.paykit_stack_id, o.paykit_stack_endpoint, \
             o.seller_pubky, o.hold_expires_at, p.id AS payment_id \
             FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(order_id)
    .fetch_optional(pool)
    .await?;
    let Some(PreparingPin {
        paykit_invoice_id: Some(invoice_id),
        paykit_api: Some(api),
        paykit_stack_id,
        paykit_stack_endpoint,
        seller_pubky,
        hold_expires_at,
        payment_id,
    }) = pin
    else {
        anyhow::bail!("preparing order {order_id} is missing its persisted paykit pin");
    };
    let target = match (api.as_str(), paykit_stack_endpoint, paykit_stack_id) {
        ("fork", Some(endpoint), Some(stack_id)) => {
            PaykitLifecycleTarget::Fork { endpoint, stack_id }
        }
        ("upstream", None, None) => PaykitLifecycleTarget::Upstream {
            creator: seller_pubky,
        },
        _ => anyhow::bail!("preparing order {order_id} has invalid paykit lifecycle pins"),
    };
    let Some(paykit) = state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
    else {
        tracing::error!(
            order_id = %order_id,
            "preparing-order hold expiry on a deployment without the paykit client; skipping"
        );
        return Ok(false);
    };
    match paykit
        .void_payment_request(&target, invoice_id, "hold_expired")
        .await
    {
        Ok(voided) => {
            tracing::info!(
                order_id = %order_id,
                invoice_state = %voided.state,
                "voided a preparing order's invoice at hold expiry"
            );
            void_and_expire_preparing_order(pool, order_id, payment_id, outbox_row_id, now, false)
                .await?;
            Ok(true)
        }
        Err(PaykitCommandError::PrepareExpired) | Err(PaykitCommandError::UnknownInvoice) => {
            void_and_expire_preparing_order(pool, order_id, payment_id, outbox_row_id, now, false)
                .await?;
            Ok(true)
        }
        Err(PaykitCommandError::InvoiceFinalized) => {
            // Paykit already activated the invoice — a lost 2xx. The order
            // becomes a live pending bitcoin order; the ordinary expiry
            // path handles it from the next tick.
            let mut tx = pool.begin().await?;
            sqlx::query(
                "UPDATE orders SET paykit_activation_state = 'active', \
                 paykit_request_state = 'pending', updated_at = $2 \
                 WHERE id = $1 AND paykit_activation_state = 'preparing'",
            )
            .bind(order_id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            sqlx::query("UPDATE outbox SET delivered_at = $2 WHERE id = $1")
                .bind(outbox_row_id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            tracing::warn!(
                order_id = %order_id,
                "paykit had already activated the invoice (lost 2xx); order is now live-pending"
            );
            Ok(false)
        }
        Err(PaykitCommandError::StackIdentityMismatch) => {
            tracing::error!(
                order_id = %order_id,
                "ALERT the persisted paykit endpoint answered with a different stack identity \
                 at hold-expiry void; voiding locally"
            );
            void_and_expire_preparing_order(pool, order_id, payment_id, outbox_row_id, now, false)
                .await?;
            Ok(true)
        }
        Err(PaykitCommandError::ActivationTotalMismatch)
        | Err(PaykitCommandError::UnexpectedRejection(_)) => {
            tracing::error!(
                order_id = %order_id,
                "ALERT paykit hold-expiry void hit an unknown contract state; voiding locally"
            );
            void_and_expire_preparing_order(pool, order_id, payment_id, outbox_row_id, now, false)
                .await?;
            Ok(true)
        }
        Err(PaykitCommandError::Unavailable) => {
            let grace_elapsed = hold_expires_at.is_some_and(|deadline| {
                now > deadline + chrono::Duration::seconds(PREPARING_VOID_GRACE_SECONDS)
            });
            if !grace_elapsed {
                // Release the lease; retried on the next tick.
                sqlx::query("UPDATE outbox SET lease_until = NULL WHERE id = $1")
                    .bind(outbox_row_id)
                    .execute(pool)
                    .await?;
                tracing::warn!(
                    order_id = %order_id,
                    "paykit unreachable at hold-expiry void; retrying next tick"
                );
                return Ok(false);
            }
            tracing::error!(
                order_id = %order_id,
                invoice_id = %invoice_id,
                "ALERT paykit_unreachable_at_void: voiding locally past the 30-minute grace \
                 and deferring the remote void to a paykit.void outbox row"
            );
            void_and_expire_preparing_order(pool, order_id, payment_id, outbox_row_id, now, true)
                .await?;
            Ok(true)
        }
    }
}

/// One transaction for the `preparing → voided` hold-expiry edge: the
/// activation state flips to `voided`, the activate row is stamped
/// delivered, the ordinary expiry effects run (hold released, payment
/// expired, order cancelled), the `payment.bitcoin_prepare_voided` intent
/// is emitted, and — past the unreachability grace — a `paykit.void` row
/// is enqueued for the deferred remote void.
async fn void_and_expire_preparing_order(
    pool: &PgPool,
    order_id: Uuid,
    payment_id: Uuid,
    outbox_row_id: i64,
    now: DateTime<Utc>,
    enqueue_void_retry: bool,
) -> anyhow::Result<()> {
    let mut tx = pool.begin().await?;
    lock_order_payment(&mut tx, order_id).await?;
    let buyer_pubky: (String,) = sqlx::query_as("SELECT buyer_pubky FROM orders WHERE id = $1")
        .bind(order_id)
        .fetch_one(&mut *tx)
        .await?;
    expire_held_order(
        &mut tx,
        order_id,
        payment_id,
        "awaiting_entitlement",
        &buyer_pubky.0,
        now,
    )
    .await?;
    let (revision,): (i64,) = sqlx::query_as(
        "UPDATE orders SET revision = revision + 1, paykit_activation_state = 'voided', \
         paykit_request_state = NULL, updated_at = $2 \
         WHERE id = $1 AND paykit_activation_state = 'preparing' RETURNING revision",
    )
    .bind(order_id)
    .bind(now)
    .fetch_one(&mut *tx)
    .await?;
    crate::paykit_attempts::record_released_attempt(&mut tx, order_id, now).await?;
    let event_id = crate::executor::insert_event(
        &mut tx,
        Uuid::new_v4(),
        &ids::order_aggregate_id(order_id),
        revision,
        SYSTEM_ACTOR,
        "payment.bitcoin_prepare_voided",
        now,
    )
    .await?;
    insert_notification_intent(
        &mut tx,
        event_id,
        "bitcoin_prepare_voided",
        &buyer_pubky.0,
        SYSTEM_ACTOR,
        &ids::order_aggregate_id(order_id),
        None,
        now,
    )
    .await?;
    if enqueue_void_retry {
        let pin: (Option<Uuid>, Option<String>, Option<String>, Option<String>, String) = sqlx::query_as(
            "SELECT paykit_invoice_id, paykit_api, paykit_stack_id, paykit_stack_endpoint, seller_pubky \
             FROM orders WHERE id = $1",
        )
        .bind(order_id)
        .fetch_one(&mut *tx)
        .await?;
        let (Some(invoice_id), Some(api), stack_id, endpoint, creator) = pin else {
            anyhow::bail!("preparing order {order_id} is missing its paykit invoice");
        };
        let pin = match (api.as_str(), stack_id, endpoint) {
            ("fork", Some(stack_id), Some(stack_endpoint)) => {
                crate::handlers::cancellation::PaykitVoidPin::Fork {
                    invoice_id,
                    stack_id,
                    stack_endpoint,
                }
            }
            ("upstream", None, None) => crate::handlers::cancellation::PaykitVoidPin::Upstream {
                invoice_id,
                creator,
            },
            _ => anyhow::bail!("preparing order {order_id} has invalid paykit lifecycle pins"),
        };
        crate::handlers::cancellation::enqueue_paykit_void(
            &mut tx,
            event_id,
            order_id,
            &pin,
            "hold_expired",
            now,
        )
        .await?;
    }
    sqlx::query("UPDATE outbox SET delivered_at = $2 WHERE id = $1")
        .bind(outbox_row_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

/// RFC3339-shaped prefix (`YYYY-MM-DDTHH:MM:SS`). Used only to over-include
/// candidates in SQL; due-ness and validity are decided in Rust so a
/// malformed `shipment` timestamp cannot `::timestamptz`-abort the batch.
const SHIPMENT_INSTANT_PREFIX: &str = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}";

fn parse_shipment_instant(raw: Option<&str>) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw?)
        .ok()
        .map(|ts| ts.with_timezone(&Utc))
}

struct DeliverySweepClaim {
    claimed: u64,
    processed: u64,
    last_id: Option<Uuid>,
}

/// One claimed `delivered` order for the auto-complete sweep, with both
/// candidate delivery instants (shipment JSON for shipped orders, the
/// handover row for pickups) coalesced by the claim query.
#[derive(Debug, sqlx::FromRow)]
struct DeliveredOrderClaim {
    id: Uuid,
    buyer_pubky: String,
    seller_pubky: String,
    fulfillment: String,
    delivered_at: Option<String>,
    handover_at: Option<DateTime<Utc>>,
    /// The order's own period (`orders.auto_complete_days`), else the
    /// configured default.
    auto_complete_days: i64,
}

/// Marks `shipped` orders `delivered` once the order's own delivery period
/// (`orders.delivery_assume_days`, frozen from the seller's shop record at
/// the order's first payment lock point; `default_assume_days` when none was
/// captured) has elapsed since the ship timestamp — the `delivery_assume` server trigger on the
/// machine's shipped → delivered edge, standing in for the carrier
/// tracking feed this service deliberately does not have. The update is a
/// compare-and-swap on `state = 'shipped'`, so a double-claim (lease
/// violation or a racing pass) transitions the order exactly once; the
/// `delivery_assumed` flag tells the projection — and the buyer — the
/// delivery was assumed, not confirmed. Both participants are notified;
/// the event is attributed to the system actor, never a peer.
///
/// The same period also ends a paid manual digital order the seller never
/// marked delivered, counted from the payment (see
/// `assume_due_digital_deliveries_batch`).
///
/// Claims are bounded (`batch_size` per inner transaction, up to
/// `max_batches` per call) so a backlog cannot hold row locks on every due
/// order at once. Malformed `shipped_at` values are skipped and logged by
/// order id (no payload/PII) so they cannot abort the rest of the batch.
pub async fn assume_due_deliveries(
    pool: &PgPool,
    now: DateTime<Utc>,
    default_assume_days: i64,
    batch_size: i64,
    max_batches: u32,
) -> anyhow::Result<u64> {
    let mut assumed = 0u64;
    let mut after_id: Option<Uuid> = None;
    for _ in 0..max_batches {
        let pass =
            assume_due_deliveries_batch(pool, now, default_assume_days, batch_size, after_id)
                .await?;
        assumed += pass.processed;
        after_id = pass.last_id;
        if pass.claimed < batch_size as u64 {
            break;
        }
    }
    let mut digital_after_id: Option<Uuid> = None;
    for _ in 0..max_batches {
        let pass = assume_due_digital_deliveries_batch(
            pool,
            now,
            default_assume_days,
            batch_size,
            digital_after_id,
        )
        .await?;
        assumed += pass.processed;
        digital_after_id = pass.last_id;
        if pass.claimed < batch_size as u64 {
            break;
        }
    }
    Ok(assumed)
}

/// Assumes delivery of paid digital orders the seller never marked
/// delivered: a manual ("I'll email it" / "I'll send it in messages") order
/// that sits in `paid` past its frozen delivered-assumption period, counted
/// from the receipt's issue instant (the payment), moves `paid → delivered`
/// exactly as a shipped order does after shipment. Instant-only digital
/// orders are delivered at their release and never wait here, and an order
/// whose instant lines still wait for the seller's release
/// (`DIGITAL_RELEASE=seller`) is never assumed delivered: the buyer has
/// nothing to open until the seller releases it. An open
/// cancellation request (`cancel_requested`) takes the order out of the
/// sweep by construction, and so does a PayPal reversal outstanding on the
/// order (`payment_reversed_at`): the seller cannot read the address while
/// the money is taken back, so the clock is only honored once it is
/// restored (the period has usually elapsed by then, so the next pass
/// assumes delivery). The assumption stamps `digital_delivered_at` (the
/// auto-complete clock) and `delivery_assumed`, so the buyer sees it was
/// assumed, and the later `delivered → completed` edge starts the sealed
/// delivery-email retention clock.
async fn assume_due_digital_deliveries_batch(
    pool: &PgPool,
    now: DateTime<Utc>,
    default_assume_days: i64,
    batch_size: i64,
    after_id: Option<Uuid>,
) -> anyhow::Result<DeliverySweepClaim> {
    let mut tx = pool.begin().await?;
    let due: Vec<(Uuid, String, String)> = sqlx::query_as(
        "SELECT o.id, o.buyer_pubky, o.seller_pubky \
         FROM orders o JOIN receipts r ON r.order_id = o.id \
         WHERE o.state = 'paid' AND o.fulfillment = 'digital' \
         AND o.payment_reversed_at IS NULL \
         AND (o.digital_release IS DISTINCT FROM 'seller' OR o.digital_released_at IS NOT NULL) \
         AND r.issued_at <= $1 - interval '1 day' * COALESCE(o.delivery_assume_days::bigint, $2) \
         AND ($4::uuid IS NULL OR o.id > $4) \
         ORDER BY o.id LIMIT $3 FOR UPDATE OF o SKIP LOCKED",
    )
    .bind(now)
    .bind(default_assume_days)
    .bind(batch_size)
    .bind(after_id)
    .fetch_all(&mut *tx)
    .await?;

    let claimed = due.len() as u64;
    let last_id = due.last().map(|(id, _, _)| *id);
    let mut processed = 0u64;
    for (order_id, buyer_pubky, seller_pubky) in due {
        debug_assert!(marketplace_domain::state_machines::can_transition(
            &marketplace_domain::state_machines::order_machine(),
            "paid",
            "delivered"
        ));
        let updated: Option<(i64,)> = sqlx::query_as(
            "UPDATE orders SET revision = revision + 1, state = 'delivered', \
             digital_delivered_at = $2, delivery_assumed = TRUE, updated_at = $2 \
             WHERE id = $1 AND state = 'paid' RETURNING revision",
        )
        .bind(order_id)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((revision,)) = updated else {
            continue;
        };
        let aggregate_id = ids::order_aggregate_id(order_id);
        let event_id = crate::executor::insert_event(
            &mut tx,
            Uuid::new_v4(),
            &aggregate_id,
            revision,
            SYSTEM_ACTOR,
            "fulfillment.digital_delivered",
            now,
        )
        .await?;
        insert_notification_intent(
            &mut tx,
            event_id,
            "order_delivery_assumed",
            &buyer_pubky,
            SYSTEM_ACTOR,
            &aggregate_id,
            None,
            now,
        )
        .await?;
        insert_notification_intent(
            &mut tx,
            event_id,
            "order_delivered",
            &seller_pubky,
            SYSTEM_ACTOR,
            &aggregate_id,
            None,
            now,
        )
        .await?;
        tracing::info!(order_id = %order_id, "assumed digital delivery on server time");
        processed += 1;
    }
    tx.commit().await?;
    Ok(DeliverySweepClaim {
        claimed,
        processed,
        last_id,
    })
}

async fn assume_due_deliveries_batch(
    pool: &PgPool,
    now: DateTime<Utc>,
    default_assume_days: i64,
    batch_size: i64,
    after_id: Option<Uuid>,
) -> anyhow::Result<DeliverySweepClaim> {
    let mut tx = pool.begin().await?;
    // Each order is due `COALESCE(orders.delivery_assume_days, default)` days
    // after shipment. Null or non-timestamp `shipped_at` values are excluded
    // in SQL and batches advance by keyset `id > $5` so malformed rows can
    // never fill the batch limit or starve higher UUIDs.
    let due: Vec<(Uuid, Value, String, String, Option<String>, i64)> = sqlx::query_as(
        "SELECT id, shipment, buyer_pubky, seller_pubky, shipment->>'shipped_at', \
                COALESCE(delivery_assume_days::bigint, $4) \
         FROM orders \
         WHERE state = 'shipped' AND fulfillment <> 'digital' \
         AND shipment->>'shipped_at' IS NOT NULL \
         AND shipment->>'shipped_at' ~ $2 \
         AND left(shipment->>'shipped_at', 19) <= to_char( \
              ($1::timestamptz - interval '1 day' * COALESCE(delivery_assume_days::bigint, $4)) \
              AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS') \
         AND ($5::uuid IS NULL OR id > $5) \
         ORDER BY id LIMIT $3 FOR UPDATE SKIP LOCKED",
    )
    .bind(now)
    .bind(SHIPMENT_INSTANT_PREFIX)
    .bind(batch_size)
    .bind(default_assume_days)
    .bind(after_id)
    .fetch_all(&mut *tx)
    .await?;

    let claimed = due.len() as u64;
    let last_id = due.last().map(|(id, ..)| *id);
    let mut processed = 0u64;
    for (order_id, shipment, buyer_pubky, seller_pubky, shipped_at, assume_days) in due {
        let Some(shipped_at) = parse_shipment_instant(shipped_at.as_deref()) else {
            tracing::warn!(
                order_id = %order_id,
                "skipping shipped order with malformed shipment timestamp"
            );
            continue;
        };
        if shipped_at > now - chrono::Duration::days(assume_days) {
            continue;
        }
        let mut delivered = shipment;
        delivered["state"] = serde_json::json!("delivered");
        // `delivered_at` is the server instant of the assumption, not
        // `shipped_at + assume_days`. This is a system event (no carrier
        // tracking feed, not peer-attested): the auto-complete clock must
        // start when the service marked delivery, not when the parcel
        // hypothetically arrived.
        delivered["delivered_at"] = serde_json::json!(crate::clock::format_timestamp(now));
        debug_assert!(marketplace_domain::state_machines::can_transition(
            &marketplace_domain::state_machines::order_machine(),
            "shipped",
            "delivered"
        ));
        let updated: Option<(i64,)> = sqlx::query_as(
            "UPDATE orders SET revision = revision + 1, state = 'delivered', shipment = $2, \
             delivery_assumed = TRUE, updated_at = $3 \
             WHERE id = $1 AND state = 'shipped' RETURNING revision",
        )
        .bind(order_id)
        .bind(&delivered)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((revision,)) = updated else {
            continue;
        };
        let aggregate_id = ids::order_aggregate_id(order_id);
        let event_id = crate::executor::insert_event(
            &mut tx,
            Uuid::new_v4(),
            &aggregate_id,
            revision,
            SYSTEM_ACTOR,
            "fulfillment.delivered",
            now,
        )
        .await?;
        insert_notification_intent(
            &mut tx,
            event_id,
            "order_delivery_assumed",
            &buyer_pubky,
            SYSTEM_ACTOR,
            &aggregate_id,
            None,
            now,
        )
        .await?;
        insert_notification_intent(
            &mut tx,
            event_id,
            "order_delivered",
            &seller_pubky,
            SYSTEM_ACTOR,
            &aggregate_id,
            None,
            now,
        )
        .await?;
        tracing::info!(order_id = %order_id, "assumed delivery on server time");
        processed += 1;
    }
    tx.commit().await?;
    Ok(DeliverySweepClaim {
        claimed,
        processed,
        last_id,
    })
}

/// Completes `delivered` orders once the order's own completion period
/// (`orders.auto_complete_days`, frozen like the delivery period;
/// `default_auto_complete_days` when none was captured) has elapsed since
/// the delivery timestamp. An open return or cancel request blocks completion
/// by construction.
pub async fn complete_due_delivered_orders(
    pool: &PgPool,
    now: DateTime<Utc>,
    default_auto_complete_days: i64,
    batch_size: i64,
    max_batches: u32,
) -> anyhow::Result<u64> {
    let mut completed = 0u64;
    let mut after_id: Option<Uuid> = None;
    for _ in 0..max_batches {
        let pass = complete_due_delivered_orders_batch(
            pool,
            now,
            default_auto_complete_days,
            batch_size,
            after_id,
        )
        .await?;
        completed += pass.processed;
        after_id = pass.last_id;
        if pass.claimed < batch_size as u64 {
            break;
        }
    }
    Ok(completed)
}

async fn complete_due_delivered_orders_batch(
    pool: &PgPool,
    now: DateTime<Utc>,
    default_auto_complete_days: i64,
    batch_size: i64,
    after_id: Option<Uuid>,
) -> anyhow::Result<DeliverySweepClaim> {
    let mut tx = pool.begin().await?;
    // Null or non-timestamp delivery timestamps are excluded in SQL and
    // batches advance by keyset `o.id > $5` so anomalous rows never fill the
    // batch limit or starve higher UUIDs.
    let due: Vec<DeliveredOrderClaim> = sqlx::query_as(
        "SELECT o.id, o.buyer_pubky, o.seller_pubky, o.fulfillment, \
                    o.shipment->>'delivered_at' AS delivered_at, \
                    CASE WHEN o.fulfillment = 'digital' THEN o.digital_delivered_at \
                         ELSE h.confirmed_at END AS handover_at, \
                    COALESCE(o.auto_complete_days::bigint, $2) AS auto_complete_days \
             FROM orders o LEFT JOIN pickup_handovers h ON h.order_id = o.id \
             WHERE o.state = 'delivered' \
             AND ( \
               (o.fulfillment = 'pickup' \
                  AND h.confirmed_at IS NOT NULL \
                  AND h.confirmed_at <= $1 - interval '1 day' * COALESCE(o.auto_complete_days::bigint, $2)) \
               OR (o.fulfillment = 'digital' \
                  AND o.digital_delivered_at IS NOT NULL \
                  AND o.digital_delivered_at <= $1 - interval '1 day' * COALESCE(o.auto_complete_days::bigint, $2)) \
               OR (o.fulfillment NOT IN ('pickup', 'digital') \
                  AND o.shipment->>'delivered_at' IS NOT NULL \
                  AND o.shipment->>'delivered_at' ~ $3 \
                  AND left(o.shipment->>'delivered_at', 19) <= to_char( \
                         ($1 - interval '1 day' * COALESCE(o.auto_complete_days::bigint, $2)) \
                         AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS')) \
             ) \
             AND ($5::uuid IS NULL OR o.id > $5) \
             ORDER BY o.id LIMIT $4 FOR UPDATE OF o SKIP LOCKED",
    )
    .bind(now)
    .bind(default_auto_complete_days)
    .bind(SHIPMENT_INSTANT_PREFIX)
    .bind(batch_size)
    .bind(after_id)
    .fetch_all(&mut *tx)
    .await?;

    let claimed = due.len() as u64;
    let last_id = due.last().map(|claim| claim.id);
    let mut processed = 0u64;
    for claim in due {
        let DeliveredOrderClaim {
            id: order_id,
            buyer_pubky,
            seller_pubky,
            fulfillment,
            delivered_at: shipment_delivered_at,
            handover_at,
            auto_complete_days,
        } = claim;
        let cutoff = now - chrono::Duration::days(auto_complete_days);
        if fulfillment == "pickup" || fulfillment == "digital" {
            // A delivered pickup order always carries its handover row, and a
            // delivered digital order its `digital_delivered_at`
            // (written in the confirm transaction). A missing row is an
            // anomaly to skip — never the warn-and-skip-forever loop the
            // shipment-only sweep would have emitted for pickup rows (§A6).
            let Some(delivered_at) = handover_at else {
                continue;
            };
            if delivered_at > cutoff {
                continue;
            }
        } else {
            let Some(delivered_at) = parse_shipment_instant(shipment_delivered_at.as_deref())
            else {
                tracing::warn!(
                    order_id = %order_id,
                    "skipping delivered order with malformed shipment timestamp"
                );
                continue;
            };
            if delivered_at > cutoff {
                continue;
            }
        }
        debug_assert!(marketplace_domain::state_machines::can_transition(
            &marketplace_domain::state_machines::order_machine(),
            "delivered",
            "completed"
        ));
        let updated: Option<(i64,)> = sqlx::query_as(
            "UPDATE orders SET revision = revision + 1, state = 'completed', updated_at = $2 \
             WHERE id = $1 AND state = 'delivered' RETURNING revision",
        )
        .bind(order_id)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((revision,)) = updated else {
            continue;
        };
        let aggregate_id = ids::order_aggregate_id(order_id);
        let event_id = crate::executor::insert_event(
            &mut tx,
            Uuid::new_v4(),
            &aggregate_id,
            revision,
            SYSTEM_ACTOR,
            "order.completed",
            now,
        )
        .await?;
        for recipient in [&buyer_pubky, &seller_pubky] {
            insert_notification_intent(
                &mut tx,
                event_id,
                "order_completed",
                recipient,
                SYSTEM_ACTOR,
                &aggregate_id,
                None,
                now,
            )
            .await?;
        }
        tracing::info!(order_id = %order_id, "auto-completed order on server time");
        processed += 1;
    }
    tx.commit().await?;
    Ok(DeliverySweepClaim {
        claimed,
        processed,
        last_id,
    })
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct WorkerSummary {
    pub reservations_expired: u64,
    pub drops_transitioned: u64,
    pub offers_expired: u64,
    pub auctions_started: u64,
    pub auctions_closed: u64,
    pub auction_close_failures: u64,
    pub outbox_delivered: u64,
    pub locks_completions_applied: u64,
    pub locks_snapshots_purged: u64,
    pub paykit_payments_applied: u64,
    pub payment_windows_expired: u64,
    pub stat_attestations_signed: u64,
    pub deliveries_assumed: u64,
    pub orders_auto_completed: u64,
    pub pickup_rows_resealed: u64,
    pub pickup_snapshots_purged: u64,
    pub pickup_versions_purged: u64,
    pub digital_rows_resealed: u64,
    pub priv_keys_resealed: u64,
    pub delivery_emails_purged: u64,
    pub delivery_addresses_purged: u64,
    pub read_rate_buckets_purged: u64,
    pub seller_windows_routed: u64,
    pub manual_review_sla_alerts: u64,
    pub manual_reviews_abandoned: u64,
    pub resolve_rows_delivered: u64,
    pub fx_samples_accepted: u64,
    pub refusal_audit_rows_purged: u64,
    pub listings_tombstoned: u64,
    pub reviews_released: u64,
    pub attestor_records_published: u64,
}

/// Samples the configured FX feed once per server-time bucket, one sample per
/// supported fiat currency from one snapshot (one HTTP request for Blocktank,
/// Coinbase, Mempool, and Bitstamp; concurrent per-pair requests under the
/// shared 3-second deadline for Kraken). Checks whether the current 60-second
/// bucket is already populated before dialing the feed and claims a per-bucket
/// lease so 429/500 or all-stale responses do not burst retries while partial
/// buckets that admitted new currencies can backfill missing currencies. Valid
/// positive-finite ticks are admitted into the rolling 1-hour window so genuine
/// volatility moves above 5% advance the persisted median instead of freezing
/// it, while single-tick spikes remain dampened by the median.
/// Returns the number of samples accepted across all supported currencies.
pub async fn sample_fx_rate(
    pool: &PgPool,
    feed_url: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    sample_fx_rate_for(pool, fx::FxFeedProvider::Blocktank, feed_url, now).await
}

/// Samples FX rates from `provider` at `feed_url` and persists accepted
/// reference samples tagged with `provider.as_str()`. Guards outbound fetches
/// per `(sample_bucket, provider)` across already-populated buckets and
/// transient upstream failures while allowing partial buckets that accepted
/// new samples to backfill remaining expected currencies within the bucket.
pub async fn sample_fx_rate_for(
    pool: &PgPool,
    provider: fx::FxFeedProvider,
    feed_url: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    let bucket_seconds = now.timestamp() - now.timestamp().rem_euclid(FX_SAMPLE_INTERVAL_SECONDS);
    let bucket = DateTime::from_timestamp(bucket_seconds, 0)
        .ok_or_else(|| anyhow::anyhow!("invalid FX sample bucket"))?;
    let next_bucket = bucket + chrono::Duration::seconds(FX_SAMPLE_INTERVAL_SECONDS);

    let expected_codes: Vec<&str> = provider
        .expected_currencies(feed_url)
        .iter()
        .copied()
        .map(marketplace_domain::currency::Currency::code)
        .collect();
    let expected_len = i64::try_from(expected_codes.len()).unwrap_or(i64::MAX);
    let stored_in_bucket: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT currency) FROM fx_rate_samples \
         WHERE sample_bucket = $1 AND currency::text = ANY($2)",
    )
    .bind(bucket)
    .bind(&expected_codes)
    .fetch_one(pool)
    .await?;
    if stored_in_bucket >= expected_len {
        return Ok(0);
    }

    // Atomically claim the 60-second bucket attempt without same-holder bypass
    // so transient 429/500 or all-stale responses also fire at most once per
    // 60-second bucket.
    let bucket_task = format!("fx_sampler_bucket:{}", provider.as_str());
    let claimed_fence: Option<i64> = sqlx::query_scalar(
        "INSERT INTO worker_leases (task, holder, lease_until, fence) \
         VALUES ($1, $2, $3, 1) \
         ON CONFLICT (task) DO UPDATE SET \
             holder = EXCLUDED.holder, \
             lease_until = EXCLUDED.lease_until, \
             fence = worker_leases.fence + 1 \
         WHERE worker_leases.lease_until <= $4 \
         RETURNING fence",
    )
    .bind(&bucket_task)
    .bind(Uuid::new_v4())
    .bind(next_bucket)
    .bind(now)
    .fetch_optional(pool)
    .await?;
    let Some(claimed_fence) = claimed_fence else {
        return Ok(0);
    };
    let snapshot = match fx::fetch_snapshot_for(provider, feed_url, now).await {
        Ok(snapshot) => snapshot,
        Err(error) => {
            tracing::warn!(reason = ?error, "FX reference sample rejected");
            return Ok(0);
        }
    };
    let mut accepted = 0;
    for (currency, sample) in snapshot.samples() {
        let sample = match sample {
            Ok(sample) => sample,
            Err(error) => {
                tracing::warn!(
                    currency = currency.code(),
                    reason = ?error,
                    "FX reference sample rejected"
                );
                continue;
            }
        };
        if !sample.rate.is_valid_rate() {
            tracing::warn!(
                currency = currency.code(),
                reason = "out_of_bounds",
                "FX reference sample rejected"
            );
            continue;
        }
        let reference: Vec<(String,)> = sqlx::query_as(
            "SELECT rate::text FROM fx_rate_samples \
             WHERE currency = $1 AND accepted_at >= $2",
        )
        .bind(currency.code())
        .bind(fx::reference_cutoff(now))
        .fetch_all(pool)
        .await?;
        if let Some(parsed_reference) = reference
            .into_iter()
            .map(|(rate,)| fx::Decimal::parse(&rate))
            .collect::<Option<Vec<_>>>()
        {
            if let Some(median) = fx::median(parsed_reference) {
                if !fx::within_deviation(&sample.rate, &median) {
                    tracing::warn!(
                        currency = currency.code(),
                        reason = "deviation_observed",
                        "FX reference sample deviated beyond 5% from rolling median; admitting sample"
                    );
                }
            }
        }
        accepted += sqlx::query(
            "INSERT INTO fx_rate_samples \
             (currency, rate, fetched_at, accepted_at, sample_bucket, source) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (currency, sample_bucket) DO NOTHING",
        )
        .bind(currency.code())
        .bind(
            sqlx::types::BigDecimal::from_str(&sample.rate.to_string_value())
                .expect("validated FX rate is a decimal"),
        )
        .bind(sample.fetched_at)
        .bind(now)
        .bind(bucket)
        .bind(provider.as_str())
        .execute(pool)
        .await?
        .rows_affected();
    }
    let stored_after = stored_in_bucket.saturating_add(i64::try_from(accepted).unwrap_or(i64::MAX));
    if accepted > 0 && stored_after < expected_len {
        sqlx::query(
            "UPDATE worker_leases SET lease_until = $2 \
             WHERE task = $1 AND fence = $3",
        )
        .bind(&bucket_task)
        .bind(now)
        .bind(claimed_fence)
        .execute(pool)
        .await?;
    }
    // Prune samples older than the 1-hour live quoting window while retaining
    // up to the latest 3 samples per currency inside the 30-day EU-fence
    // accounting fallback window so a per-currency outage > 61 minutes does
    // not wipe out that currency's persisted fallback reference.
    sqlx::query(
        "DELETE FROM fx_rate_samples \
         WHERE accepted_at < $1 - interval '3660 seconds' \
           AND (currency, sample_bucket) NOT IN ( \
               SELECT currency, sample_bucket FROM ( \
                   SELECT currency, sample_bucket, \
                          ROW_NUMBER() OVER ( \
                              PARTITION BY currency ORDER BY accepted_at DESC \
                          ) AS rn \
                   FROM fx_rate_samples \
                   WHERE accepted_at >= $1 - interval '30 days' \
               ) recent \
               WHERE rn <= 3 \
           )",
    )
    .bind(now)
    .execute(pool)
    .await?;
    Ok(accepted)
}

/// Acquires a per-task lease, runs `work`, releases the lease on normal return
/// or `Err`, and isolates returned errors to this task so downstream sweeps
/// still execute. Panics are not caught (no `catch_unwind`): a panicking task
/// unwinds without calling `release_lease` and relies on lease expiry.
async fn run_leased_task<T, E, F, Fut>(
    pool: &PgPool,
    task: &str,
    holder: Uuid,
    now: DateTime<Utc>,
    lease_seconds: i64,
    work: F,
) -> Option<T>
where
    E: std::fmt::Display,
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    match try_acquire_lease(pool, task, holder, now, lease_seconds).await {
        Ok(true) => {}
        Ok(false) => return None,
        Err(error) => {
            tracing::error!(
                task,
                %error,
                "failed to acquire worker lease; continuing remaining tasks"
            );
            return None;
        }
    }
    let result = Box::pin(work()).await;
    if let Err(error) = release_lease(pool, task, holder, now).await {
        tracing::error!(
            task,
            %error,
            "failed to release worker lease; continuing remaining tasks"
        );
    }
    match result {
        Ok(value) => Some(value),
        Err(error) => {
            tracing::error!(
                task,
                %error,
                "worker task failed; continuing remaining tasks"
            );
            None
        }
    }
}

/// One worker pass: for each task, take the lease, drain, release. Tasks
/// whose lease is held by another live instance are skipped. Each task is
/// isolated so a failure in one task logs an error, releases its lease, and
/// never starves downstream sweeps.
pub async fn run_once(
    state: &AppState,
    holder: Uuid,
    now: DateTime<Utc>,
) -> anyhow::Result<WorkerSummary> {
    let lease_seconds = state.config.worker_lease_seconds;
    let mut summary = WorkerSummary::default();

    if let Some(paykit) = state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
    {
        state
            .payment_availability
            .rail_health(
                state.clock.as_ref(),
                state.config.paykit_poll_seconds,
                state.config.paykit_rail_stale_seconds,
                || async { paykit.rail_health().await },
            )
            .await;
        state
            .payment_availability
            .evict_stale(now, state.config.paykit_rail_stale_seconds)
            .await;
    }

    if let Some(count) = run_leased_task(
        &state.pool,
        TASK_RESERVATION_EXPIRY,
        holder,
        now,
        lease_seconds,
        || expiry::expire_due_reservations(&state.pool, now),
    )
    .await
    {
        summary.reservations_expired = count;
    }
    if let Some(count) = run_leased_task(
        &state.pool,
        TASK_DROP_TRANSITIONS,
        holder,
        now,
        lease_seconds,
        || transition_due_drops(&state.pool, now),
    )
    .await
    {
        summary.drops_transitioned = count;
    }
    if let Some(count) = run_leased_task(
        &state.pool,
        TASK_OFFER_EXPIRY,
        holder,
        now,
        lease_seconds,
        || expire_due_offers(&state.pool, now),
    )
    .await
    {
        summary.offers_expired = count;
    }
    if let Some((started, result)) = run_leased_task(
        &state.pool,
        TASK_AUCTION_CLOSE,
        holder,
        now,
        lease_seconds,
        || async {
            let started = start_due_auctions(&state.pool, now).await?;
            let closed = Box::pin(close_due_auctions(
                &state.pool,
                state.homeserver.as_deref(),
                state.clock.as_ref(),
            ))
            .await?;
            anyhow::Ok((started, closed))
        },
    )
    .await
    {
        summary.auctions_started = started;
        summary.auctions_closed = result.closed;
        summary.auction_close_failures = result.failed;
    }
    if let Some(count) =
        run_leased_task(&state.pool, TASK_OUTBOX, holder, now, lease_seconds, || {
            let paykit = state
                .payments
                .as_ref()
                .and_then(|payments| payments.paykit.as_ref());
            drain_outbox(&state.pool, paykit, now, lease_seconds)
        })
        .await
    {
        summary.outbox_delivered = count;
    }
    // Verification runs only when the deployment has Locks configured (fail
    // closed); the window sweep is a marketplace-time transition and always
    // runs, so correlations registered before a config change still expire.
    if let Some(locks) = &state.locks {
        if let Some((applied, purged)) = run_leased_task(
            &state.pool,
            TASK_LOCKS_VERIFICATION,
            holder,
            now,
            lease_seconds,
            || async {
                let applied = Box::pin(verify_due_locks_lifecycles(state, locks, now)).await;
                let purged = crate::locks::purge_terminal_locks_checkout_snapshots(
                    &state.pool,
                    now,
                    state.config.locks_snapshot_retention_days,
                )
                .await;
                let applied = match applied {
                    Ok(count) => count,
                    Err(error) => {
                        tracing::error!(%error, "locks lifecycle verification failed");
                        0
                    }
                };
                let purged = match purged {
                    Ok(count) => count,
                    Err(error) => {
                        tracing::error!(%error, "locks snapshot retention purge failed");
                        0
                    }
                };
                anyhow::Ok((applied, purged))
            },
        )
        .await
        {
            summary.locks_completions_applied = applied;
            summary.locks_snapshots_purged = purged;
        }
    }
    // Paykit verification runs only when the deployment carries the signed
    // Paykit client (fail closed).
    if let Some(paykit) = state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
    {
        if let Some(count) = run_leased_task(
            &state.pool,
            TASK_PAYKIT_VERIFICATION,
            holder,
            now,
            lease_seconds,
            || verify_due_paykit_payments(state, paykit, now),
        )
        .await
        {
            summary.paykit_payments_applied = count;
        }
    }
    if let Some(count) = run_leased_task(
        &state.pool,
        TASK_PAYMENT_WINDOW,
        holder,
        now,
        lease_seconds,
        || expire_due_payment_windows(state, now),
    )
    .await
    {
        summary.payment_windows_expired = count;
    }
    if let Some(count) = run_leased_task(
        &state.pool,
        TASK_FX_SAMPLER,
        holder,
        now,
        lease_seconds,
        || {
            sample_fx_rate_for(
                &state.pool,
                state.config.fx_feed_provider,
                &state.config.fx_feed_url,
                now,
            )
        },
    )
    .await
    {
        summary.fx_samples_accepted = count;
    }
    if let Some(retention_pool) = &state.refusal_audit_retention_pool {
        if let Ok(true) = try_acquire_lease(
            &state.pool,
            TASK_REFUSAL_AUDIT_RETENTION,
            holder,
            now,
            lease_seconds,
        )
        .await
        {
            let result = crate::refusal_audit::purge_once(retention_pool, now).await;
            let _ = release_lease(&state.pool, TASK_REFUSAL_AUDIT_RETENTION, holder, now).await;
            match result {
                Ok(purged) => {
                    summary.refusal_audit_rows_purged = purged as u64;
                    if let Some(audit) = &state.refusal_audit {
                        audit.record_purge_success(purged as u64);
                    }
                }
                Err(_) => {
                    if let Some(audit) = &state.refusal_audit {
                        audit.record_purge_failure();
                    }
                    tracing::warn!("refusal audit retention pass failed; domain work continues");
                }
            }
        }
    }
    // The shared_manual seller-confirmation window: elapsed windows route to
    // manual_review with the hold preserved.
    if let Some(count) = run_leased_task(
        &state.pool,
        TASK_SELLER_CONFIRMATION_WINDOW,
        holder,
        now,
        lease_seconds,
        || crate::bitcoin_review::route_due_seller_confirmation_windows(state, now),
    )
    .await
    {
        summary.seller_windows_routed = count;
    }
    // The manual-review watch: two-business-day SLA alerts, then the
    // seven-day inactivity abandonment (same CAS as the seller's resolve).
    if let Some((sla_alerts, abandoned)) = run_leased_task(
        &state.pool,
        TASK_MANUAL_REVIEW_WATCH,
        holder,
        now,
        lease_seconds,
        || crate::bitcoin_review::watch_manual_reviews(state, now),
    )
    .await
    {
        summary.manual_review_sla_alerts = sla_alerts;
        summary.manual_reviews_abandoned = abandoned;
    }
    // The pinned paykit.resolve delivery arm.
    if let Some(paykit) = state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
    {
        if let Some(count) = run_leased_task(
            &state.pool,
            TASK_PAYKIT_RESOLVE_DELIVERY,
            holder,
            now,
            lease_seconds,
            || crate::resolve_delivery::deliver_due_resolve_rows(state, paykit, now, lease_seconds),
        )
        .await
        {
            summary.resolve_rows_delivered = count;
        }
    }
    // Post-purchase liveness is server time (no carrier tracking feed):
    // assume delivery, then auto-complete, after the periods the seller set.
    if let Some((assumed, completed)) = run_leased_task(
        &state.pool,
        TASK_DELIVERY_AUTOCOMPLETE,
        holder,
        now,
        lease_seconds,
        || async {
            let assumed = match assume_due_deliveries(
                &state.pool,
                now,
                state.config.delivery_assume_days,
                state.config.delivery_sweep_batch_size,
                DELIVERY_SWEEP_MAX_BATCHES,
            )
            .await
            {
                Ok(count) => count,
                Err(error) => {
                    tracing::error!(%error, "delivery assumption pass failed");
                    0
                }
            };
            let completed = match complete_due_delivered_orders(
                &state.pool,
                now,
                state.config.auto_complete_days,
                state.config.delivery_sweep_batch_size,
                DELIVERY_SWEEP_MAX_BATCHES,
            )
            .await
            {
                Ok(count) => count,
                Err(error) => {
                    tracing::error!(%error, "order auto-complete pass failed");
                    0
                }
            };
            anyhow::Ok((assumed, completed))
        },
    )
    .await
    {
        summary.deliveries_assumed = assumed;
        summary.orders_auto_completed = completed;
    }
    // Double-blind reviews whose window has ended publish on server time.
    if let Some(count) = run_leased_task(
        &state.pool,
        TASK_REVIEW_RELEASE,
        holder,
        now,
        lease_seconds,
        || {
            crate::review_release::release_due_orders(
                &state.pool,
                now,
                state.config.delivery_sweep_batch_size,
                DELIVERY_SWEEP_MAX_BATCHES,
            )
        },
    )
    .await
    {
        summary.reviews_released = count;
    }
    // The attestor's own records (profile, refund and return annotations). A
    // failed pass is logged inside and retried under each path's backoff, so it
    // never holds up the tasks after it.
    if state.attestor_publisher.is_some() {
        summary.attestor_records_published =
            crate::attestor_publish::run_pass(state, holder, now).await;
    }
    // Pickup maintenance runs only when the sealing keys are configured.
    if let Some(pickup) = &state.pickup {
        if let Some((snapshots_purged, versions_purged)) = run_leased_task(
            &state.pool,
            TASK_PICKUP_RETENTION,
            holder,
            now,
            lease_seconds,
            || {
                crate::pickup::purge_terminal_pickup_retention(
                    &state.pool,
                    now,
                    state.config.pickup_dispute_retention_days,
                )
            },
        )
        .await
        {
            summary.pickup_snapshots_purged = snapshots_purged;
            summary.pickup_versions_purged = versions_purged;
        }
        if pickup.has_previous() {
            if let Some(progress) = run_leased_task(
                &state.pool,
                TASK_PICKUP_RESEAL,
                holder,
                now,
                lease_seconds,
                || crate::pickup::reseal_previous_key_batch(&state.pool, pickup, now),
            )
            .await
            {
                summary.pickup_rows_resealed =
                    progress.details_resealed + progress.snapshots_resealed;
                if progress.remaining_under_previous == 0 && summary.pickup_rows_resealed > 0 {
                    tracing::info!(
                        resealed = summary.pickup_rows_resealed,
                        "pickup key rotation complete: zero rows remain under the previous \
                         key across both sealed families"
                    );
                }
            }
        }
    }
    // The buyer delivery email purge runs whether or not the key is configured.
    if let Some(count) = run_leased_task(
        &state.pool,
        TASK_DELIVERY_EMAIL_PURGE,
        holder,
        now,
        lease_seconds,
        || {
            crate::handlers::digital_manual::purge_delivery_emails(
                &state.pool,
                now,
                state.config.buyer_email_retention_days,
                state.config.buyer_email_unpaid_retention_days,
            )
        },
    )
    .await
    {
        summary.delivery_emails_purged = count;
    }
    // The delivery address leaves the service when the order ends.
    if let Some(count) = run_leased_task(
        &state.pool,
        TASK_DELIVERY_ADDRESS_PURGE,
        holder,
        now,
        lease_seconds,
        || crate::handlers::delivery_envelope::purge_final_delivery_addresses(&state.pool),
    )
    .await
    {
        summary.delivery_addresses_purged = count;
    }
    // Download-rate buckets idle past READ_RATE_LIMIT_IDLE.
    if let Some(count) = run_leased_task(
        &state.pool,
        TASK_READ_RATE_PURGE,
        holder,
        now,
        lease_seconds,
        || {
            crate::handlers::digital_orders::purge_idle_read_buckets(
                &state.pool,
                now,
                crate::handlers::digital_orders::READ_RATE_LIMIT_PURGE_BATCH,
                crate::handlers::digital_orders::READ_RATE_LIMIT_PURGE_MAX_BATCHES,
            )
        },
    )
    .await
    {
        summary.read_rate_buckets_purged = count;
    }
    if let Some(digital) = &state.digital {
        if digital.has_previous() {
            if let Some(progress) = run_leased_task(
                &state.pool,
                TASK_DIGITAL_RESEAL,
                holder,
                now,
                lease_seconds,
                || crate::digital::reseal_previous_key_batch(&state.pool, digital),
            )
            .await
            {
                summary.digital_rows_resealed =
                    progress.versions_resealed + progress.pins_resealed + progress.emails_resealed;
                if progress.remaining_under_previous == 0 && summary.digital_rows_resealed > 0 {
                    tracing::info!(
                        resealed = summary.digital_rows_resealed,
                        "digital delivery key rotation complete: zero rows remain under the \
                         previous key across all three sealed families"
                    );
                }
            }
        }
    }
    if let Some(priv_keys) = &state.priv_keys {
        if priv_keys.has_previous() {
            if let Some(progress) = run_leased_task(
                &state.pool,
                TASK_PRIV_KEY_RESEAL,
                holder,
                now,
                lease_seconds,
                || crate::priv_keys::reseal_previous_key_batch(&state.pool, priv_keys, now),
            )
            .await
            {
                summary.priv_keys_resealed = progress.resealed;
                if progress.remaining_under_previous == 0 && progress.resealed > 0 {
                    tracing::info!(
                        resealed = progress.resealed,
                        "priv data key rotation complete: zero rows remain under the \
                         previous key"
                    );
                }
            }
        }
    }
    // Weekly seller stat attestations run only when the attestor key is present.
    if let Some(attestor) = &state.attestor {
        if let Some(count) = run_leased_task(
            &state.pool,
            TASK_STAT_ATTESTATIONS,
            holder,
            now,
            lease_seconds,
            || generate_due_stat_attestations(&state.pool, attestor, now),
        )
        .await
        {
            summary.stat_attestations_signed = count;
        }
    }
    // Follows sellers' homeserver deletes into listing tombstones. Last in
    // the pass because it waits on the network; a failed pass is logged and
    // retried next tick.
    if let Some(homeserver) = state.homeserver.as_deref() {
        // The lease is taken at the current time, not the pass start: the
        // tasks above may have run for a while, and the follower's writes
        // check the lease against the clock.
        // Both deadlines count from before the acquisition, so time spent
        // waiting on the lease row comes out of the pass, not on top of
        // the lease.
        let started = tokio::time::Instant::now();
        let deadline = started
            + std::time::Duration::from_millis(state.config.listing_deletion_pass_budget_ms);
        let lease_deadline =
            started + std::time::Duration::from_secs(u64::try_from(lease_seconds).unwrap_or(0));
        let lease_now = state.clock.now();
        if let Some(fence) = crate::listing_deletion::acquire_follower_lease(
            &state.pool,
            holder,
            lease_now,
            lease_seconds,
            deadline,
        )
        .await?
        {
            let pass = crate::listing_deletion::FollowerPass {
                pool: &state.pool,
                homeserver,
                clock: state.clock.as_ref(),
                holder,
                fence,
                deadline,
                lease_deadline,
            };
            let result = crate::listing_deletion::follow_homeserver_deletions(&pass).await;
            pass.release_lease().await?;
            match result {
                Ok(tombstoned) => summary.listings_tombstoned = tombstoned,
                Err(error) => {
                    tracing::error!(
                        error = %error,
                        "listing deletion follower pass failed; retrying next tick"
                    );
                }
            }
        }
    }
    Ok(summary)
}

/// One row of the per-order event aggregate the stat computation reads.
#[derive(Debug, sqlx::FromRow)]
struct SellerOrderStats {
    paid_at: Option<DateTime<Utc>>,
    shipped_at: Option<DateTime<Utc>>,
    delivered_at: Option<DateTime<Utc>>,
    cancelled: Option<bool>,
    /// A refund was recorded and the order is still `refunded_external`: a
    /// canceled PayPal reversal that reopened the order is not a refund.
    refunded: Option<bool>,
    /// The order's terminal cancel was a buyer-protection exit (§A3):
    /// `order.cancelled_terms_change` excludes the WHOLE order from
    /// `terminated_badly`, including any `refund.recorded_external` leg.
    terms_change_cancelled: Option<bool>,
    /// The order completed on server time (the `order_auto_complete`
    /// sweep), as opposed to a buyer review.
    auto_completed: Option<bool>,
    /// The buyer opened a cancel or return request on the order.
    buyer_disputed: Option<bool>,
    fulfillment: String,
    /// Who confirmed the pickup handover (`buyer` | `seller`), when one
    /// exists; NULL for shipped orders and unconfirmed pickups.
    handover_confirmed_by: Option<String>,
}

/// Computes and signs the weekly per-seller stat attestations (ratified D3:
/// median time-to-ship, completion rate — banded and
/// per-mille, never raw amounts). A seller is due when they have at least
/// one delivered order in the trailing window and no attestation newer than
/// the weekly cadence. Rows are stored for the Phase 3 attestor-homeserver
/// publisher; nothing is public yet.
pub async fn generate_due_stat_attestations(
    pool: &PgPool,
    attestor: &crate::attestor::Attestor,
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    let window_start = now - chrono::Duration::days(STAT_ATTESTATION_WINDOW_DAYS);
    let stale_before = now - chrono::Duration::days(STAT_ATTESTATION_INTERVAL_DAYS);

    let due_sellers: Vec<(String,)> = sqlx::query_as(
        "SELECT DISTINCT o.seller_pubky \
         FROM events e JOIN orders o ON e.aggregate_id = 'order:' || o.id::text \
         WHERE e.kind = 'fulfillment.delivered' AND e.occurred_at >= $1 AND e.occurred_at <= $2 \
           AND NOT EXISTS ( \
             SELECT 1 FROM seller_stat_attestations s \
             WHERE s.seller_pubky = o.seller_pubky AND s.created_at > $3)",
    )
    .bind(window_start)
    .bind(now)
    .bind(stale_before)
    .fetch_all(pool)
    .await?;

    let mut signed = 0u64;
    for (seller_pubky,) in due_sellers {
        // `receipt.issued` is the paid marker on the ORDER aggregate: it is
        // written in the same transaction as the payment confirmation,
        // exactly once per order (payment.confirmed lives on the payment
        // aggregate and is not visible in this per-order join).
        let per_order: Vec<SellerOrderStats> = sqlx::query_as(
            "SELECT \
               MIN(CASE WHEN e.kind = 'receipt.issued' THEN e.occurred_at END) AS paid_at, \
               MIN(CASE WHEN e.kind = 'fulfillment.shipped' THEN e.occurred_at END) AS shipped_at, \
               MIN(CASE WHEN e.kind = 'fulfillment.delivered' THEN e.occurred_at END) AS delivered_at, \
               BOOL_OR(e.kind = 'order.cancelled') AS cancelled, \
               (BOOL_OR(e.kind = 'refund.recorded_external') \
                AND o.state = 'refunded_external') AS refunded, \
               BOOL_OR(e.kind = 'order.cancelled_terms_change') AS terms_change_cancelled, \
               BOOL_OR(e.kind = 'order.completed') AS auto_completed, \
               BOOL_OR(e.kind IN ('order.cancel_requested', 'order.cancelled', \
                                  'order.cancelled_terms_change', 'return.requested')) \
                 AS buyer_disputed, \
               o.fulfillment AS fulfillment, \
               (SELECT h.confirmed_by FROM pickup_handovers h WHERE h.order_id = o.id) \
                 AS handover_confirmed_by \
             FROM orders o JOIN events e ON e.aggregate_id = 'order:' || o.id::text \
             WHERE o.seller_pubky = $1 AND e.occurred_at >= $2 AND e.occurred_at <= $3 \
             GROUP BY o.id",
        )
        .bind(&seller_pubky)
        .bind(window_start)
        .bind(now)
        .fetch_all(pool)
        .await?;

        // The confirming-actor rule (§A6): a pickup completion counts only
        // when the BUYER confirmed the handover, or when the order
        // auto-completed with no buyer cancel or return in the window. A
        // seller-unilateral confirm is never reputation-positive on its
        // own — the seller is paid at payment time, so a self-confirm that
        // also minted completion reputation would pay a fraudulent seller
        // twice. Shipped orders count on delivery, as today.
        let completed = per_order
            .iter()
            .filter(|order| {
                if order.delivered_at.is_none() {
                    return false;
                }
                if order.fulfillment != "pickup" {
                    return true;
                }
                order.handover_confirmed_by.as_deref() == Some("buyer")
                    || (order.auto_completed.unwrap_or(false)
                        && !order.buyer_disputed.unwrap_or(false))
            })
            .count() as i64;
        if completed < 1 {
            continue;
        }
        // `order.cancelled_terms_change` excludes the WHOLE order from
        // `terminated_badly` (§A3): a buyer can never ding the seller's
        // completion rate by exercising a buyer-protection exit, even when
        // a refund was recorded on the same order.
        let terminated_badly = per_order
            .iter()
            .filter(|order| {
                (order.cancelled.unwrap_or(false) || order.refunded.unwrap_or(false))
                    && !order.terms_change_cancelled.unwrap_or(false)
            })
            .count() as i64;
        let mut ship_hours: Vec<i64> = per_order
            .iter()
            .filter_map(|order| match (order.paid_at, order.shipped_at) {
                (Some(paid), Some(shipped)) if shipped >= paid => {
                    Some((shipped - paid).num_hours())
                }
                _ => None,
            })
            .collect();
        ship_hours.sort_unstable();
        let median_ship_hours = median(&ship_hours);

        let completion_rate_permille = completed * 1_000 / (completed + terminated_badly);
        let period_from = window_start.format("%Y-%m-%d").to_string();
        let period_to = now.format("%Y-%m-%d").to_string();

        // Banded count and per-mille rates, never raw counts or amounts
        // (design §7.2): exact GMV/volume stays private while remaining
        // rankable.
        let body = serde_json::json!({
            "v": 1,
            "attestor": attestor.pubky(),
            "seller": seller_pubky,
            "period": { "from": period_from, "to": period_to },
            "ordersCompletedBand": completed.ilog10().to_string(),
            "medianTimeToShipHours": median_ship_hours,
            "completionRatePermille": completion_rate_permille,
        });
        let jws = attestor.sign_seller_stats(&body);
        let inserted = sqlx::query(
            "INSERT INTO seller_stat_attestations \
             (id, seller_pubky, period_from, period_to, body, jws, created_at) \
             VALUES ($1, $2, $3::date, $4::date, $5, $6, $7) \
             ON CONFLICT (seller_pubky, period_to) DO NOTHING",
        )
        .bind(Uuid::new_v4())
        .bind(&seller_pubky)
        .bind(&period_from)
        .bind(&period_to)
        .bind(&body)
        .bind(&jws)
        .bind(now)
        .execute(pool)
        .await?;
        signed += inserted.rows_affected();
    }
    Ok(signed)
}

/// Median of a sorted slice, `None` when empty (an honest absence beats a
/// fabricated zero).
fn median(sorted: &[i64]) -> Option<i64> {
    if sorted.is_empty() {
        return None;
    }
    let middle = sorted.len() / 2;
    Some(if sorted.len().is_multiple_of(2) {
        (sorted[middle - 1] + sorted[middle]) / 2
    } else {
        sorted[middle]
    })
}

/// Spawns the periodic worker runtime used by the production binary. Each
/// process gets a unique holder id; multiple instances coordinate through
/// the lease table.
pub fn spawn(state: AppState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let holder = Uuid::new_v4();
        let interval = std::time::Duration::from_secs(state.config.worker_interval_seconds);
        loop {
            tokio::time::sleep(interval).await;
            let now = state.clock.now();
            match run_once(&state, holder, now).await {
                Ok(summary) => {
                    if summary != WorkerSummary::default() {
                        tracing::info!(
                            reservations_expired = summary.reservations_expired,
                            drops_transitioned = summary.drops_transitioned,
                            offers_expired = summary.offers_expired,
                            auctions_started = summary.auctions_started,
                            auctions_closed = summary.auctions_closed,
                            auction_close_failures = summary.auction_close_failures,
                            outbox_delivered = summary.outbox_delivered,
                            locks_completions_applied = summary.locks_completions_applied,
                            locks_snapshots_purged = summary.locks_snapshots_purged,
                            paykit_payments_applied = summary.paykit_payments_applied,
                            payment_windows_expired = summary.payment_windows_expired,
                            stat_attestations_signed = summary.stat_attestations_signed,
                            deliveries_assumed = summary.deliveries_assumed,
                            orders_auto_completed = summary.orders_auto_completed,
                            pickup_rows_resealed = summary.pickup_rows_resealed,
                            pickup_snapshots_purged = summary.pickup_snapshots_purged,
                            pickup_versions_purged = summary.pickup_versions_purged,
                            seller_windows_routed = summary.seller_windows_routed,
                            manual_review_sla_alerts = summary.manual_review_sla_alerts,
                            manual_reviews_abandoned = summary.manual_reviews_abandoned,
                            resolve_rows_delivered = summary.resolve_rows_delivered,
                            fx_samples_accepted = summary.fx_samples_accepted,
                            refusal_audit_rows_purged = summary.refusal_audit_rows_purged,
                            read_rate_buckets_purged = summary.read_rate_buckets_purged,
                            delivery_addresses_purged = summary.delivery_addresses_purged,
                            listings_tombstoned = summary.listings_tombstoned,
                            reviews_released = summary.reviews_released,
                            "worker pass completed"
                        );
                    }
                }
                Err(error) => tracing::error!(error = %error, "worker pass failed"),
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_window_sweeps_release_every_parked_unverified_completion() {
        for label in crate::locks::unverified::ALL {
            assert!(
                SWEEPABLE_PAYMENT.contains(&format!("'{label}'")),
                "{label} is missing from the sweep predicate"
            );
        }
        assert!(!SWEEPABLE_PAYMENT.contains("binding_mismatch"));
    }

    fn wallet_receipt(
        amount: Option<(&str, &str)>,
        txid: Option<&str>,
    ) -> crate::payments::SellerReceipt {
        let mut metadata = serde_json::Map::new();
        if let Some(txid) = txid {
            metadata.insert("txid".into(), serde_json::json!(txid));
        }
        crate::payments::SellerReceipt {
            receipt_id: "r".into(),
            app_id: "bitkit".into(),
            payment_request_id: "p".into(),
            payment_reference: "ref".into(),
            payment_endpoint_identifier: None,
            amount: amount.map(|(value, currency)| crate::payments::SellerReceiptAmount {
                value: value.into(),
                currency: currency.into(),
            }),
            metadata,
            issued_at: "2026-11-14T10:00:00Z".into(),
            stored_at: "2026-11-14T10:00:05Z".into(),
        }
    }

    #[test]
    fn a_wallet_receipt_pays_only_the_observed_money() {
        use serde_json::json;
        let btc =
            json!({"asset": "BTC", "txid": "aa", "observed_sats": 50_000, "amount_matched": true});
        let legacy = json!({"txid": "aa", "observed_sats": 50_000});
        let usdt = json!({"asset": "USDT", "txid": "aa", "observed_units": 12_500_000, "amount_matched": true});
        let no_figure = json!({"asset": "BTC", "txid": "aa", "observed_sats": null});
        // (case, Receipt amount and currency, Receipt txid, observation, pays)
        type Case<'a> = (
            &'a str,
            Option<(&'a str, &'a str)>,
            Option<&'a str>,
            &'a Value,
            bool,
        );
        let cases: &[Case] = &[
            ("same sats", Some(("50000", "SAT")), Some("aa"), &btc, true),
            (
                "same sats as btc",
                Some(("50000", "btc")),
                Some("aa"),
                &btc,
                true,
            ),
            (
                "no asset reads as BTC",
                Some(("50000", "SAT")),
                None,
                &legacy,
                true,
            ),
            (
                "different sats",
                Some(("49000", "SAT")),
                Some("aa"),
                &btc,
                false,
            ),
            ("no amount", None, Some("aa"), &btc, true),
            (
                "no txid in the Receipt",
                Some(("50000", "SAT")),
                None,
                &btc,
                true,
            ),
            (
                "another txid",
                Some(("50000", "SAT")),
                Some("bb"),
                &btc,
                false,
            ),
            (
                "the observed txid in upper case",
                Some(("50000", "SAT")),
                Some("AA"),
                &btc,
                true,
            ),
            (
                "a txid the observation lacks",
                Some(("50000", "SAT")),
                Some("aa"),
                &json!({"observed_sats": 50_000}),
                false,
            ),
            (
                "bitcoin as a decimal",
                Some(("0.0005", "BTC")),
                Some("aa"),
                &btc,
                false,
            ),
            (
                "a decimal with no observed figure",
                Some(("0.0005", "BTC")),
                Some("aa"),
                &no_figure,
                false,
            ),
            (
                "no observed figure",
                Some(("50000", "SAT")),
                Some("aa"),
                &no_figure,
                true,
            ),
            (
                "sats against USDT money",
                Some(("12500000", "SAT")),
                Some("aa"),
                &usdt,
                false,
            ),
            (
                "USDT against bitcoin money",
                Some(("50000", "usdt")),
                Some("aa"),
                &btc,
                false,
            ),
            (
                "unknown currency",
                Some(("50000", "EUR")),
                Some("aa"),
                &btc,
                false,
            ),
            (
                "same USDT millionths",
                Some(("12500000", "usdt")),
                Some("aa"),
                &usdt,
                true,
            ),
            (
                "different USDT millionths",
                Some(("12500001", "usdt")),
                Some("aa"),
                &usdt,
                false,
            ),
            (
                "amount not matched",
                Some(("50000", "SAT")),
                Some("aa"),
                &json!({"asset": "BTC", "txid": "aa", "observed_sats": 50_000, "amount_matched": false}),
                false,
            ),
            (
                "disappeared",
                Some(("50000", "SAT")),
                Some("aa"),
                &json!({"asset": "BTC", "txid": "aa", "observed_sats": 50_000, "disappeared": true}),
                false,
            ),
        ];
        for (name, amount, txid, observation, pays) in cases {
            assert_eq!(
                wallet_receipt_matches_observation(&wallet_receipt(*amount, *txid), observation),
                *pays,
                "{name}"
            );
        }
        // A `txid` that is not a string pays nothing.
        for txid in [json!(null), json!(170), json!({"value": "aa"})] {
            let mut receipt = wallet_receipt(Some(("50000", "SAT")), None);
            receipt.metadata.insert("txid".into(), txid.clone());
            assert!(
                !wallet_receipt_matches_observation(&receipt, &btc),
                "txid {txid}"
            );
        }
    }

    #[test]
    fn verify_usdt_transfer_fails_closed_without_required_units_and_gates_unfinalized_replacements()
    {
        use serde_json::json;

        let now = Utc::now();
        let mut order = crate::model::OrderRow::new_for_insert(
            Uuid::new_v4(),
            None,
            None,
            "buyer".into(),
            "seller".into(),
            true,
            json!([]),
            None,
            1_000,
            0,
            1_000,
            "USD".into(),
            2,
            Uuid::new_v4(),
            false,
            None,
            "shipping".into(),
            now,
            "listing".into(),
        );
        let original_tx = "0x1111111111111111111111111111111111111111111111111111111111111111";
        let replacement_tx = "0x2222222222222222222222222222222222222222222222222222222222222222";
        order.paykit_observation = Some(json!({ "asset": "USDT", "txid": original_tx }));

        // 0. While the original transfer has NOT been proven reverted (`pending`
        //    or `None`), a differently hashed transfer MUST NEVER classify as
        //    `Replacement` (it may be a second payment); it routes as
        //    `DifferentTransfer` preserving both hashes.
        let replacement_unfinalized = PaykitUsdtObservation {
            tx_hash: replacement_tx.into(),
            observed_units: Some(10_000_000),
            confirmations: 2,
            amount_matched: true,
            paid_on_time: true,
            finalized: false,
        };
        let replacement_finalized = PaykitUsdtObservation {
            finalized: true,
            ..replacement_unfinalized.clone()
        };
        let replacement_no_amount = PaykitUsdtObservation {
            observed_units: None,
            ..replacement_finalized.clone()
        };
        order.payment_finality = Some("pending".into());
        assert_eq!(
            verify_included_usdt_transfer(&order, &replacement_unfinalized),
            UsdtFinalityMatch::DifferentTransfer {
                original_txid: original_tx.into(),
                alternate_txid: replacement_tx.into(),
            }
        );
        assert_eq!(
            verify_finalized_usdt_transfer(&order, &replacement_finalized),
            UsdtFinalityMatch::DifferentTransfer {
                original_txid: original_tx.into(),
                alternate_txid: replacement_tx.into(),
            }
        );

        // 1. Only AFTER authoritative disappearance (`payment_finality == "reverted"`)
        //    is replacement verification evaluated, and missing required USDT units
        //    (both paykit_payment_amounts and payment_amount_minor are None) MUST
        //    still fail closed.
        order.payment_finality = Some("reverted".into());
        assert_eq!(
            verify_included_usdt_transfer(&order, &replacement_unfinalized),
            UsdtFinalityMatch::Rejected("missing_required_usdt_units")
        );
        assert_eq!(
            verify_finalized_usdt_transfer(&order, &replacement_finalized),
            UsdtFinalityMatch::Rejected("missing_required_usdt_units")
        );
        assert_eq!(
            verify_finalized_usdt_transfer(&order, &replacement_no_amount),
            UsdtFinalityMatch::Rejected("missing_required_usdt_units")
        );

        // 2. With offered USDT units set, a short or unmatched unfinalized
        //    replacement is rejected while a full-amount replacement is allowed
        //    only for included (pending) and rejected for finalized until final.
        order.paykit_payment_amounts = Some(
            OfferedAssets {
                btc_sats: None,
                usdt_units: Some(10_000_000),
            }
            .to_json(),
        );
        let short_unfinalized = PaykitUsdtObservation {
            observed_units: Some(5_000_000),
            amount_matched: false,
            ..replacement_unfinalized.clone()
        };
        assert_eq!(
            verify_included_usdt_transfer(&order, &short_unfinalized),
            UsdtFinalityMatch::Rejected("replacement_amount_not_matched")
        );
        let short_but_flagged_matched = PaykitUsdtObservation {
            observed_units: Some(5_000_000),
            amount_matched: true,
            ..replacement_unfinalized.clone()
        };
        assert_eq!(
            verify_included_usdt_transfer(&order, &short_but_flagged_matched),
            UsdtFinalityMatch::Rejected("replacement_differs_from_offer")
        );
        assert_eq!(
            verify_included_usdt_transfer(&order, &replacement_unfinalized),
            UsdtFinalityMatch::Replacement {
                replaced_txid: Some(original_tx.into()),
            }
        );
        assert_eq!(
            verify_finalized_usdt_transfer(&order, &replacement_unfinalized),
            UsdtFinalityMatch::Rejected("not_finalized")
        );
        assert_eq!(
            verify_finalized_usdt_transfer(&order, &replacement_finalized),
            UsdtFinalityMatch::Replacement {
                replaced_txid: Some(original_tx.into()),
            }
        );

        // 2b. A late exact-amount replacement (`paid_on_time = false`) after
        //     revert MUST NOT auto-promote as `Replacement` (included or
        //     finalized); it routes as `LateReplacement` for operator review.
        let late_replacement_unfinalized = PaykitUsdtObservation {
            paid_on_time: false,
            ..replacement_unfinalized.clone()
        };
        let late_replacement_finalized = PaykitUsdtObservation {
            paid_on_time: false,
            ..replacement_finalized.clone()
        };
        assert_eq!(
            verify_included_usdt_transfer(&order, &late_replacement_unfinalized),
            UsdtFinalityMatch::LateReplacement {
                replaced_txid: Some(original_tx.into()),
                replacement_txid: replacement_tx.into(),
            }
        );
        assert_eq!(
            verify_finalized_usdt_transfer(&order, &late_replacement_finalized),
            UsdtFinalityMatch::LateReplacement {
                replaced_txid: Some(original_tx.into()),
                replacement_txid: replacement_tx.into(),
            }
        );

        // 3. Strict 0x + 64 hex validation and all-zero sentinel rejection MUST
        //    run before BOTH Original and Replacement matching.
        let hex_orig = "0xabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcd";
        order.paykit_observation = Some(json!({ "asset": "USDT", "txid": hex_orig }));
        let upper_orig = PaykitUsdtObservation {
            tx_hash: format!(
                "0x{}",
                hex_orig.trim_start_matches("0x").to_ascii_uppercase()
            ),
            ..replacement_finalized.clone()
        };
        assert_eq!(
            verify_finalized_usdt_transfer(&order, &upper_orig),
            UsdtFinalityMatch::Original
        );

        for bad_hash in [
            "",
            "0x",
            "0xabcd",
            crate::refund_destination::ZERO_TRANSACTION_HASH,
            "0Xabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcd",
            "0xgggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggg",
        ] {
            // Even if orders.paykit_observation were somehow corrupted with the
            // same malformed hash, validation runs BEFORE Original matching.
            order.paykit_observation = Some(json!({ "asset": "USDT", "txid": bad_hash }));
            let malformed = PaykitUsdtObservation {
                tx_hash: bad_hash.into(),
                ..replacement_finalized.clone()
            };
            assert_eq!(
                verify_included_usdt_transfer(&order, &malformed),
                UsdtFinalityMatch::Rejected("invalid_tx_hash"),
                "bad hash {bad_hash:?} must fail included verification"
            );
            assert_eq!(
                verify_finalized_usdt_transfer(&order, &malformed),
                UsdtFinalityMatch::Rejected("invalid_tx_hash"),
                "bad hash {bad_hash:?} must fail finalized verification"
            );
        }
    }

    #[test]
    fn alternate_transfer_merge_retains_all_distinct_hashes_and_updates_status_in_place() {
        let now = Utc::now();
        let tx_b = "0x2222222222222222222222222222222222222222222222222222222222222222";
        let tx_c = "0x3333333333333333333333333333333333333333333333333333333333333333";

        let obs_b0 = PaykitUsdtObservation {
            tx_hash: tx_b.into(),
            observed_units: Some(137_000_000),
            confirmations: 0,
            amount_matched: true,
            paid_on_time: true,
            finalized: false,
        };
        let (alts, changed) = merge_alternate_transfers(Vec::new(), tx_b, &obs_b0, now);
        assert!(changed);
        assert_eq!(alts.len(), 1);
        assert_eq!(alts[0]["txid"], serde_json::json!(tx_b));
        assert_eq!(alts[0]["confirmations"], serde_json::json!(0));

        // Identical 0-conf re-poll is idempotent.
        let (alts, changed) = merge_alternate_transfers(alts, tx_b, &obs_b0, now);
        assert!(!changed);

        // B gaining inclusion (`confirmations: 1`) updates in place without duplicating.
        let obs_b1 = PaykitUsdtObservation {
            confirmations: 1,
            ..obs_b0.clone()
        };
        let (alts, changed) = merge_alternate_transfers(alts, tx_b, &obs_b1, now);
        assert!(changed);
        assert_eq!(alts.len(), 1);
        assert_eq!(alts[0]["confirmations"], serde_json::json!(1));

        // B finalizing updates in place; repeated finalized poll with higher confs is idempotent.
        let obs_bf = PaykitUsdtObservation {
            confirmations: 220,
            finalized: true,
            ..obs_b0.clone()
        };
        let (alts, changed) = merge_alternate_transfers(alts, tx_b, &obs_bf, now);
        assert!(changed);
        assert_eq!(alts[0]["finalized"], serde_json::json!(true));
        let obs_bf2 = PaykitUsdtObservation {
            confirmations: 230,
            ..obs_bf.clone()
        };
        let (alts, changed) = merge_alternate_transfers(alts, tx_b, &obs_bf2, now);
        assert!(!changed);

        // Distinct third transfer C appends while preserving B!
        let obs_c = PaykitUsdtObservation {
            tx_hash: tx_c.into(),
            ..obs_bf
        };
        let (alts, changed) = merge_alternate_transfers(alts, tx_c, &obs_c, now);
        assert!(changed);
        assert_eq!(alts.len(), 2);
        let wrapper = serde_json::json!({ "alternate_transfers": alts });
        let recorded = recorded_alternate_txids(&wrapper);
        assert_eq!(recorded, vec![tx_b.to_string(), tx_c.to_string()]);
    }
}
