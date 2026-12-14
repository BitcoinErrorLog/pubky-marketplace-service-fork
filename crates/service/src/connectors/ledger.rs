//! The order-push ledger: the state machine that makes at-least-once event
//! delivery produce at most one store order.
//!
//! `connector_order_push` has one row per `(seller, Pubky order, provider)`.
//! The states and their only transitions:
//!
//! ```text
//!   pending ──claim──► sending ──► created(external_id)
//!      ▲                  │  └────► quarantined(reason)
//!      └── rate limited ──┘
//!   sending ──lease lapses or outcome unknown──► sending (looked up first)
//!   quarantined ──seller retry──► sending (looked up first)
//! ```
//!
//! * `sending` is written, and committed, before the provider is called.
//! * A claim bumps `attempts`. Every write that ends a claim names the
//!   attempt number it holds and applies only while the row is still
//!   `sending` at that attempt, so a worker whose lease lapsed cannot
//!   overwrite the worker that took over.
//! * A claim of a row that was already `sending` (a crash, a timeout, an
//!   unknown outcome, or a seller retry) is flagged `lookup_first`: the
//!   worker asks the store whether the order exists before it pushes.
//! * `SELECT ... FOR UPDATE SKIP LOCKED` hands one row to one worker.
//! * Recording `created` also deletes the order's connector address
//!   envelope, in the same transaction, but only when the buyer shared it
//!   with this push's own store: one order can push to two stores, and the
//!   push to the other store must leave the envelope for the store that was
//!   chosen.
//! * A quarantined push takes its pending cancel and refund mirrors with it,
//!   in the same transaction (`settle_actions_of_quarantined_push`): they are
//!   set aside as `push_quarantined` and a seller retry of the push puts them
//!   back, or, when the order was cancelled before any push, dropped, because
//!   no store order can ever exist for them.
//!   The event handlers that queue a mirror lock the push rows they read
//!   (`FOR NO KEY UPDATE`), so each serialises with a quarantine or a retry of
//!   the same push: a mirror is never parked behind a push that has since
//!   moved on, and never left pending behind one that has been quarantined.
//! * A refund mirror is keyed on the refund record the order holds (amount,
//!   transaction id, `recorded_at`), so each recorded refund reaches the store
//!   once with its own amount. When a reversal is cancelled (`on_refund_reversed`)
//!   mirrors of earlier refunds that have not been sent are dropped, and ones
//!   that were sent raise a seller alert: no provider can retract a refund.
//! * Mirror actions of one store order run one at a time across worker
//!   replicas (`claim_next_action`: one in-flight action per push, by lease).
//! * Statements that change several actions at once lock them in id order
//!   (`LOCK_ACTIONS`), and the handlers lock a push's siblings in id order,
//!   so concurrent retry, quarantine and reversal never deadlock.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Postgres};
use uuid::Uuid;

use super::store::{raise_alert, truncate, AlertKind, ConnectionRow};

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct PushRow {
    pub id: Uuid,
    pub connection_id: Uuid,
    pub seller_pubky: String,
    pub pubky_order_id: Uuid,
    pub provider: String,
    pub state: String,
    pub external_id: Option<String>,
    pub quarantine_reason: Option<String>,
    pub attempts: i32,
    pub attempt_floor: i32,
    pub claim_generation: i64,
    pub next_attempt_at: DateTime<Utc>,
    pub lease_until: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub source_event_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl PushRow {
    /// Attempts consumed inside the current retry cycle (monotonic `attempts`
    /// minus the post-retry `attempt_floor`). Used for retry-budget limits,
    /// exponential backoff, and seller-facing views while raw `attempts` stays
    /// strictly monotonic across seller retries to prevent pre-0116 CAS ABA.
    pub fn effective_attempts(&self) -> i32 {
        (self.attempts - self.attempt_floor).max(0)
    }
}

pub const PUSH_COLUMNS: &str = "id, connection_id, seller_pubky, pubky_order_id, provider, \
     state, external_id, quarantine_reason, attempts, attempt_floor, claim_generation, next_attempt_at, \
     lease_until, last_error, source_event_id, created_at, updated_at";

fn prefixed(columns: &str, alias: &str) -> String {
    columns
        .split(',')
        .map(|column| format!("{alias}.{}", column.trim()))
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Debug, Clone)]
pub struct ClaimedPush {
    pub row: PushRow,
    /// The row was already `sending` when claimed: an earlier attempt may
    /// have reached the store, so look the order up before pushing.
    pub lookup_first: bool,
}

/// Quarantine reasons that are not faults: the push was withheld on
/// purpose. The Shop shows these as information, not as a to-do.
pub fn reason_is_informational(reason: &str) -> bool {
    matches!(reason, "order_cancelled_before_push" | "no_mapped_lines")
}

pub mod reason {
    pub const ORDER_CANCELLED_BEFORE_PUSH: &str = "order_cancelled_before_push";
    pub const ORDER_NOT_PAID: &str = "order_not_paid";
    pub const ORDER_NOT_FOUND: &str = "order_not_found";
    pub const UNMAPPED_VARIANT: &str = "unmapped_variant";
    /// No line of the order is mapped to this store: a Pubky-only sale, or a
    /// listing the seller has not linked to its store product yet. Not
    /// pushed; the seller gets a `listing_not_linked` alert naming the
    /// listings, so an unlinked store product is never missed silently.
    pub const NO_MAPPED_LINES: &str = "no_mapped_lines";
    pub const CONNECTION_UNAVAILABLE: &str = "connection_unavailable";
    pub const CREDENTIALS_REJECTED: &str = "credentials_rejected";
    pub const PROVIDER_REJECTED: &str = "provider_rejected";
    pub const MAX_ATTEMPTS_EXCEEDED: &str = "max_attempts_exceeded";
    pub const PAYMENT_NOT_FINAL: &str = "payment_not_final";
}

/// The `quarantine_reason` of a mirror action set aside because its push is
/// quarantined. A seller retry of the push puts these actions back.
pub const ACTION_PUSH_QUARANTINED: &str = "push_quarantined";

/// How a statement that changes several mirror actions at once takes their
/// row locks: in id order, in a CTE named `locked` that the statement then
/// joins on `a.id`. Every such statement (`settle_actions_of_quarantined_push`,
/// `drop_actions_of_pushes`, `retry_push`, `on_refund_reversed`) uses it, so
/// two of them can never each hold a row the other wants.
const LOCK_ACTIONS: &str = "ORDER BY a.id FOR UPDATE OF a";

/// A push that a cancel or refund can still be mirrored onto: one that has
/// created, or may yet create, a store order, on a connection that has not
/// been disconnected (a disconnect deletes the credential, so nothing of that
/// push can ever run). A push set aside because the order was cancelled
/// before it was sent is not: no store order exists and a retry is withheld
/// again. Expects the push aliased as `p`.
const MIRRORABLE_PUSH: &str = "((p.state IN ('pending', 'sending', 'created') \
     OR (p.state = 'quarantined' AND p.quarantine_reason <> 'order_cancelled_before_push')) \
     AND EXISTS (SELECT 1 FROM connector_connections c \
                 WHERE c.id = p.connection_id AND c.status <> 'disconnected'))";

/// Adds the ledger row for an order, once. Returns whether this call
/// created it; a duplicate delivery of the same event creates nothing.
pub async fn enqueue_push<'e, E>(
    executor: E,
    now: DateTime<Utc>,
    connection: &ConnectionRow,
    pubky_order_id: Uuid,
    source_event_id: Option<Uuid>,
) -> Result<bool, sqlx::Error>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let inserted = sqlx::query(
        "INSERT INTO connector_order_push \
         (id, connection_id, seller_pubky, pubky_order_id, provider, state, attempts, \
          next_attempt_at, source_event_id, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, 'pending', 0, $6, $7, $6, $6) \
         ON CONFLICT (seller_pubky, pubky_order_id, provider) DO NOTHING",
    )
    .bind(Uuid::new_v4())
    .bind(connection.id)
    .bind(&connection.seller_pubky)
    .bind(pubky_order_id)
    .bind(&connection.provider)
    .bind(now)
    .bind(source_event_id)
    .execute(executor)
    .await?
    .rows_affected();
    Ok(inserted == 1)
}

/// Hands the next due push to the caller, as `sending`, in its own committed
/// statement. Only providers in `providers` are claimed, and orders whose
/// USDT payment finality is still `pending` or `reverted` are deferred until
/// finality settles.
pub async fn claim_next_push(
    pool: &PgPool,
    now: DateTime<Utc>,
    lease: std::time::Duration,
    providers: &[String],
) -> Result<Option<ClaimedPush>, sqlx::Error> {
    Ok(claim_due_pushes(pool, now, lease, providers, 1)
        .await?
        .into_iter()
        .next())
}

/// Claims up to `limit` due pushes as `sending` in one committed statement,
/// skipping orders whose USDT payment is not yet final (`pending` or
/// `reverted`) so unfinalized USDT orders are never pushed to stores.
pub async fn claim_due_pushes(
    pool: &PgPool,
    now: DateTime<Utc>,
    lease: std::time::Duration,
    providers: &[String],
    limit: usize,
) -> Result<Vec<ClaimedPush>, sqlx::Error> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let lease_until = super::config::after(now, lease);
    let claimed: Vec<(PushRow, String)> = sqlx::query(&format!(
        "WITH due AS ( \
             SELECT p.id, p.state AS prior_state \
             FROM connector_order_push p \
             LEFT JOIN orders o ON o.id = p.pubky_order_id \
             WHERE p.provider = ANY($3) \
               AND ((p.state = 'pending' AND p.next_attempt_at <= $1) \
                    OR (p.state = 'sending' AND p.lease_until <= $1)) \
               AND (o.payment_finality IS NULL \
                    OR o.payment_finality NOT IN ('pending', 'reverted')) \
               AND ((o.payment_method IS DISTINCT FROM 'usdt' \
                     AND o.payment_asset IS DISTINCT FROM 'USDT' \
                     AND COALESCE(o.paykit_observation->>'asset', '') <> 'USDT' \
                     AND NOT (o.paykit_second_rail_at IS NOT NULL AND o.payment_asset IS NULL) \
                     AND NOT (o.payment_method = 'paykit' AND o.payment_asset IS NULL \
                              AND o.paykit_asset IS NOT NULL \
                              AND o.paykit_asset NOT IN ('USD', 'BTC'))) \
                    OR o.payment_finality = 'final') \
             ORDER BY COALESCE(p.lease_until, p.next_attempt_at), p.id \
             FOR UPDATE OF p SKIP LOCKED LIMIT $4 \
         ) \
         UPDATE connector_order_push p \
         SET state = 'sending', \
             claim_generation = p.claim_generation + 1, \
             attempts = CASE \
                 WHEN p.state = 'sending' \
                      AND p.lease_until IS NOT NULL \
                      AND p.lease_until <= $1 \
                      AND p.claim_generation > 0 \
                      AND p.unstarted_claim_attempts = p.attempts \
                 THEN p.attempts \
                 ELSE p.attempts + 1 \
             END, \
             unstarted_claim_attempts = CASE \
                 WHEN p.state = 'sending' \
                      AND p.lease_until IS NOT NULL \
                      AND p.lease_until <= $1 \
                      AND p.claim_generation > 0 \
                      AND p.unstarted_claim_attempts = p.attempts \
                 THEN p.attempts \
                 ELSE p.attempts + 1 \
             END, \
             lease_until = $2, updated_at = $1 \
         FROM due WHERE p.id = due.id \
         RETURNING {}, due.prior_state",
        prefixed(PUSH_COLUMNS, "p")
    ))
    .bind(now)
    .bind(lease_until)
    .bind(providers)
    .bind(i64::try_from(limit).unwrap_or(i64::MAX))
    .try_map(|row: sqlx::postgres::PgRow| {
        use sqlx::FromRow;
        Ok((
            PushRow::from_row(&row)?,
            sqlx::Row::try_get(&row, "prior_state")?,
        ))
    })
    .fetch_all(pool)
    .await?;
    Ok(claimed
        .into_iter()
        .map(|(row, prior)| ClaimedPush {
            lookup_first: prior == "sending",
            row,
        })
        .collect())
}

/// Marks a claimed push as having started real remote processing right after
/// its pre-provider lease guard passes (clearing `unstarted_claim_attempts`
/// without incrementing `attempts` a second time), fenced by
/// `(claim_generation, attempts)`. Returns `false` if another worker already
/// reclaimed the push.
pub async fn mark_push_attempt_started(
    pool: &PgPool,
    claim: &mut PushRow,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let changed = sqlx::query(
        "UPDATE connector_order_push \
         SET unstarted_claim_attempts = NULL, updated_at = $4 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3",
    )
    .bind(claim.id)
    .bind(claim.claim_generation)
    .bind(claim.attempts)
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    if changed == 1 {
        claim.updated_at = now;
        Ok(true)
    } else {
        Ok(false)
    }
}

/// Marks a claimed push as having started real remote processing and
/// monotonically renews `lease_until` to at least `lease_until` only while the
/// existing lease has not already lapsed (`lease_until > now`), returning
/// `true` and updating `claim.lease_until` with the persisted deadline when
/// the claim is still owned. Callers must recheck both the pre-write lease
/// deadline and `claim.lease_until` against `provider_timeout` after awaiting
/// this write in case SQL lock contention elapsed past the prior lease or
/// consumed the renewed window before the remote create begins.
pub async fn mark_push_attempt_started_with_lease(
    pool: &PgPool,
    claim: &mut PushRow,
    lease_until: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let persisted_lease: Option<DateTime<Utc>> = sqlx::query_scalar(
        "UPDATE connector_order_push \
         SET unstarted_claim_attempts = NULL, \
             lease_until = GREATEST(COALESCE(lease_until, $5), $5), \
             updated_at = $4 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3 \
           AND lease_until > $4 \
         RETURNING lease_until",
    )
    .bind(claim.id)
    .bind(claim.claim_generation)
    .bind(claim.attempts)
    .bind(now)
    .bind(lease_until)
    .fetch_optional(pool)
    .await?;
    if let Some(until) = persisted_lease {
        claim.lease_until = Some(until);
        claim.updated_at = now;
        Ok(true)
    } else {
        Ok(false)
    }
}

/// Releases a push claim that cleared `unstarted_claim_attempts` but yielded
/// before invoking `provider.push_order` because the post-write lease check
/// showed the prior lease elapsed or less than `provider_timeout` remained.
/// Preserves the retry budget without violating migration 0116's monotonic
/// `attempt_floor` trigger:
/// - When `lookup_first` is true (`state = 'sending'`), restores
///   `unstarted_claim_attempts = attempts` and sets `lease_until = retry_at`
///   so the next claim preserves lookup-first recovery and reuses `attempts`
///   without incrementing or decrementing it.
/// - When `lookup_first` is false (`state = 'pending'`), atomically restores
///   `unstarted_claim_attempts = attempts` and refunds `attempts` back to
///   `GREATEST(attempts - 1, attempt_floor)` inside one transaction.
pub async fn yield_started_push_before_send(
    pool: &PgPool,
    claim: &PushRow,
    lookup_first: bool,
    retry_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    if lookup_first {
        let changed = sqlx::query(
            "UPDATE connector_order_push \
             SET unstarted_claim_attempts = attempts, \
                 lease_until = $4, updated_at = $5 \
             WHERE id = $1 AND state = 'sending' \
               AND claim_generation = $2 AND attempts = $3",
        )
        .bind(claim.id)
        .bind(claim.claim_generation)
        .bind(claim.attempts)
        .bind(retry_at)
        .bind(now)
        .execute(pool)
        .await?
        .rows_affected();
        return Ok(changed == 1);
    }

    let mut tx = pool.begin().await?;
    let restored = sqlx::query(
        "UPDATE connector_order_push \
         SET unstarted_claim_attempts = attempts \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3",
    )
    .bind(claim.id)
    .bind(claim.claim_generation)
    .bind(claim.attempts)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if restored != 1 {
        tx.rollback().await?;
        return Ok(false);
    }
    let changed = sqlx::query(
        "UPDATE connector_order_push \
         SET state = 'pending', \
             attempts = GREATEST(attempts - 1, attempt_floor), \
             unstarted_claim_attempts = NULL, \
             lease_until = NULL, \
             next_attempt_at = $4, updated_at = $5 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3 \
           AND unstarted_claim_attempts = $3",
    )
    .bind(claim.id)
    .bind(claim.claim_generation)
    .bind(claim.attempts)
    .bind(retry_at)
    .bind(now)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(changed == 1)
}

/// Returns a claimed push back to `pending` while refunding its unstarted
/// claim attempt when its order's USDT payment finality reverted between claim
/// and build or when a fresh claim yields before calling `push_order`. Fenced
/// strictly by `(claim_generation, attempts, unstarted_claim_attempts = attempts)`.
pub async fn defer_push_without_attempt(
    pool: &PgPool,
    claim: &PushRow,
    retry_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let changed = sqlx::query(
        "UPDATE connector_order_push \
         SET state = 'pending', \
             attempts = GREATEST(attempts - 1, attempt_floor), \
             unstarted_claim_attempts = NULL, \
             lease_until = NULL, \
             next_attempt_at = $4, updated_at = $5 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3 \
           AND unstarted_claim_attempts = $3",
    )
    .bind(claim.id)
    .bind(claim.claim_generation)
    .bind(claim.attempts)
    .bind(retry_at)
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(changed == 1)
}

/// Releases an unstarted `lookup_first` push claim while refunding its
/// pre-charged attempt and keeping `state = 'sending'` (with
/// `lease_until = retry_at` and `updated_at = now`) so the next claim
/// preserves lookup-first recovery for any earlier ambiguous send. Fenced
/// strictly by `(claim_generation, attempts, unstarted_claim_attempts = attempts)`.
pub async fn release_unstarted_sending_push(
    pool: &PgPool,
    claim: &PushRow,
    retry_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let changed = sqlx::query(
        "UPDATE connector_order_push \
         SET attempts = GREATEST(attempts - 1, attempt_floor), \
             unstarted_claim_attempts = NULL, \
             lease_until = $4, updated_at = $5 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3 \
           AND unstarted_claim_attempts = $3",
    )
    .bind(claim.id)
    .bind(claim.claim_generation)
    .bind(claim.attempts)
    .bind(retry_at)
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(changed == 1)
}

/// The attempt succeeded: the store holds the order. The order's connector
/// address envelope is deleted in the same transaction when the buyer shared
/// it with this push's store, and a `listing_not_linked` alert the order
/// raised on this connection is resolved: its listing is linked now.
pub async fn mark_created(
    pool: &PgPool,
    claim: &PushRow,
    external_id: &str,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let changed = sqlx::query(
        "UPDATE connector_order_push SET state = 'created', external_id = $4, lease_until = NULL, \
         unstarted_claim_attempts = NULL, last_error = NULL, updated_at = $5 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3",
    )
    .bind(claim.id)
    .bind(claim.claim_generation)
    .bind(claim.attempts)
    .bind(external_id)
    .bind(now)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if changed == 1 {
        delete_address_envelope(&mut *tx, claim.pubky_order_id, claim.connection_id).await?;
        sqlx::query(
            "UPDATE connector_alerts SET resolved_at = $3 \
             WHERE pubky_order_id = $1 AND connection_id = $2 \
               AND kind = 'listing_not_linked' AND resolved_at IS NULL",
        )
        .bind(claim.pubky_order_id)
        .bind(claim.connection_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(changed == 1)
}

/// Clears the connector address envelope of an order, only when it was shared
/// with `connection_id`'s store: the order's share domain is the connection's
/// shop and the envelope is sealed to the connection's recipient key. A push
/// to any other store of the same order neither opens nor deletes it. The
/// consent columns stay: they are the record that the buyer opted in.
pub async fn delete_address_envelope<'e, E>(
    executor: E,
    pubky_order_id: Uuid,
    connection_id: Uuid,
) -> Result<u64, sqlx::Error>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    Ok(sqlx::query(
        "UPDATE orders SET connector_address_envelope = NULL, connector_key_id = NULL \
         WHERE id = $1 AND connector_address_envelope IS NOT NULL \
           AND EXISTS ( \
               SELECT 1 FROM connector_connections c \
               JOIN connector_recipient_keys k ON k.connection_id = c.id \
               WHERE c.id = $2 AND c.shop = orders.connector_share_domain \
                 AND k.key_id = orders.connector_key_id)",
    )
    .bind(pubky_order_id)
    .bind(connection_id)
    .execute(executor)
    .await?
    .rows_affected())
}

/// The push can never succeed as it stands. Sets the row aside with a
/// reason and raises the seller alert in the same transaction.
pub async fn quarantine_push(
    pool: &PgPool,
    claim: &PushRow,
    connection: &ConnectionRow,
    reason: &str,
    detail: &str,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let changed = sqlx::query(
        "UPDATE connector_order_push SET state = 'quarantined', quarantine_reason = $4, \
         lease_until = NULL, unstarted_claim_attempts = NULL, last_error = $5, updated_at = $6 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3",
    )
    .bind(claim.id)
    .bind(claim.claim_generation)
    .bind(claim.attempts)
    .bind(reason)
    .bind(truncate(detail, 500))
    .bind(now)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if changed == 1 {
        settle_actions_of_quarantined_push(&mut tx, claim.id, reason, now).await?;
    }
    if changed == 1 && !reason_is_informational(reason) {
        raise_alert(
            &mut *tx,
            now,
            connection,
            AlertKind::PushQuarantined,
            Some(claim.pubky_order_id),
            &format!("{reason}: {detail}"),
            &format!("push|{}|{reason}|{}", claim.id, claim.attempts),
        )
        .await?;
    }
    if changed == 1 && reason == self::reason::NO_MAPPED_LINES {
        raise_alert(
            &mut *tx,
            now,
            connection,
            AlertKind::ListingNotLinked,
            Some(claim.pubky_order_id),
            detail,
            &format!("listing-not-linked|{}", claim.id),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(changed == 1)
}

/// Resolves the pending mirror actions of a push that was just quarantined,
/// in the quarantine's transaction. None of them can run: the worker claims an
/// action only once its push is `created`.
///
/// * The order was cancelled before any push: no store order exists or can,
///   so there is nothing to mirror and the actions are dropped.
/// * Any other reason: the actions are set aside as `push_quarantined`, which
///   the seller sees on the push next to its own quarantine, and `retry_push`
///   puts them back. A retry may find the order already in the store, and the
///   cancel or refund must then reach it.
async fn settle_actions_of_quarantined_push<'c>(
    tx: &mut sqlx::Transaction<'c, Postgres>,
    push_id: Uuid,
    reason: &str,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    if reason == self::reason::ORDER_CANCELLED_BEFORE_PUSH {
        drop_actions_of_pushes(tx, &[push_id]).await
    } else {
        sqlx::query(&format!(
            "WITH locked AS ( \
                 SELECT a.id FROM connector_order_actions a \
                 WHERE a.push_id = $1 AND a.state = 'pending' {LOCK_ACTIONS}) \
             UPDATE connector_order_actions a SET state = 'quarantined', \
                 quarantine_reason = $2, lease_until = NULL, updated_at = $3 \
             FROM locked WHERE a.id = locked.id AND a.state = 'pending'"
        ))
        .bind(push_id)
        .bind(ACTION_PUSH_QUARANTINED)
        .bind(now)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }
}

async fn drop_actions_of_pushes<'c>(
    tx: &mut sqlx::Transaction<'c, Postgres>,
    push_ids: &[Uuid],
) -> Result<(), sqlx::Error> {
    sqlx::query(&format!(
        "WITH locked AS ( \
             SELECT a.id FROM connector_order_actions a \
             WHERE a.push_id = ANY($1) AND a.state = 'pending' {LOCK_ACTIONS}) \
         DELETE FROM connector_order_actions a USING locked \
         WHERE a.id = locked.id AND a.state = 'pending'"
    ))
    .bind(push_ids)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The store did not apply the request (rate limited): try again later,
/// without a lookup.
pub async fn release_to_pending(
    pool: &PgPool,
    claim: &PushRow,
    retry_at: DateTime<Utc>,
    error: &str,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let changed = sqlx::query(
        "UPDATE connector_order_push SET state = 'pending', lease_until = NULL, \
         unstarted_claim_attempts = NULL, next_attempt_at = $4, last_error = $5, updated_at = $6 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3",
    )
    .bind(claim.id)
    .bind(claim.claim_generation)
    .bind(claim.attempts)
    .bind(retry_at)
    .bind(truncate(error, 500))
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(changed == 1)
}

/// The outcome is unknown: leave the row `sending` until `retry_at`, when
/// the next claim looks the order up first.
pub async fn release_unknown(
    pool: &PgPool,
    claim: &PushRow,
    retry_at: DateTime<Utc>,
    error: &str,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let changed = sqlx::query(
        "UPDATE connector_order_push SET lease_until = $4, unstarted_claim_attempts = NULL, \
         last_error = $5, updated_at = $6 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3",
    )
    .bind(claim.id)
    .bind(claim.claim_generation)
    .bind(claim.attempts)
    .bind(retry_at)
    .bind(truncate(error, 500))
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(changed == 1)
}

#[derive(Debug, PartialEq, Eq)]
pub enum RetryOutcome {
    Queued(Box<PushView>),
    NotFound,
    /// Only a quarantined push can be retried.
    NotQuarantined(String),
}

/// A seller's retry of a quarantined push. The row goes back to `sending`
/// with an expired lease, so the next claim looks the order up before it
/// pushes: the quarantine may have followed an attempt that reached the
/// store.
pub async fn retry_push(
    pool: &PgPool,
    connection_id: Uuid,
    pubky_order_id: Uuid,
    now: DateTime<Utc>,
) -> Result<RetryOutcome, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let queued: Option<PushRow> = sqlx::query_as(&format!(
        "UPDATE connector_order_push SET state = 'sending', quarantine_reason = NULL, \
         attempt_floor = attempts + 1, attempts = attempts + 1, \
         unstarted_claim_attempts = NULL, claim_generation = claim_generation + 1, \
         lease_until = $3, next_attempt_at = $3, last_error = NULL, updated_at = $3 \
         WHERE connection_id = $1 AND pubky_order_id = $2 AND state = 'quarantined' \
         RETURNING {PUSH_COLUMNS}"
    ))
    .bind(connection_id)
    .bind(pubky_order_id)
    .bind(now)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(row) = &queued {
        sqlx::query(&format!(
            "WITH locked AS ( \
                 SELECT a.id FROM connector_order_actions a \
                 WHERE a.push_id = $1 AND a.state = 'quarantined' \
                   AND a.quarantine_reason = $2 {LOCK_ACTIONS}) \
             UPDATE connector_order_actions a SET state = 'pending', quarantine_reason = NULL, \
                 attempt_floor = a.attempts + 1, attempts = a.attempts + 1, \
                 unstarted_claim_attempts = NULL, \
                 claim_generation = a.claim_generation + 1, \
                 next_attempt_at = $3, last_error = NULL, updated_at = $3 \
             FROM locked WHERE a.id = locked.id AND a.state = 'quarantined'"
        ))
        .bind(row.id)
        .bind(ACTION_PUSH_QUARANTINED)
        .bind(now)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    if let Some(row) = queued {
        let view = PushView::from_row(pool, row).await?;
        return Ok(RetryOutcome::Queued(Box::new(view)));
    }
    let state: Option<String> = sqlx::query_scalar(
        "SELECT state FROM connector_order_push WHERE connection_id = $1 AND pubky_order_id = $2",
    )
    .bind(connection_id)
    .bind(pubky_order_id)
    .fetch_optional(pool)
    .await?;
    Ok(match state {
        Some(state) => RetryOutcome::NotQuarantined(state),
        None => RetryOutcome::NotFound,
    })
}

/// A new event cancelled the order. A push that has not started is set
/// aside, and any mirror already queued for it is dropped: no store order
/// exists. A created push gets a cancel action; so does a push in flight,
/// which runs once the push resolves to `created`, and a quarantined one,
/// which the cancel waits on until a seller retry (the retry may find the
/// order in the store).
pub async fn on_order_cancelled<'c>(
    tx: &mut sqlx::Transaction<'c, Postgres>,
    now: DateTime<Utc>,
    pubky_order_id: Uuid,
    reason: &str,
    source_event_id: Uuid,
) -> Result<(), sqlx::Error> {
    let set_aside: Vec<Uuid> = sqlx::query_scalar(
        "UPDATE connector_order_push SET state = 'quarantined', quarantine_reason = $2, \
         last_error = NULL, updated_at = $3 \
         WHERE pubky_order_id = $1 AND state = 'pending' RETURNING id",
    )
    .bind(pubky_order_id)
    .bind(self::reason::ORDER_CANCELLED_BEFORE_PUSH)
    .bind(now)
    .fetch_all(&mut **tx)
    .await?;
    drop_actions_of_pushes(tx, &set_aside).await?;
    sqlx::query(&format!(
        "INSERT INTO connector_order_actions \
         (id, push_id, kind, action_key, state, quarantine_reason, payload, attempts, \
          next_attempt_at, source_event_id, created_at, updated_at) \
         SELECT md5(p.id::text || '|cancel|cancel')::uuid, p.id, 'cancel', 'cancel', \
                CASE WHEN p.state = 'quarantined' THEN 'quarantined' ELSE 'pending' END, \
                CASE WHEN p.state = 'quarantined' THEN $5::text END, \
                $2, 0, $3, $4, $3, $3 \
         FROM connector_order_push p \
         WHERE p.pubky_order_id = $1 AND p.state IN ('created', 'sending', 'quarantined') \
           AND {MIRRORABLE_PUSH} \
         ORDER BY p.id FOR NO KEY UPDATE OF p \
         ON CONFLICT (push_id, kind, action_key) DO NOTHING"
    ))
    .bind(pubky_order_id)
    .bind(serde_json::json!({ "reason": reason }))
    .bind(now)
    .bind(source_event_id)
    .bind(ACTION_PUSH_QUARANTINED)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Whether a refund recorded on the order has a push to be mirrored onto.
pub async fn has_mirrorable_push<'c>(
    tx: &mut sqlx::Transaction<'c, Postgres>,
    pubky_order_id: Uuid,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(&format!(
        "SELECT EXISTS (SELECT 1 FROM connector_order_push p \
         WHERE p.pubky_order_id = $1 AND {MIRRORABLE_PUSH})"
    ))
    .bind(pubky_order_id)
    .fetch_one(&mut **tx)
    .await
}

/// A refund was recorded on the Pubky order: mirror it, once per refund
/// event, onto every push that created or may create a store order: one
/// still `pending` or in flight queues it for after the creation, one
/// quarantined holds it set aside until a seller retry.
pub async fn on_refund_recorded<'c>(
    tx: &mut sqlx::Transaction<'c, Postgres>,
    now: DateTime<Utc>,
    pubky_order_id: Uuid,
    refund_key: &str,
    payload: &Value,
    source_event_id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(&format!(
        "INSERT INTO connector_order_actions \
         (id, push_id, kind, action_key, state, quarantine_reason, payload, attempts, \
          next_attempt_at, source_event_id, created_at, updated_at) \
         SELECT md5(p.id::text || '|refund|' || $2::text)::uuid, p.id, 'refund', $2, \
                CASE WHEN p.state = 'quarantined' THEN 'quarantined' ELSE 'pending' END, \
                CASE WHEN p.state = 'quarantined' THEN $6::text END, \
                $3, 0, $4, $5, $4, $4 \
         FROM connector_order_push p \
         WHERE p.pubky_order_id = $1 AND {MIRRORABLE_PUSH} \
         ORDER BY p.id FOR NO KEY UPDATE OF p \
         ON CONFLICT (push_id, kind, action_key) DO NOTHING"
    ))
    .bind(pubky_order_id)
    .bind(refund_key)
    .bind(payload)
    .bind(now)
    .bind(source_event_id)
    .bind(ACTION_PUSH_QUARANTINED)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// What `on_refund_reversed` did with the mirrors of earlier refunds.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ReversalOutcome {
    /// Mirrors that had not been sent and were dropped.
    pub dropped: u64,
    /// Mirrors sent or in flight, each now with a seller alert.
    pub flagged: u64,
}

/// A refund Pubky had recorded was reversed or reduced: the order's current
/// refund (`current_key`, `None` when it holds none) replaces the ones
/// before it. A mirror of an earlier refund that has not reached the store is
/// dropped. One that has, or may have, cannot be unwound (no provider can
/// retract a recorded refund), so the seller gets a `refund_reversed_after_mirror`
/// alert to correct the store's books. A mirror quarantined for its own reason
/// was never applied and keeps its own alert.
pub async fn on_refund_reversed<'c>(
    tx: &mut sqlx::Transaction<'c, Postgres>,
    now: DateTime<Utc>,
    pubky_order_id: Uuid,
    current_key: Option<&str>,
) -> Result<ReversalOutcome, sqlx::Error> {
    let dropped = sqlx::query(&format!(
        "WITH locked AS ( \
             SELECT a.id FROM connector_order_actions a \
             JOIN connector_order_push p ON p.id = a.push_id \
             WHERE p.pubky_order_id = $1 AND a.kind = 'refund' \
               AND ($2::text IS NULL OR a.action_key <> $2) \
               AND (a.state = 'pending' \
                    OR (a.state = 'quarantined' AND a.quarantine_reason = $3)) \
             {LOCK_ACTIONS}) \
         DELETE FROM connector_order_actions a USING locked \
         WHERE a.id = locked.id \
           AND (a.state = 'pending' \
                OR (a.state = 'quarantined' AND a.quarantine_reason = $3))"
    ))
    .bind(pubky_order_id)
    .bind(current_key)
    .bind(ACTION_PUSH_QUARANTINED)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    let applied: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "SELECT a.id, p.connection_id FROM connector_order_actions a \
         JOIN connector_order_push p ON p.id = a.push_id \
         WHERE p.pubky_order_id = $1 AND a.kind = 'refund' \
           AND ($2::text IS NULL OR a.action_key <> $2) \
           AND a.state IN ('sending', 'done') \
         ORDER BY a.created_at, a.id",
    )
    .bind(pubky_order_id)
    .bind(current_key)
    .fetch_all(&mut **tx)
    .await?;
    let flagged = applied.len() as u64;
    for (action_id, connection_id) in applied {
        let connection: Option<ConnectionRow> = sqlx::query_as(&format!(
            "SELECT {} FROM connector_connections WHERE id = $1",
            super::store::CONNECTION_COLUMNS
        ))
        .bind(connection_id)
        .fetch_optional(&mut **tx)
        .await?;
        let Some(connection) = connection else {
            continue;
        };
        raise_alert(
            &mut **tx,
            now,
            &connection,
            AlertKind::RefundReversedAfterMirror,
            Some(pubky_order_id),
            "A refund Pubky mirrored to the store was reversed or reduced in Pubky. \
             The store may still show the earlier amount; correct it there.",
            &format!("refund_reversed|{action_id}"),
        )
        .await?;
    }
    Ok(ReversalOutcome { dropped, flagged })
}

// === Order actions (cancel and refund mirrors) ===============================

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ActionRow {
    pub id: Uuid,
    pub push_id: Uuid,
    pub kind: String,
    pub action_key: String,
    pub state: String,
    pub payload: Value,
    pub attempts: i32,
    pub attempt_floor: i32,
    pub claim_generation: i64,
    pub next_attempt_at: DateTime<Utc>,
    pub lease_until: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub quarantine_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl ActionRow {
    /// Attempts consumed inside the current retry cycle (monotonic `attempts`
    /// minus the post-retry `attempt_floor`).
    pub fn effective_attempts(&self) -> i32 {
        (self.attempts - self.attempt_floor).max(0)
    }
}

const ACTION_COLUMNS: &str = "id, push_id, kind, action_key, state, payload, attempts, \
     attempt_floor, claim_generation, next_attempt_at, lease_until, last_error, \
     quarantine_reason, created_at, updated_at";

/// The next due action whose push has created the store order, and only when
/// no other action of that push is in flight.
///
/// Mirrors of one store order run one at a time, across every worker replica:
/// a refund mirror reads the store's refunded total, then writes the
/// difference, and two of them interleaved would both read the same total and
/// both write. "In flight" is the existing lease: a sibling `sending` with an
/// unexpired `lease_until`. A sibling whose lease has lapsed (its worker
/// died, or its call ran past the lease) does not block, and whoever claims
/// next re-reads the store's total before it writes, so the difference rule
/// stays idempotent across a crash mid-call.
///
/// The claim is one short transaction. It row-locks the action and its push
/// (`FOR NO KEY UPDATE ... SKIP LOCKED`, so a claimant never waits, and two
/// claimants of one push exclude each other), then checks for an in-flight
/// sibling in a **new statement**, whose snapshot sees every claim committed
/// before the lock was won. Checking in the locking statement itself would use
/// the statement's older snapshot and could miss a claim that committed in
/// between. A push found busy is set aside for this call and the next due
/// action of another push is tried. The push lock is released at commit, so
/// event handlers and retries that lock the push are held up only for the
/// Claims up to `limit` due mirror actions across distinct `push_id`s in one
/// transaction, preserving at most one action in flight per push.
pub async fn claim_due_actions(
    pool: &PgPool,
    now: DateTime<Utc>,
    lease: std::time::Duration,
    providers: &[String],
    limit: usize,
) -> Result<Vec<(ActionRow, PushRow)>, sqlx::Error> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let lease_until = super::config::after(now, lease);
    let mut tx = pool.begin().await?;
    let mut claimed = Vec::with_capacity(limit);
    let mut seen_pushes: Vec<Uuid> = Vec::new();
    while claimed.len() < limit {
        // Fetch a window of distinct candidate pushes larger than `limit` so
        // skipping a locked push or locked pending action (e.g. a concurrent
        // refund reversal) still advances to other stores' ready orders in the
        // same call.
        let batch_fetch = i64::try_from((limit - claimed.len()).max(8)).unwrap_or(8);
        let candidates: Vec<(Uuid, Uuid)> = sqlx::query_as(
            "SELECT id, push_id FROM ( \
                 SELECT DISTINCT ON (a.push_id) a.id, a.push_id, a.next_attempt_at \
                 FROM connector_order_actions a \
                 JOIN connector_order_push p ON p.id = a.push_id \
                 WHERE p.state = 'created' AND p.provider = ANY($2) \
                   AND NOT (a.push_id = ANY($3)) \
                   AND ((a.state = 'pending' AND a.next_attempt_at <= $1) \
                        OR (a.state = 'sending' AND a.lease_until <= $1)) \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM connector_order_actions o \
                       WHERE o.push_id = a.push_id AND o.state = 'sending' \
                         AND o.lease_until > $1 \
                   ) \
                 ORDER BY a.push_id, a.next_attempt_at, a.id \
             ) distinct_pushes \
             ORDER BY next_attempt_at, id \
             LIMIT $4",
        )
        .bind(now)
        .bind(providers)
        .bind(&seen_pushes)
        .bind(batch_fetch)
        .fetch_all(&mut *tx)
        .await?;
        if candidates.is_empty() {
            break;
        }
        for (action_id, push_id) in candidates {
            seen_pushes.push(push_id);
            if claimed.len() >= limit {
                break;
            }
            // Wrap each candidate attempt in a savepoint so if the push is free
            // but the candidate action is locked (e.g. held by a concurrent
            // refund reversal), rolling back the savepoint releases the push
            // lock immediately and moves on to the next eligible order with
            // zero blocking and zero deadlock.
            sqlx::query("SAVEPOINT claim_action_try")
                .execute(&mut *tx)
                .await?;
            // Lock push then action nonblocking (`SKIP LOCKED`), preserving
            // the push -> action order of quarantine/retry/cancel/refund
            // writers while never waiting on a busy push or action.
            let push: Option<PushRow> = sqlx::query_as(&format!(
                "SELECT {PUSH_COLUMNS} FROM connector_order_push \
                 WHERE id = $1 AND state = 'created' FOR NO KEY UPDATE SKIP LOCKED"
            ))
            .bind(push_id)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(push) = push else {
                sqlx::query("ROLLBACK TO SAVEPOINT claim_action_try")
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("RELEASE SAVEPOINT claim_action_try")
                    .execute(&mut *tx)
                    .await?;
                continue;
            };
            let locked_action: Option<Uuid> = sqlx::query_scalar(
                "SELECT a.id FROM connector_order_actions a \
                 WHERE a.id = $1 \
                   AND ((a.state = 'pending' AND a.next_attempt_at <= $2) \
                        OR (a.state = 'sending' AND a.lease_until <= $2)) \
                 FOR NO KEY UPDATE SKIP LOCKED",
            )
            .bind(action_id)
            .bind(now)
            .fetch_optional(&mut *tx)
            .await?;
            if locked_action.is_none() {
                sqlx::query("ROLLBACK TO SAVEPOINT claim_action_try")
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("RELEASE SAVEPOINT claim_action_try")
                    .execute(&mut *tx)
                    .await?;
                continue;
            }
            let in_flight: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM connector_order_actions o \
                 WHERE o.push_id = $1 AND o.id <> $2 AND o.state = 'sending' AND o.lease_until > $3)",
            )
            .bind(push_id)
            .bind(action_id)
            .bind(now)
            .fetch_one(&mut *tx)
            .await?;
            if in_flight {
                sqlx::query("ROLLBACK TO SAVEPOINT claim_action_try")
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("RELEASE SAVEPOINT claim_action_try")
                    .execute(&mut *tx)
                    .await?;
                continue;
            }
            let action: Option<ActionRow> = sqlx::query_as(&format!(
                "UPDATE connector_order_actions a \
                 SET state = 'sending', \
                     claim_generation = a.claim_generation + 1, \
                     attempts = CASE \
                         WHEN a.state = 'sending' \
                              AND a.lease_until IS NOT NULL \
                              AND a.lease_until <= $3 \
                              AND a.claim_generation > 0 \
                              AND a.unstarted_claim_attempts = a.attempts \
                         THEN a.attempts \
                         ELSE a.attempts + 1 \
                     END, \
                     unstarted_claim_attempts = CASE \
                         WHEN a.state = 'sending' \
                              AND a.lease_until IS NOT NULL \
                              AND a.lease_until <= $3 \
                              AND a.claim_generation > 0 \
                              AND a.unstarted_claim_attempts = a.attempts \
                         THEN a.attempts \
                         ELSE a.attempts + 1 \
                     END, \
                     lease_until = $2, updated_at = $3 \
                 WHERE a.id = $1 \
                   AND ((a.state = 'pending' AND a.next_attempt_at <= $3) \
                        OR (a.state = 'sending' AND a.lease_until <= $3)) \
                 RETURNING {}",
                prefixed(ACTION_COLUMNS, "a")
            ))
            .bind(action_id)
            .bind(lease_until)
            .bind(now)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(action) = action {
                sqlx::query("RELEASE SAVEPOINT claim_action_try")
                    .execute(&mut *tx)
                    .await?;
                claimed.push((action, push));
            } else {
                sqlx::query("ROLLBACK TO SAVEPOINT claim_action_try")
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("RELEASE SAVEPOINT claim_action_try")
                    .execute(&mut *tx)
                    .await?;
            }
        }
    }
    tx.commit().await?;
    Ok(claimed)
}

pub async fn claim_next_action(
    pool: &PgPool,
    now: DateTime<Utc>,
    lease: std::time::Duration,
    providers: &[String],
) -> Result<Option<(ActionRow, PushRow)>, sqlx::Error> {
    Ok(claim_due_actions(pool, now, lease, providers, 1)
        .await?
        .into_iter()
        .next())
}

/// Marks a claimed mirror action as having started real remote processing right
/// after its pre-provider lease guard passes (clearing `unstarted_claim_attempts`
/// without incrementing `attempts` a second time), fenced by
/// `(claim_generation, attempts)`. Returns `false` if another worker already
/// reclaimed the action.
pub async fn mark_action_attempt_started(
    pool: &PgPool,
    action: &mut ActionRow,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let changed = sqlx::query(
        "UPDATE connector_order_actions \
         SET unstarted_claim_attempts = NULL, updated_at = $4 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3",
    )
    .bind(action.id)
    .bind(action.claim_generation)
    .bind(action.attempts)
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    if changed == 1 {
        action.updated_at = now;
        Ok(true)
    } else {
        Ok(false)
    }
}

/// Marks a claimed mirror action as having started real remote processing and
/// monotonically renews `lease_until` to at least `lease_until` inside a short
/// transaction that locks the parent `connector_order_push` row first
/// (matching `claim_due_actions`'s `push -> action` lock order) and guards
/// against both an already-lapsed lease (`lease_until > now`) and any
/// concurrent in-flight sibling action on the same `push_id`.
pub async fn mark_action_attempt_started_with_lease(
    pool: &PgPool,
    action: &mut ActionRow,
    lease_until: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let parent_created: Option<Uuid> = sqlx::query_scalar(
        "SELECT id FROM connector_order_push \
         WHERE id = $1 AND state = 'created' FOR NO KEY UPDATE",
    )
    .bind(action.push_id)
    .fetch_optional(&mut *tx)
    .await?;
    if parent_created.is_none() {
        tx.rollback().await?;
        return Ok(false);
    }
    let persisted_lease: Option<DateTime<Utc>> = sqlx::query_scalar(
        "UPDATE connector_order_actions \
         SET unstarted_claim_attempts = NULL, \
             lease_until = GREATEST(COALESCE(lease_until, $5), $5), \
             updated_at = $4 \
         WHERE id = $1 \
           AND push_id = $6 \
           AND state = 'sending' \
           AND claim_generation = $2 \
           AND attempts = $3 \
           AND lease_until > $4 \
           AND NOT EXISTS ( \
               SELECT 1 FROM connector_order_actions o \
               WHERE o.push_id = $6 \
                 AND o.id <> $1 \
                 AND o.state = 'sending' \
                 AND o.lease_until > $4 \
           ) \
         RETURNING lease_until",
    )
    .bind(action.id)
    .bind(action.claim_generation)
    .bind(action.attempts)
    .bind(now)
    .bind(lease_until)
    .bind(action.push_id)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(until) = persisted_lease {
        tx.commit().await?;
        action.lease_until = Some(until);
        action.updated_at = now;
        Ok(true)
    } else {
        tx.rollback().await?;
        Ok(false)
    }
}

/// Releases a mirror action that cleared `unstarted_claim_attempts` but
/// yielded before executing its remote mutation because the post-write lease
/// check showed the prior lease elapsed or less than `provider_timeout`
/// remained. Returns the row to `pending` (`lease_until = NULL`, so sibling
/// actions are never blocked) and refunds its unstarted attempt inside one
/// transaction compatible with migration 0116's `attempt_floor` trigger.
pub async fn yield_started_action_before_send(
    pool: &PgPool,
    action: &ActionRow,
    retry_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let restored = sqlx::query(
        "UPDATE connector_order_actions \
         SET unstarted_claim_attempts = attempts \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3",
    )
    .bind(action.id)
    .bind(action.claim_generation)
    .bind(action.attempts)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if restored != 1 {
        tx.rollback().await?;
        return Ok(false);
    }
    let changed = sqlx::query(
        "UPDATE connector_order_actions \
         SET state = 'pending', \
             attempts = GREATEST(attempts - 1, attempt_floor), \
             unstarted_claim_attempts = NULL, \
             lease_until = NULL, \
             next_attempt_at = $4, updated_at = $5 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3 \
           AND unstarted_claim_attempts = $3",
    )
    .bind(action.id)
    .bind(action.claim_generation)
    .bind(action.attempts)
    .bind(retry_at)
    .bind(now)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(changed == 1)
}

/// Returns an unstarted mirror action claim back to `pending` while refunding
/// its pre-charged attempt when yielding on an insufficient remaining lease
/// margin before executing the remote write. Fenced strictly by
/// `(claim_generation, attempts, unstarted_claim_attempts = attempts)`.
pub async fn defer_action_without_attempt(
    pool: &PgPool,
    action: &ActionRow,
    retry_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let changed = sqlx::query(
        "UPDATE connector_order_actions \
         SET state = 'pending', \
             attempts = GREATEST(attempts - 1, attempt_floor), \
             unstarted_claim_attempts = NULL, \
             lease_until = NULL, \
             next_attempt_at = $4, updated_at = $5 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3 \
           AND unstarted_claim_attempts = $3",
    )
    .bind(action.id)
    .bind(action.claim_generation)
    .bind(action.attempts)
    .bind(retry_at)
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(changed == 1)
}

pub async fn mark_action_done(
    pool: &PgPool,
    action: &ActionRow,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let changed = sqlx::query(
        "UPDATE connector_order_actions SET state = 'done', lease_until = NULL, \
         unstarted_claim_attempts = NULL, last_error = NULL, updated_at = $4 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3",
    )
    .bind(action.id)
    .bind(action.claim_generation)
    .bind(action.attempts)
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(changed == 1)
}

pub async fn quarantine_action(
    pool: &PgPool,
    action: &ActionRow,
    push: &PushRow,
    connection: &ConnectionRow,
    reason: &str,
    detail: &str,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let changed = sqlx::query(
        "UPDATE connector_order_actions SET state = 'quarantined', quarantine_reason = $4, \
         lease_until = NULL, unstarted_claim_attempts = NULL, last_error = $5, updated_at = $6 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3",
    )
    .bind(action.id)
    .bind(action.claim_generation)
    .bind(action.attempts)
    .bind(reason)
    .bind(truncate(detail, 500))
    .bind(now)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if changed == 1 {
        raise_alert(
            &mut *tx,
            now,
            connection,
            AlertKind::ActionQuarantined,
            Some(push.pubky_order_id),
            &format!("{} {reason}: {detail}", action.kind),
            &format!("action|{}|{reason}", action.id),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(changed == 1)
}

pub async fn release_action(
    pool: &PgPool,
    action: &ActionRow,
    retry_at: DateTime<Utc>,
    error: &str,
    now: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let changed = sqlx::query(
        "UPDATE connector_order_actions SET state = 'pending', lease_until = NULL, \
         unstarted_claim_attempts = NULL, next_attempt_at = $4, last_error = $5, updated_at = $6 \
         WHERE id = $1 AND state = 'sending' \
           AND claim_generation = $2 AND attempts = $3",
    )
    .bind(action.id)
    .bind(action.claim_generation)
    .bind(action.attempts)
    .bind(retry_at)
    .bind(truncate(error, 500))
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(changed == 1)
}

// === Reads for the seller routes =============================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionView {
    pub kind: String,
    pub action_key: String,
    pub state: String,
    pub attempts: i32,
    pub quarantine_reason: Option<String>,
    pub last_error: Option<String>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushView {
    pub id: Uuid,
    pub pubky_order_id: Uuid,
    pub provider: String,
    pub state: String,
    pub external_id: Option<String>,
    pub quarantine_reason: Option<String>,
    pub attempts: i32,
    pub next_attempt_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub actions: Vec<ActionView>,
}

impl PushView {
    async fn from_row(pool: &PgPool, row: PushRow) -> Result<Self, sqlx::Error> {
        let actions = actions_for(pool, &[row.id])
            .await?
            .into_iter()
            .map(|(_, view)| view)
            .collect();
        Ok(Self::assemble(row, actions))
    }

    fn assemble(row: PushRow, actions: Vec<ActionView>) -> Self {
        let next_attempt_at = match row.state.as_str() {
            "pending" => Some(row.next_attempt_at),
            "sending" => row.lease_until,
            _ => None,
        };
        let attempts = row.effective_attempts();
        Self {
            id: row.id,
            pubky_order_id: row.pubky_order_id,
            provider: row.provider,
            state: row.state,
            external_id: row.external_id,
            quarantine_reason: row.quarantine_reason,
            attempts,
            next_attempt_at,
            last_error: row.last_error,
            created_at: row.created_at,
            updated_at: row.updated_at,
            actions,
        }
    }
}

async fn actions_for(
    pool: &PgPool,
    push_ids: &[Uuid],
) -> Result<Vec<(Uuid, ActionView)>, sqlx::Error> {
    let rows: Vec<ActionRow> = sqlx::query_as(&format!(
        "SELECT {ACTION_COLUMNS} FROM connector_order_actions \
         WHERE push_id = ANY($1) ORDER BY created_at, id"
    ))
    .bind(push_ids)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let attempts = row.effective_attempts();
            (
                row.push_id,
                ActionView {
                    kind: row.kind,
                    action_key: row.action_key,
                    state: row.state,
                    attempts,
                    quarantine_reason: row.quarantine_reason,
                    last_error: row.last_error,
                    updated_at: row.updated_at,
                },
            )
        })
        .collect())
}

/// One page of a connection's ledger, newest first. The cursor is the
/// `(created_at, id)` of the last row of the previous page.
pub async fn list_pushes(
    pool: &PgPool,
    connection_id: Uuid,
    state: Option<&str>,
    after: Option<(DateTime<Utc>, Uuid)>,
    limit: i64,
) -> Result<(Vec<PushView>, bool), sqlx::Error> {
    let (after_at, after_id) = match after {
        Some((at, id)) => (Some(at), Some(id)),
        None => (None, None),
    };
    let mut rows: Vec<PushRow> = sqlx::query_as(&format!(
        "SELECT {PUSH_COLUMNS} FROM connector_order_push \
         WHERE connection_id = $1 AND ($2::text IS NULL OR state = $2) \
           AND ($3::timestamptz IS NULL OR (created_at, id) < ($3, $4)) \
         ORDER BY created_at DESC, id DESC LIMIT $5"
    ))
    .bind(connection_id)
    .bind(state)
    .bind(after_at)
    .bind(after_id)
    .bind(limit + 1)
    .fetch_all(pool)
    .await?;
    let more = rows.len() as i64 > limit;
    rows.truncate(limit as usize);
    let ids: Vec<Uuid> = rows.iter().map(|row| row.id).collect();
    let mut by_push: std::collections::HashMap<Uuid, Vec<ActionView>> =
        std::collections::HashMap::new();
    for (push_id, view) in actions_for(pool, &ids).await? {
        by_push.entry(push_id).or_default().push(view);
    }
    let views = rows
        .into_iter()
        .map(|row| {
            let own = by_push.remove(&row.id).unwrap_or_default();
            PushView::assemble(row, own)
        })
        .collect();
    Ok((views, more))
}

/// Counts per state for one connection, for the connection list.
pub async fn push_counts(
    pool: &PgPool,
    connection_id: Uuid,
) -> Result<std::collections::BTreeMap<String, i64>, sqlx::Error> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT state, COUNT(*) FROM connector_order_push WHERE connection_id = $1 GROUP BY state",
    )
    .bind(connection_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}
