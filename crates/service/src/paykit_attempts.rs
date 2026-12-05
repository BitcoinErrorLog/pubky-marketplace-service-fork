//! Released Paykit attempts (migration 0042).
//!
//! An order carries one set of Paykit pins: the attempt it is bound to. An
//! attempt is released when the activation worker voids the bind, a buyer
//! cancels a preparing request, or a preparing order's hold expires; the
//! order stops polling it, and a re-bind (or a fiat bind) later overwrites
//! the pins. paykit-server keeps answering status for the released invoice
//! by `(creator, reference)`, and the invoice can still be payable — an
//! activation that committed at paykit but whose response was lost. Every
//! released attempt is therefore recorded in `paykit_superseded_attempts`,
//! with its pins and its bind-time quote, and polled with backoff:
//!
//! - confirmed money routes to the late-money path, with the paid attempt
//!   (pins and quote) restored as the order's attempt of record, so a later
//!   resolution names the invoice that was paid, and the order's other
//!   attempt released in its place, still watched;
//! - money the order can no longer take (its payment settled, under
//!   review, or awaiting seller confirmation, or the order on another rail:
//!   a fiat method, or a payment managed by Locks or any adapter but paykit
//!   or sandbox) goes to `needs_review`, alerted, with the order and
//!   payment untouched;
//! - a detection keeps the attempt watched past its tail, up to
//!   [`DETECTION_WINDOW_DAYS`] by our clock, after which every poll pass
//!   moves it to `needs_review` whether or not paykit answers;
//! - no money by the end of the tail closes the attempt `closed_unpaid`.
//!
//! Checks start at the paykit poll interval and double per check up to
//! [`MAX_CHECK_INTERVAL_SECONDS`]. An operator records the outcome of a
//! `needs_review` attempt with [`resolve_needs_review`] (the
//! `paykit-attempts-admin` binary; runbook: `docs/paykit-released-attempts.md`).

use chrono::{DateTime, Utc};
use marketplace_domain::ids;
use serde::Serialize;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::bitcoin_review::{apply_late_money, observation_json};
use crate::handlers::fetch_order_for_update;
use crate::model::PaymentRow;
use crate::payments::{
    legacy_order_reference, PaykitApi, PaykitObservation, PaykitStatusOutcome, PaykitStatusSource,
};
use crate::queries::PAYMENT_COLUMNS;
use crate::AppState;

/// How long after its expiry a released attempt with no detection stays
/// watched: the observation tail the order poller keeps for an expired
/// pending request.
const OBSERVATION_TAIL_HOURS: i64 = 24;
/// How long a detection that never confirms stays watched before it goes to
/// an operator.
pub const DETECTION_WINDOW_DAYS: i64 = 7;
/// The longest gap between two checks of one released attempt.
pub const MAX_CHECK_INTERVAL_SECONDS: i64 = 3600;
const BATCH_SIZE: i64 = 50;

/// Records the order's current Paykit attempt as released, from the pins
/// and quote on the order row. Idempotent per `(order, invoice)`. A row
/// without complete pins (no prepared invoice) records nothing.
pub(crate) async fn record_released_attempt(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts (order_id, invoice_id, reference, paykit_api, stack_id, \
         stack_endpoint, payment_reference, operation_id, payment_window_seconds, asset, \
         total_sats, expires_at, prepare_expires_at, allocation_mode, \
         address_fingerprint, bitcoin_quote_rate, bitcoin_quote_source, \
         bitcoin_quote_fetched_at, bitcoin_quoted_sats, bitcoin_quote_expires_at, \
         bitcoin_quote_currency, bitcoin_quote_exponent, bitcoin_quote_spread_bps, \
         usd_conversion_pair, usd_conversion_source, usd_conversion_usd_rate, \
         usd_conversion_currency_rate, usd_conversion_fetched_at, usd_conversion_cents, \
         released_at) \
         SELECT id, paykit_invoice_id, paykit_request_reference, paykit_api, paykit_stack_id, \
         paykit_stack_endpoint, paykit_payment_reference, paykit_operation_id, \
         paykit_payment_window_seconds, paykit_asset, paykit_total_sats, paykit_expires_at, \
         paykit_prepare_expires_at, paykit_allocation_mode, paykit_address_fingerprint, \
         bitcoin_quote_rate, bitcoin_quote_source, bitcoin_quote_fetched_at, \
         bitcoin_quoted_sats, bitcoin_quote_expires_at, bitcoin_quote_currency, \
         bitcoin_quote_exponent, bitcoin_quote_spread_bps, usd_conversion_pair, \
         usd_conversion_source, usd_conversion_usd_rate, usd_conversion_currency_rate, \
         usd_conversion_fetched_at, usd_conversion_cents, $2 FROM orders \
         WHERE id = $1 AND paykit_invoice_id IS NOT NULL AND paykit_api IS NOT NULL \
         AND (paykit_total_sats > 0 OR paykit_amount_minor > 0) \
         AND ((paykit_api = 'fork' AND paykit_stack_id IS NOT NULL AND paykit_stack_endpoint IS NOT NULL) \
              OR (paykit_api = 'upstream' AND paykit_stack_id IS NULL AND paykit_stack_endpoint IS NULL)) \
         ON CONFLICT (order_id, invoice_id) DO NOTHING",
    )
    .bind(order_id)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

#[derive(Debug, sqlx::FromRow)]
struct WatchedAttempt {
    order_id: Uuid,
    invoice_id: Uuid,
    reference: Option<String>,
    paykit_api: String,
    expires_at: Option<DateTime<Utc>>,
    released_at: DateTime<Utc>,
    detected_at: Option<DateTime<Utc>>,
    seller_pubky: String,
}

impl WatchedAttempt {
    fn reference(&self) -> String {
        self.reference
            .clone()
            .unwrap_or_else(|| legacy_order_reference(self.order_id))
    }
}

/// Claims watched attempts due for a status poll. The claim is the only
/// pre-effect write: it stamps `last_checked_at`, counts the check, and
/// schedules the next one at the poll interval doubled per earlier check,
/// capped at [`MAX_CHECK_INTERVAL_SECONDS`]. An attempt the order row
/// itself tracks again (its invoice is the order's current one with a live
/// request state) belongs to the order poller and is skipped.
async fn claim_due_attempts(
    pool: &PgPool,
    now: DateTime<Utc>,
    poll_seconds: i64,
) -> Result<Vec<WatchedAttempt>, sqlx::Error> {
    sqlx::query_as(
        "WITH due AS (\
             SELECT h.order_id, h.invoice_id FROM paykit_superseded_attempts h \
             JOIN orders o ON o.id = h.order_id \
             WHERE h.state = 'watching' \
             AND (h.next_check_at IS NULL OR h.next_check_at <= $1) \
             AND NOT (o.paykit_invoice_id IS NOT DISTINCT FROM h.invoice_id \
                      AND o.paykit_request_state IS NOT NULL) \
             ORDER BY h.next_check_at ASC NULLS FIRST LIMIT $2 \
             FOR UPDATE OF h SKIP LOCKED\
         ), claimed AS (\
             UPDATE paykit_superseded_attempts h SET last_checked_at = $1, \
             check_count = h.check_count + 1, \
             next_check_at = $1 + LEAST(\
                 make_interval(secs => $3::double precision \
                     * power(2, LEAST(h.check_count, 20))), \
                 make_interval(secs => $4::double precision)) \
             FROM due \
             WHERE h.order_id = due.order_id AND h.invoice_id = due.invoice_id \
             RETURNING h.order_id, h.invoice_id, h.reference, h.paykit_api, h.expires_at, h.released_at, \
             h.detected_at\
         ) SELECT c.order_id, c.invoice_id, c.reference, c.paykit_api, c.expires_at, c.released_at, \
           c.detected_at, o.seller_pubky \
           FROM claimed c JOIN orders o ON o.id = c.order_id",
    )
    .bind(now)
    .bind(BATCH_SIZE)
    .bind(poll_seconds.max(1) as f64)
    .bind(MAX_CHECK_INTERVAL_SECONDS as f64)
    .fetch_all(pool)
    .await
}

/// One pass over released attempts: polls each due attempt's status and
/// applies it. Returns the number of attempts whose money was routed. A
/// per-attempt failure is logged and the pass continues.
pub async fn verify_due_released_attempts(
    state: &AppState,
    source: &dyn PaykitStatusSource,
    now: DateTime<Utc>,
) -> anyhow::Result<u64> {
    let claimed = claim_due_attempts(&state.pool, now, state.config.paykit_poll_seconds).await?;
    let mut routed = 0u64;
    for attempt in &claimed {
        match apply_attempt_status(state, source, attempt, now).await {
            Ok(true) => routed += 1,
            Ok(false) => {}
            Err(error) => tracing::error!(
                order_id = %attempt.order_id,
                invoice_id = %attempt.invoice_id,
                error = %error,
                "released paykit attempt verification failed; continuing the batch"
            ),
        }
    }
    escalate_stale_detections(&state.pool, now).await?;
    Ok(routed)
}

/// Moves every watched attempt whose detection is older than
/// [`DETECTION_WINDOW_DAYS`] to `needs_review`, by elapsed time alone: it
/// neither polls paykit nor waits for a due check, so an unavailable status
/// endpoint cannot hold an unconfirmed detection open. The frozen
/// observation stays for the operator.
async fn escalate_stale_detections(pool: &PgPool, now: DateTime<Utc>) -> anyhow::Result<u64> {
    let escalated: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
         review_reason = 'detected_unconfirmed', closed_at = $1 \
         WHERE state = 'watching' AND detected_at <= $2 \
         RETURNING order_id, invoice_id",
    )
    .bind(now)
    .bind(now - chrono::Duration::days(DETECTION_WINDOW_DAYS))
    .fetch_all(pool)
    .await?;
    for (order_id, invoice_id) in &escalated {
        tracing::error!(
            order_id = %order_id,
            invoice_id = %invoice_id,
            code = "paykit_released_attempt_detected_unconfirmed",
            "ALERT money detected on a released paykit attempt never confirmed; held for review"
        );
    }
    Ok(escalated.len() as u64)
}

async fn apply_attempt_status(
    state: &AppState,
    source: &dyn PaykitStatusSource,
    attempt: &WatchedAttempt,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let api = match attempt.paykit_api.as_str() {
        "fork" => PaykitApi::Fork,
        "upstream" => PaykitApi::Upstream,
        _ => return Ok(false),
    };
    let outcome = source
        .status_for(
            &attempt.seller_pubky,
            &attempt.reference(),
            api,
            attempt.invoice_id,
            attempt.expires_at,
        )
        .await
        .0;
    let recovered_deadline = match &outcome {
        PaykitStatusOutcome::Confirmed { facts, .. }
        | PaykitStatusOutcome::AcceptancePending { facts }
        | PaykitStatusOutcome::Detected { facts } => facts.payment_deadline,
        PaykitStatusOutcome::UsdtObserved {
            payment_deadline, ..
        } => Some(*payment_deadline),
        _ => None,
    };
    if attempt.paykit_api == "upstream" && attempt.expires_at.is_none() {
        if let Some(deadline) = recovered_deadline {
            sqlx::query(
                "UPDATE paykit_superseded_attempts SET expires_at = $3, \
                 bitcoin_quote_expires_at = CASE \
                     WHEN bitcoin_quote_rate IS NULL THEN NULL ELSE $3 END \
                 WHERE order_id = $1 AND invoice_id = $2 AND expires_at IS NULL",
            )
            .bind(attempt.order_id)
            .bind(attempt.invoice_id)
            .bind(deadline)
            .execute(&state.pool)
            .await?;
        }
    }
    // USDT money on a released attempt is never routed automatically: the
    // released path restores Bitcoin pins and settles in satoshis. A USDT
    // transfer in a block waits for an operator; one that is not in a block
    // yet leaves the Bitcoin leg to decide.
    let outcome = match outcome {
        PaykitStatusOutcome::UsdtObserved { usdt, bitcoin, .. } => {
            if usdt.included() {
                return hold_released_usdt_for_review(state, attempt, &usdt, now).await;
            }
            *bitcoin
        }
        other => other,
    };
    match outcome {
        PaykitStatusOutcome::UsdtObserved { .. } => {
            unreachable!("a USDT observation was unwrapped above")
        }
        PaykitStatusOutcome::Confirmed {
            amount_matched,
            facts,
        } => {
            route_released_settlement(state, attempt, amount_matched, &facts.observation, now).await
        }
        PaykitStatusOutcome::AcceptancePending { facts } => {
            if attempt
                .expires_at
                .or(facts.payment_deadline)
                .is_some_and(|deadline| now >= deadline)
            {
                route_released_settlement(state, attempt, true, &facts.observation, now).await
            } else {
                Ok(false)
            }
        }
        PaykitStatusOutcome::ManualReview {
            reason,
            observation,
        } => {
            route_released_lifecycle_review(state, attempt, &reason, observation.as_ref(), now)
                .await
        }
        PaykitStatusOutcome::Detected { facts } => {
            let observation = observation_json(
                "detected",
                facts.amount_matched.unwrap_or(true),
                &facts.observation,
                now,
                false,
            );
            let first = sqlx::query(
                "UPDATE paykit_superseded_attempts SET detected_at = $3, observation = $4 \
                 WHERE order_id = $1 AND invoice_id = $2 AND state = 'watching' \
                 AND detected_at IS NULL",
            )
            .bind(attempt.order_id)
            .bind(attempt.invoice_id)
            .bind(now)
            .bind(&observation)
            .execute(&state.pool)
            .await?;
            if first.rows_affected() == 1 {
                tracing::warn!(
                    order_id = %attempt.order_id,
                    invoice_id = %attempt.invoice_id,
                    "ALERT money detected on a released paykit attempt; watching for confirmation"
                );
            } else {
                sqlx::query(
                    "UPDATE paykit_superseded_attempts SET observation = $3 \
                     WHERE order_id = $1 AND invoice_id = $2 AND state = 'watching'",
                )
                .bind(attempt.order_id)
                .bind(attempt.invoice_id)
                .bind(&observation)
                .execute(&state.pool)
                .await?;
            }
            Ok(false)
        }
        PaykitStatusOutcome::Undetected
        | PaykitStatusOutcome::ActiveUndetected { .. }
        | PaykitStatusOutcome::NotFound => {
            let tail_ends = attempt.expires_at.unwrap_or(attempt.released_at)
                + chrono::Duration::hours(OBSERVATION_TAIL_HOURS);
            if attempt.detected_at.is_none() && now >= tail_ends {
                sqlx::query(
                    "UPDATE paykit_superseded_attempts SET state = 'closed_unpaid', \
                     closed_at = $3 \
                     WHERE order_id = $1 AND invoice_id = $2 AND state = 'watching' \
                     AND detected_at IS NULL",
                )
                .bind(attempt.order_id)
                .bind(attempt.invoice_id)
                .bind(now)
                .execute(&state.pool)
                .await?;
            }
            Ok(false)
        }
        PaykitStatusOutcome::Unavailable => Ok(false),
    }
}

/// USDT money on a released attempt, held for an operator with the attempt
/// and order untouched.
async fn hold_released_usdt_for_review(
    state: &AppState,
    attempt: &WatchedAttempt,
    usdt: &crate::payments::PaykitUsdtObservation,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let details = serde_json::json!({
        "status": "usdt_on_released_attempt",
        "observed_at": now,
        "observation": usdt.as_observation(),
        "finalized": usdt.finalized,
    });
    let updated = sqlx::query(
        "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
         review_reason = 'other_rail', observation = $3, closed_at = $4 \
         WHERE order_id = $1 AND invoice_id = $2 AND state = 'watching'",
    )
    .bind(attempt.order_id)
    .bind(attempt.invoice_id)
    .bind(&details)
    .bind(now)
    .execute(&state.pool)
    .await?;
    if updated.rows_affected() == 1 {
        tracing::error!(
            order_id = %attempt.order_id,
            invoice_id = %attempt.invoice_id,
            code = "paykit_released_attempt_paid_in_usdt",
            "ALERT a USDT transfer is included on a released paykit attempt; held for review"
        );
    }
    Ok(updated.rows_affected() == 1)
}

/// The released attempt's pins and bind-time quote, read under the row lock.
#[derive(Debug, sqlx::FromRow)]
struct ReleasedPins {
    state: String,
    reference: Option<String>,
    paykit_api: String,
    stack_id: Option<String>,
    stack_endpoint: Option<String>,
    payment_reference: Option<Uuid>,
    operation_id: Option<String>,
    payment_window_seconds: Option<i32>,
    asset: Option<String>,
    total_sats: Option<i64>,
    expires_at: Option<DateTime<Utc>>,
    prepare_expires_at: Option<DateTime<Utc>>,
    allocation_mode: Option<String>,
    address_fingerprint: Option<String>,
    bitcoin_quote_rate: Option<sqlx::types::BigDecimal>,
    bitcoin_quote_source: Option<String>,
    bitcoin_quote_fetched_at: Option<DateTime<Utc>>,
    bitcoin_quoted_sats: Option<i64>,
    bitcoin_quote_expires_at: Option<DateTime<Utc>>,
    bitcoin_quote_currency: Option<String>,
    bitcoin_quote_exponent: Option<i16>,
    bitcoin_quote_spread_bps: Option<i32>,
}

struct ReleasedIdentity {
    stack_id: Option<String>,
    stack_endpoint: Option<String>,
    payment_reference: Option<Uuid>,
    operation_id: Option<String>,
    payment_window_seconds: Option<i32>,
    asset: Option<String>,
}

impl ReleasedPins {
    fn identity(&self) -> anyhow::Result<ReleasedIdentity> {
        let valid = match self.paykit_api.as_str() {
            "fork" => {
                self.stack_id.is_some()
                    && self.stack_endpoint.is_some()
                    && self.payment_reference.is_none()
                    && self.operation_id.is_none()
                    && self.payment_window_seconds.is_none()
                    && self.asset.is_none()
            }
            "upstream" => {
                self.stack_id.is_none()
                    && self.stack_endpoint.is_none()
                    && self.payment_reference.is_some()
                    && self
                        .operation_id
                        .as_ref()
                        .is_some_and(|value| !value.is_empty())
                    && self.payment_window_seconds.is_some_and(|value| value > 0)
                    && self.asset.as_ref().is_some_and(|value| !value.is_empty())
            }
            _ => false,
        };
        if !valid {
            anyhow::bail!(
                "released attempt has invalid {} identity shape",
                self.paykit_api
            );
        }
        Ok(ReleasedIdentity {
            stack_id: self.stack_id.clone(),
            stack_endpoint: self.stack_endpoint.clone(),
            payment_reference: self.payment_reference,
            operation_id: self.operation_id.clone(),
            payment_window_seconds: self.payment_window_seconds,
            asset: self.asset.clone(),
        })
    }
}

async fn route_released_lifecycle_review(
    state: &AppState,
    attempt: &WatchedAttempt,
    reason: &str,
    observation: Option<&PaykitObservation>,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    if attempt.paykit_api != "upstream" {
        anyhow::bail!(
            "released {} attempt returned an upstream lifecycle error",
            attempt.paykit_api
        );
    }
    let mut details = serde_json::json!({
        "status": "lifecycle_error",
        "reason": reason,
        "observed_at": now,
    });
    if let Some(observation) = observation {
        details["observation"] = serde_json::to_value(observation)?;
    }
    let updated = sqlx::query(
        "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
         review_reason = 'upstream_inconsistent', observation = $3, closed_at = $4 \
         WHERE order_id = $1 AND invoice_id = $2 AND state = 'watching'",
    )
    .bind(attempt.order_id)
    .bind(attempt.invoice_id)
    .bind(&details)
    .bind(now)
    .execute(&state.pool)
    .await?;
    if updated.rows_affected() == 1 {
        tracing::error!(
            order_id = %attempt.order_id,
            invoice_id = %attempt.invoice_id,
            lifecycle_reason = reason,
            code = "paykit_released_attempt_upstream_inconsistent",
            "ALERT released paykit attempt has an invalid upstream lifecycle; held for review"
        );
    }
    Ok(updated.rows_affected() == 1)
}

/// Confirmed money on a released attempt, in one transaction under the
/// payment-then-order lock order. The paid attempt becomes the order's
/// attempt of record again and the settlement takes the late-money path:
/// never an ordinary confirmation, so the order's other attempt cannot
/// complete it on its own.
async fn route_released_settlement(
    state: &AppState,
    attempt: &WatchedAttempt,
    amount_matched: bool,
    observation: &PaykitObservation,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let mut tx = state.pool.begin().await?;
    let payment: Option<PaymentRow> = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE order_id = $1 FOR UPDATE"
    ))
    .bind(attempt.order_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(payment) = payment else {
        anyhow::bail!(
            "released paykit attempt names order {} without a payment",
            attempt.order_id
        );
    };
    let Some(order) = fetch_order_for_update(&mut tx, attempt.order_id).await? else {
        anyhow::bail!("released paykit attempt names a missing order");
    };
    let pins: Option<ReleasedPins> = sqlx::query_as(
        "SELECT state, reference, paykit_api, stack_id, stack_endpoint, payment_reference, \
         operation_id, payment_window_seconds, asset, total_sats, expires_at, \
         prepare_expires_at, allocation_mode, address_fingerprint, bitcoin_quote_rate, \
         bitcoin_quote_source, bitcoin_quote_fetched_at, bitcoin_quoted_sats, \
         bitcoin_quote_expires_at, bitcoin_quote_currency, bitcoin_quote_exponent, \
         bitcoin_quote_spread_bps FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2 FOR UPDATE",
    )
    .bind(attempt.order_id)
    .bind(attempt.invoice_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(pins) = pins.filter(|pins| pins.state == "watching") else {
        tx.rollback().await?;
        return Ok(false);
    };
    let now = state.clock.now().max(now);
    let identity = pins.identity()?;
    let current_invoice = order.paykit_invoice_id;
    if current_invoice == Some(attempt.invoice_id) && order.paykit_request_state.is_some() {
        // The order poller tracks this invoice again.
        tx.rollback().await?;
        return Ok(false);
    }
    let frozen = observation_json("confirmed", amount_matched, observation, now, false);
    // Only a Bitcoin amount can be restored: an attempt that offered no
    // Bitcoin cannot have Bitcoin confirmed on it.
    let Some(pinned_total_sats) = pins.total_sats else {
        close_attempt(
            &mut tx,
            attempt,
            "needs_review",
            Some("upstream_inconsistent"),
            &frozen,
            now,
        )
        .await?;
        tx.commit().await?;
        tracing::error!(
            order_id = %attempt.order_id,
            invoice_id = %attempt.invoice_id,
            code = "paykit_released_attempt_bitcoin_not_offered",
            "ALERT Bitcoin confirmed on a released paykit attempt that offered none; \
             held for review"
        );
        return Ok(true);
    };

    // Another rail owns the payment: a fiat method, or an adapter other
    // than paykit (bitcoin) or sandbox (unbound). Locks pins `adapter`
    // without a `payment_method`.
    let other_rail = order
        .payment_method
        .as_deref()
        .is_some_and(|method| !matches!(method, "bitcoin" | "paykit"))
        || !matches!(payment.adapter.as_str(), "paykit" | "sandbox");
    // An order waiting for its seller is settling on its current attempt:
    // only the seller or the seller-window reaper may move it, so money on
    // a released attempt waits for an operator like money on a settled one.
    let settled = !matches!(payment.state.as_str(), "awaiting_entitlement" | "expired")
        || order.paykit_request_state.as_deref() == Some("awaiting_seller_confirmation");
    if other_rail || settled {
        let reason = if settled {
            "payment_settled"
        } else {
            "other_rail"
        };
        close_attempt(&mut tx, attempt, "needs_review", Some(reason), &frozen, now).await?;
        tx.commit().await?;
        tracing::error!(
            order_id = %attempt.order_id,
            invoice_id = %attempt.invoice_id,
            payment_state = %payment.state,
            payment_method = ?order.payment_method,
            payment_adapter = %payment.adapter,
            review_reason = reason,
            code = "paykit_released_attempt_paid_after_settlement",
            "ALERT money confirmed on a released paykit attempt of an order that is settled, \
             under review, awaiting seller confirmation, or on another payment rail; held for review"
        );
        return Ok(true);
    }

    // The order's other attempt, if it has one, is released in the paid
    // attempt's place and stays watched. A still-preparing one is never
    // activated: its outbox row is stamped and paykit's prepare reaper
    // voids the unpublished invoice.
    if current_invoice.is_some() && current_invoice != Some(attempt.invoice_id) {
        record_released_attempt(&mut tx, attempt.order_id, now).await?;
        if order.paykit_activation_state.as_deref() == Some("preparing") {
            crate::handlers::cancellation::void_preparing_request(&mut tx, order.id, now).await?;
        }
    }
    sqlx::query(
        "UPDATE orders SET \
         payment_method = CASE WHEN payment_method = 'paykit' THEN 'paykit' ELSE 'bitcoin' END, \
         paykit_invoice_id = $2, paykit_api = $22, \
         paykit_request_reference = $3, paykit_stack_id = $4, paykit_stack_endpoint = $5, \
         paykit_total_sats = $6, paykit_expires_at = $7, paykit_prepare_expires_at = $8, \
         paykit_allocation_mode = $9, paykit_address_fingerprint = $10, \
         bitcoin_quote_rate = $11, bitcoin_quote_source = $12, bitcoin_quote_fetched_at = $13, \
         bitcoin_quoted_sats = $14, bitcoin_quote_expires_at = $15, \
         bitcoin_quote_currency = $16, bitcoin_quote_exponent = $17, \
         bitcoin_quote_spread_bps = $18, paykit_activation_state = 'active', \
         paykit_request_state = 'confirmed', paykit_delivery_state = NULL, \
         paykit_observation = $19, \
         paykit_observed_sats = $20, paykit_payment_reference = $23, \
         paykit_operation_id = $24, paykit_payment_window_seconds = $25, paykit_asset = $26, \
         paykit_amount_minor = NULL, paykit_accepted_assets = NULL, \
         paykit_payment_amounts = NULL, usd_conversion_pair = NULL, \
         usd_conversion_source = NULL, usd_conversion_usd_rate = NULL, \
         usd_conversion_currency_rate = NULL, usd_conversion_fetched_at = NULL, \
         usd_conversion_cents = NULL, \
         paykit_seller_confirmation_entered_at = NULL, \
         paykit_seller_confirmation_deadline = NULL, updated_at = $21 WHERE id = $1",
    )
    .bind(order.id)
    .bind(attempt.invoice_id)
    .bind(pins.reference.unwrap_or_else(|| attempt.reference()))
    .bind(&identity.stack_id)
    .bind(&identity.stack_endpoint)
    .bind(pinned_total_sats)
    .bind(pins.expires_at)
    .bind(pins.prepare_expires_at)
    .bind(&pins.allocation_mode)
    .bind(&pins.address_fingerprint)
    .bind(&pins.bitcoin_quote_rate)
    .bind(&pins.bitcoin_quote_source)
    .bind(pins.bitcoin_quote_fetched_at)
    .bind(pins.bitcoin_quoted_sats)
    .bind(pins.bitcoin_quote_expires_at)
    .bind(&pins.bitcoin_quote_currency)
    .bind(pins.bitcoin_quote_exponent)
    .bind(pins.bitcoin_quote_spread_bps)
    .bind(&frozen)
    .bind(observation.observed_sats.map(i64::try_from).transpose()?)
    .bind(now)
    .bind(&pins.paykit_api)
    .bind(identity.payment_reference)
    .bind(&identity.operation_id)
    .bind(identity.payment_window_seconds)
    .bind(&identity.asset)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE payments SET revision = revision + 1, adapter = 'paykit', amount_minor = $2, \
         currency = 'SAT', exponent = 0, updated_at = $3 WHERE id = $1",
    )
    .bind(payment.id)
    .bind(pinned_total_sats)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    let payment: PaymentRow = sqlx::query_as(&format!(
        "SELECT {PAYMENT_COLUMNS} FROM payments WHERE id = $1"
    ))
    .bind(payment.id)
    .fetch_one(&mut *tx)
    .await?;
    let Some(order) = fetch_order_for_update(&mut tx, attempt.order_id).await? else {
        anyhow::bail!("order vanished while routing a released paykit attempt");
    };
    // Materialize any overdue unswept auction reservation in canonical lock
    // order before checking `amount_mismatch` or entering `apply_late_money`
    // so an expired reservation cannot stay active under `manual_review` and
    // reacquirable lapsed reservations behave identically to swept ones.
    let _ = crate::bitcoin_review::materialize_lapsed_auction_hold(
        &mut tx,
        state.confirm_keys(),
        &order,
        || state.clock.now().max(now),
    )
    .await
    .map_err(|failure| {
        anyhow::anyhow!(
            "released paykit attempt auction hold check for {} failed: {:?}",
            attempt.order_id,
            std::mem::discriminant(&failure)
        )
    })?;
    let now = state.clock.now().max(now);
    let frozen = observation_json("confirmed", amount_matched, observation, now, false);

    let amount_mismatch =
        !amount_matched || crate::workers::observed_differs_from_offer(&order, observation);
    if amount_mismatch {
        // Not the amount the released invoice asked for: a human decides.
        sqlx::query("UPDATE orders SET paykit_observation = $2, updated_at = $3 WHERE id = $1")
            .bind(attempt.order_id)
            .bind(&frozen)
            .bind(now)
            .execute(&mut *tx)
            .await?;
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
            Uuid::new_v4(),
            &ids::payment_aggregate_id(payment.id),
            revision,
            &order.buyer_pubky,
            "payment.manual_review",
            now,
        )
        .await?;
        crate::handlers::insert_bitcoin_manual_review_intent(
            &mut tx,
            event_id,
            &order.seller_pubky,
            order.id,
            crate::handlers::BitcoinReviewNotice::AmountMismatch,
            now,
        )
        .await?;
        close_attempt(&mut tx, attempt, "late_money", None, &frozen, now).await?;
        tx.commit().await?;
        tracing::warn!(
            order_id = %attempt.order_id,
            invoice_id = %attempt.invoice_id,
            "released paykit attempt settled with a different amount; routed to manual review"
        );
        return Ok(true);
    }

    match Box::pin(apply_late_money(
        &mut tx,
        state.confirm_keys(),
        &payment,
        &order,
        amount_mismatch,
        order.seller_confirms_paykit_payment(),
        attempt.order_id,
        &order.buyer_pubky,
        now,
    ))
    .await
    {
        Ok(outcome) => {
            let processed_at = outcome.processed_at();
            let settled_observation = observation_json(
                "confirmed",
                amount_matched,
                observation,
                processed_at,
                false,
            );
            sqlx::query("UPDATE orders SET paykit_observation = $2, updated_at = $3 WHERE id = $1")
                .bind(attempt.order_id)
                .bind(&settled_observation)
                .bind(processed_at)
                .execute(&mut *tx)
                .await?;
            close_attempt(
                &mut tx,
                attempt,
                "late_money",
                None,
                &settled_observation,
                processed_at,
            )
            .await?;
            tx.commit().await?;
            tracing::warn!(
                order_id = %attempt.order_id,
                invoice_id = %attempt.invoice_id,
                ?outcome,
                "applied late-money fork for a settlement on a released paykit attempt"
            );
            Ok(true)
        }
        Err(failure) => {
            tx.rollback().await?;
            anyhow::bail!(
                "released paykit attempt settlement for {} failed: {:?}",
                attempt.order_id,
                std::mem::discriminant(&failure)
            );
        }
    }
}

async fn close_attempt(
    tx: &mut Transaction<'_, Postgres>,
    attempt: &WatchedAttempt,
    state: &str,
    review_reason: Option<&str>,
    observation: &serde_json::Value,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE paykit_superseded_attempts SET state = $3, review_reason = $4, \
         observation = $5, closed_at = $6 WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(attempt.order_id)
    .bind(attempt.invoice_id)
    .bind(state)
    .bind(review_reason)
    .bind(observation)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// One released attempt waiting for an operator.
#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct NeedsReview {
    pub order_id: Uuid,
    pub invoice_id: Uuid,
    pub seller_pubky: String,
    pub buyer_pubky: String,
    pub review_reason: String,
    /// The satoshi total the attempt asked for; NULL when it offered no
    /// Bitcoin (a USDT-only request).
    pub total_sats: Option<i64>,
    pub observation: Option<serde_json::Value>,
    pub closed_at: DateTime<Utc>,
}

/// Every released attempt waiting for an operator, oldest first.
pub async fn list_needs_review(pool: &PgPool) -> Result<Vec<NeedsReview>, sqlx::Error> {
    sqlx::query_as(
        "SELECT h.order_id, h.invoice_id, o.seller_pubky, o.buyer_pubky, h.review_reason, \
         h.total_sats, h.observation, h.closed_at \
         FROM paykit_superseded_attempts h JOIN orders o ON o.id = h.order_id \
         WHERE h.state = 'needs_review' ORDER BY h.closed_at, h.order_id, h.invoice_id",
    )
    .fetch_all(pool)
    .await
}

/// How an operator closed a `needs_review` attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewOutcome {
    /// The buyer's money was returned; the note is the external refund
    /// reference. Allowed for every review reason.
    Refunded,
    /// No refund is due; the note is the reason. Allowed for
    /// `detected_unconfirmed` and `upstream_inconsistent` only: a detection
    /// that never confirmed, a lifecycle error, or, for a live USDT order held
    /// at its finality bound (`observation.status` `usdt_finality_pending` or
    /// `usdt_finality_reverted`), an operator who checked the Arbitrum
    /// transfer and found nothing to refund. Money that was confirmed and
    /// taken (`payment_settled`, `other_rail`) is closed only by a refund.
    Dismissed,
}

impl ReviewOutcome {
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "refunded" => Ok(Self::Refunded),
            "dismissed" => Ok(Self::Dismissed),
            other => anyhow::bail!("the outcome must be refunded or dismissed, not {other:?}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Refunded => "refunded",
            Self::Dismissed => "dismissed",
        }
    }
}

/// Appends an immutable operator resolution or finality-confirmation decision
/// to `paykit_attempt_resolutions` inside the caller's transaction.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_attempt_resolution(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    invoice_id: Uuid,
    action: &str,
    review_reason: Option<&str>,
    observation_status: Option<&str>,
    note: &str,
    operator: &str,
    recorded_at: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    let inferred_hash = (action == "refunded")
        .then(|| crate::refund_destination::normalize_nonzero_transaction_hash(note))
        .flatten();
    record_attempt_resolution_with_refund_tx(
        tx,
        order_id,
        invoice_id,
        action,
        review_reason,
        observation_status,
        note,
        inferred_hash.as_deref(),
        operator,
        recorded_at,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_attempt_resolution_with_refund_tx(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    invoice_id: Uuid,
    action: &str,
    review_reason: Option<&str>,
    observation_status: Option<&str>,
    note: &str,
    refund_tx_hash: Option<&str>,
    operator: &str,
    recorded_at: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO paykit_attempt_resolutions \
             (id, order_id, invoice_id, action, review_reason, observation_status, \
              note, refund_tx_hash, operator, recorded_at) \
         SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10 \
         WHERE NOT EXISTS ( \
             SELECT 1 FROM paykit_attempt_resolutions r \
             WHERE r.order_id = $2 \
               AND r.invoice_id = $3 \
               AND r.action = $4 \
               AND r.note = $7 \
               AND r.operator = $9 \
               AND r.recorded_at = $10 \
         )",
    )
    .bind(Uuid::new_v4())
    .bind(order_id)
    .bind(invoice_id)
    .bind(action)
    .bind(review_reason)
    .bind(observation_status)
    .bind(note)
    .bind(refund_tx_hash)
    .bind(operator)
    .bind(recorded_at)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

#[derive(sqlx::FromRow)]
struct SupersededDecisionRow {
    state: String,
    resolution_outcome: Option<String>,
    review_reason: Option<String>,
    observation_status: Option<String>,
}

/// Returns `true` when an operator already resolved a USDT finality review for
/// `(order_id, invoice_id)` as `refunded` (checked under row lock on
/// `paykit_superseded_attempts` and against immutable `paykit_attempt_resolutions`
/// so a subsequent second-rail reopen cannot mask a prior refund).
pub(crate) async fn has_refunded_usdt_finality_decision(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    invoice_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let row: Option<SupersededDecisionRow> = sqlx::query_as(
        "SELECT state, resolution_outcome, review_reason, \
                observation->>'status' AS observation_status \
         FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2 FOR UPDATE",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(row) = row {
        if row.state == "resolved"
            && row.resolution_outcome.as_deref() == Some("refunded")
            && row.review_reason.as_deref() == Some("detected_unconfirmed")
            && matches!(
                row.observation_status.as_deref(),
                Some("usdt_finality_pending" | "usdt_finality_reverted")
            )
        {
            return Ok(true);
        }
    }
    sqlx::query_scalar(
        "SELECT EXISTS ( \
             SELECT 1 FROM paykit_attempt_resolutions \
             WHERE order_id = $1 AND invoice_id = $2 \
               AND action = 'refunded' \
               AND review_reason = 'detected_unconfirmed' \
               AND observation_status IN ('usdt_finality_pending', 'usdt_finality_reverted') \
         )",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_one(&mut **tx)
    .await
}

/// Harvests normalized lowercase alternate USDT txids from an observation JSON
/// document, separating:
/// - `explicit_refunded`: txids explicitly tied to `outcome == "refunded"` in
///   `prior_resolution` chains or explicit `refunded_alternate_txids`;
/// - `explicit_dismissed`: txids explicitly tied to `outcome == "dismissed"` in
///   `prior_resolution` chains or `dismissed_unconfirmed_alternate_txids`;
/// - `legacy_resolved`: untyped txids present in `resolved_alternate_txids`.
fn partition_observation_alternate_txids(
    obs: &serde_json::Value,
) -> (Vec<String>, Vec<String>, Vec<String>) {
    let mut explicit_refunded = Vec::new();
    let mut explicit_dismissed = Vec::new();
    let mut legacy_resolved = Vec::new();
    let push_unique = |target: &mut Vec<String>, s: &str| {
        let norm = s.to_ascii_lowercase();
        if !target.contains(&norm) {
            target.push(norm);
        }
    };
    let extract_pr_txids = |pr: &serde_json::Value, target: &mut Vec<String>| {
        if let Some(arr) = pr
            .get("alternate_txids")
            .and_then(serde_json::Value::as_array)
        {
            for v in arr {
                if let Some(s) = v.as_str() {
                    push_unique(target, s);
                }
            }
        }
        if let Some(arr) = pr
            .get("alternate_transfers")
            .and_then(serde_json::Value::as_array)
        {
            for entry in arr {
                if let Some(s) = entry.get("txid").and_then(serde_json::Value::as_str) {
                    push_unique(target, s);
                }
            }
        }
        if let Some(s) = pr.get("alternate_txid").and_then(serde_json::Value::as_str) {
            push_unique(target, s);
        }
    };
    let mut harvest_from_obj = |obj: &serde_json::Value| {
        if let Some(arr) = obj
            .get("refunded_alternate_txids")
            .and_then(serde_json::Value::as_array)
        {
            for v in arr {
                if let Some(s) = v.as_str() {
                    push_unique(&mut explicit_refunded, s);
                }
            }
        }
        if let Some(map) = obj
            .get("alternate_refunds")
            .and_then(serde_json::Value::as_object)
        {
            for tx in map.keys() {
                push_unique(&mut explicit_refunded, tx);
            }
        }
        if let Some(arr) = obj
            .get("resolved_alternate_txids")
            .and_then(serde_json::Value::as_array)
        {
            for v in arr {
                if let Some(s) = v.as_str() {
                    push_unique(&mut legacy_resolved, s);
                }
            }
        }
        if let Some(arr) = obj
            .get("dismissed_unconfirmed_alternate_txids")
            .and_then(serde_json::Value::as_array)
        {
            for v in arr {
                if let Some(s) = v.as_str() {
                    push_unique(&mut explicit_dismissed, s);
                }
            }
        }
        // Walk any nested `prior_resolution` chain so multi-hop reopens retain
        // explicit `refunded` vs `dismissed` attribution without letting a
        // legacy multi-alternate single-hash resolution suppress unrefunded txids.
        let mut cursor = obj.get("prior_resolution");
        let mut depth = 0usize;
        while let Some(pr) = cursor {
            if depth >= 16 {
                break;
            }
            depth += 1;
            if pr.get("status").and_then(serde_json::Value::as_str)
                == Some("usdt_different_transfer")
            {
                match pr.get("outcome").and_then(serde_json::Value::as_str) {
                    Some("refunded") => {
                        let has_explicit_coverage = pr.get("refunded_alternate_txids").is_some()
                            || pr.get("alternate_refunds").is_some();
                        if let Some(arr) = pr
                            .get("refunded_alternate_txids")
                            .and_then(serde_json::Value::as_array)
                        {
                            for v in arr {
                                if let Some(s) = v.as_str() {
                                    push_unique(&mut explicit_refunded, s);
                                }
                            }
                        }
                        if let Some(map) = pr
                            .get("alternate_refunds")
                            .and_then(serde_json::Value::as_object)
                        {
                            for tx in map.keys() {
                                push_unique(&mut explicit_refunded, tx);
                            }
                        }
                        if !has_explicit_coverage {
                            let mut legacy_pr_txids = Vec::new();
                            extract_pr_txids(pr, &mut legacy_pr_txids);
                            if legacy_pr_txids.len() == 1 {
                                push_unique(&mut explicit_refunded, &legacy_pr_txids[0]);
                            }
                        }
                    }
                    Some("dismissed") => extract_pr_txids(pr, &mut explicit_dismissed),
                    _ => {}
                }
            }
            cursor = pr.get("prior_resolution");
        }
    };
    harvest_from_obj(obs);
    for nested_key in ["usdt_different_transfer", "prior_usdt_different_transfer"] {
        if let Some(nested) = obs.get(nested_key) {
            harvest_from_obj(nested);
        }
    }
    (explicit_refunded, explicit_dismissed, legacy_resolved)
}

/// Collects every per-transfer `alternate_refunds` mapping recorded anywhere in
/// an observation document (top-level, nested `usdt_different_transfer` /
/// `prior_usdt_different_transfer`, and bounded `prior_resolution` chains) so
/// second-rail, finality-escalation, and handoff transitions never drop prior
/// partial alternate refund hashes.
pub(crate) fn collect_alternate_refunds(
    obs: &serde_json::Value,
) -> serde_json::Map<String, serde_json::Value> {
    let mut out = serde_json::Map::new();
    let mut harvest_from_obj = |obj: &serde_json::Value| {
        if let Some(map) = obj
            .get("alternate_refunds")
            .and_then(serde_json::Value::as_object)
        {
            for (k, v) in map {
                out.entry(k.to_ascii_lowercase())
                    .or_insert_with(|| v.clone());
            }
        }
        let mut cursor = obj.get("prior_resolution");
        let mut depth = 0usize;
        while let Some(pr) = cursor {
            depth += 1;
            if depth > 16 {
                break;
            }
            if let Some(map) = pr
                .get("alternate_refunds")
                .and_then(serde_json::Value::as_object)
            {
                for (k, v) in map {
                    out.entry(k.to_ascii_lowercase())
                        .or_insert_with(|| v.clone());
                }
            }
            cursor = pr.get("prior_resolution");
        }
    };
    harvest_from_obj(obs);
    for nested_key in ["usdt_different_transfer", "prior_usdt_different_transfer"] {
        if let Some(nested) = obs.get(nested_key) {
            harvest_from_obj(nested);
        }
    }
    out
}

/// Collects every normalized lowercase alternate USDT `txid` permanently
/// resolved as `refunded` in an observation document. Reconciles legacy
/// untyped `resolved_alternate_txids` against explicit `dismissed` history: any
/// txid with an explicit `dismissed` outcome and NO explicit `refunded` outcome
/// is subtracted so legacy cumulative rows where a zero-conf alternate was
/// dismissed never suppress it if it later confirms in a block.
pub(crate) fn collect_resolved_alternate_txids(obs: &serde_json::Value) -> Vec<String> {
    let (explicit_refunded, explicit_dismissed, legacy_resolved) =
        partition_observation_alternate_txids(obs);
    let mut txids = explicit_refunded;
    for tx in legacy_resolved {
        let explicitly_dismissed = explicit_dismissed
            .iter()
            .any(|d| d.eq_ignore_ascii_case(&tx));
        if !explicitly_dismissed && !txids.iter().any(|r| r.eq_ignore_ascii_case(&tx)) {
            txids.push(tx);
        }
    }
    txids
}

/// Collects every normalized lowercase alternate USDT `txid` previously
/// dismissed while explicitly zero-confirmation (`outcome == "dismissed"`),
/// excluding only txids with an explicit `refunded` outcome (NOT excluding
/// legacy untyped `resolved_alternate_txids` entries that lack refund proof).
/// These txids suppress duplicate zero-confirmation reopen spam, but MUST
/// reopen immediately if the same txid later confirms or enters a block.
pub(crate) fn collect_dismissed_unconfirmed_alternate_txids(
    obs: &serde_json::Value,
) -> Vec<String> {
    let (explicit_refunded, explicit_dismissed, _legacy_resolved) =
        partition_observation_alternate_txids(obs);
    explicit_dismissed
        .into_iter()
        .filter(|tx| !explicit_refunded.iter().any(|r| r.eq_ignore_ascii_case(tx)))
        .collect()
}

/// Returns `true` when resolving this `needs_review` attempt as
/// `ReviewOutcome::Refunded` evidences an Arbitrum USDT refund (requiring a
/// strict nonzero `0x` + 64-hex Arbitrum transaction hash and cross-order
/// uniqueness via `refund_destination::claim_unique_usdt_refund_tx`).
///
/// Bitcoin-rail reviews (including `payment_settled` where the second rail is
/// Bitcoin on a USDT-paid order) return `false` so Bitcoin refund references
/// are not forced into EVM `0x` hash format.
fn is_usdt_attempt_review(
    review_reason: &str,
    observation_status: Option<&str>,
    observation: Option<&serde_json::Value>,
) -> bool {
    if matches!(
        observation_status,
        Some(
            "usdt_finality_pending"
                | "usdt_finality_reverted"
                | "usdt_different_transfer"
                | "usdt_on_released_attempt"
        )
    ) {
        return true;
    }
    let Some(obs) = observation else {
        return false;
    };
    let asset_is_usdt = |v: &serde_json::Value| {
        v.get("asset")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|a| a.eq_ignore_ascii_case("USDT"))
    };
    if asset_is_usdt(obs) {
        return true;
    }
    if obs.get("observation").is_some_and(asset_is_usdt) {
        return true;
    }
    if review_reason == "detected_unconfirmed"
        && observation_status == Some("expired_detected_unconfirmed")
        && obs.get("order_observation").is_some_and(asset_is_usdt)
    {
        return true;
    }
    false
}

/// Records an operator's outcome for one `needs_review` attempt. Returns
/// false when the attempt is not waiting for review (unknown, or already
/// resolved). The note (refund reference or reason) and the operator are
/// required, and `Dismissed` is refused unless no money was confirmed.
///
/// For any USDT-rail review resolved as `ReviewOutcome::Refunded`, `note` MUST
/// be a valid nonzero Arbitrum transaction hash (`0x` + 64 hex) not recorded
/// on any other order (or pass an explicit `refund_tx_hash` via
/// [`resolve_needs_review_with_refund_tx`]).
pub async fn resolve_needs_review(
    pool: &PgPool,
    order_id: Uuid,
    invoice_id: Uuid,
    outcome: ReviewOutcome,
    note: &str,
    operator: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    resolve_needs_review_with_refund_tx(
        pool, order_id, invoice_id, outcome, note, None, operator, now,
    )
    .await
}

/// Filters already-resolved alternate USDT transfers out of a
/// `usdt_different_transfer` observation object:
/// - `refunded_txids` (permanently resolved via `Refunded`, compared
///   case-insensitively) are always removed regardless of confirmation state;
/// - `dismissed_unconfirmed_txids` (previously dismissed while explicitly
///   zero-confirmation) are removed ONLY while the entry itself remains
///   explicitly unconfirmed, so any confirmed/included/finalized/unknown entry
///   is preserved as an unresolved mandatory-refund obligation.
///
/// Returns `None` when zero unresolved alternate transfers remain; otherwise
/// returns a cleaned copy whose `alternate_transfers` array and top-level
/// `alternate_*` summary fields reflect only the remaining unresolved transfers.
pub(crate) fn filter_unresolved_alternate_diff(
    diff_obj: &serde_json::Value,
    refunded_txids: &[String],
    dismissed_unconfirmed_txids: &[String],
) -> Option<serde_json::Value> {
    let is_refunded = |txid: &str| {
        refunded_txids
            .iter()
            .any(|resolved| resolved.eq_ignore_ascii_case(txid))
    };
    let is_dismissed_unconfirmed = |txid: &str| {
        dismissed_unconfirmed_txids
            .iter()
            .any(|dismissed| dismissed.eq_ignore_ascii_case(txid))
    };
    let entries: Vec<serde_json::Value> = if let Some(arr) = diff_obj
        .get("alternate_transfers")
        .and_then(serde_json::Value::as_array)
        .filter(|arr| !arr.is_empty())
    {
        arr.clone()
    } else if let Some(txid) = diff_obj
        .get("alternate_txid")
        .and_then(serde_json::Value::as_str)
    {
        let mut entry = serde_json::json!({
            "txid": txid,
            "amount_minor": diff_obj.get("alternate_amount_minor").cloned().unwrap_or(serde_json::Value::Null),
            "finalized": diff_obj.get("alternate_finalized").cloned().unwrap_or(serde_json::Value::Null),
            "amount_matched": diff_obj.get("alternate_amount_matched").and_then(serde_json::Value::as_bool).unwrap_or(false),
            "confirmations": diff_obj.get("alternate_confirmations").cloned().unwrap_or(serde_json::Value::Null),
            "observed_at": diff_obj.get("observed_at").cloned().unwrap_or(serde_json::Value::Null),
        });
        if let Some(inc) = diff_obj.get("alternate_included") {
            entry["included"] = inc.clone();
        }
        if let Some(st) = diff_obj.get("alternate_status") {
            entry["status"] = st.clone();
        }
        if let Some(on_time) = diff_obj.get("alternate_paid_on_time") {
            entry["paid_on_time"] = on_time.clone();
        }
        if let Some(late) = diff_obj.get("late_settlement") {
            entry["late_settlement"] = late.clone();
        }
        vec![entry]
    } else {
        Vec::new()
    };

    let remaining: Vec<serde_json::Value> = entries
        .into_iter()
        .filter(|entry| {
            let Some(tx) = entry.get("txid").and_then(serde_json::Value::as_str) else {
                return true;
            };
            if is_refunded(tx) {
                return false;
            }
            if is_dismissed_unconfirmed(tx) && alternate_transfer_is_explicitly_unconfirmed(entry) {
                return false;
            }
            true
        })
        .collect();
    if remaining.is_empty() {
        return None;
    }

    let mut cleaned = diff_obj.clone();
    if let Some(map) = cleaned.as_object_mut() {
        if let Some(latest) = remaining.last() {
            if let Some(tx) = latest.get("txid") {
                map.insert("alternate_txid".into(), tx.clone());
            }
            if let Some(amt) = latest.get("amount_minor") {
                map.insert("alternate_amount_minor".into(), amt.clone());
            }
            if let Some(fin) = latest.get("finalized") {
                map.insert("alternate_finalized".into(), fin.clone());
            }
            if let Some(inc) = latest.get("included") {
                map.insert("alternate_included".into(), inc.clone());
            } else {
                map.remove("alternate_included");
            }
            if let Some(st) = latest.get("status") {
                map.insert("alternate_status".into(), st.clone());
            } else {
                map.remove("alternate_status");
            }
            if let Some(matched) = latest.get("amount_matched") {
                map.insert("alternate_amount_matched".into(), matched.clone());
            }
            if let Some(confs) = latest.get("confirmations") {
                map.insert("alternate_confirmations".into(), confs.clone());
            }
            if let Some(on_time) = latest.get("paid_on_time") {
                map.insert("alternate_paid_on_time".into(), on_time.clone());
            }
            if let Some(late) = latest.get("late_settlement") {
                map.insert("late_settlement".into(), late.clone());
            }
        }
        map.insert(
            "alternate_transfers".into(),
            serde_json::Value::Array(remaining),
        );
    }
    Some(cleaned)
}

/// Returns `true` when an alternate USDT transfer entry is explicitly
/// unconfirmed (zero confirmations, not finalized, not included, and status if
/// present is `unconfirmed` / `zero_confirmation`). Missing or unknown
/// confirmation metadata fails closed (`false`) so legacy or partial rows
/// cannot be dismissed without refunding confirmed funds.
fn alternate_transfer_is_explicitly_unconfirmed(entry: &serde_json::Value) -> bool {
    let confirmations_zero = entry
        .get("confirmations")
        .and_then(serde_json::Value::as_u64)
        == Some(0);
    let not_finalized = entry.get("finalized").and_then(serde_json::Value::as_bool) == Some(false);
    let not_included = match entry.get("included") {
        Some(v) => v.as_bool() == Some(false),
        None => true,
    };
    let status_ok = match entry.get("status") {
        Some(v) => matches!(v.as_str(), Some("unconfirmed" | "zero_confirmation")),
        None => true,
    };
    confirmations_zero && not_finalized && not_included && status_ok
}

/// Returns `true` when a `usdt_different_transfer` review carries any
/// unresolved alternate transfer that is confirmed, included, finalized, or
/// has unknown confirmation metadata (fail-closed), meaning `Dismissed` must
/// be refused and the row can close only as `Refunded` with a valid nonzero
/// Arbitrum transaction hash. Already-resolved txids recorded in
/// `resolved_alternate_txids` / `prior_resolution` are excluded so an
/// already-refunded transfer can never force a duplicate refund.
fn usdt_different_transfer_requires_refund(observation: Option<&serde_json::Value>) -> bool {
    let Some(obs) = observation else {
        return true;
    };
    let resolved_txids = collect_resolved_alternate_txids(obs);
    let is_resolved = |txid: &str| {
        resolved_txids
            .iter()
            .any(|resolved| resolved.eq_ignore_ascii_case(txid))
    };
    if let Some(arr) = obs
        .get("alternate_transfers")
        .and_then(serde_json::Value::as_array)
    {
        if !arr.is_empty() {
            return arr
                .iter()
                .filter(|entry| {
                    entry
                        .get("txid")
                        .and_then(serde_json::Value::as_str)
                        .is_none_or(|tx| !is_resolved(tx))
                })
                .any(|entry| !alternate_transfer_is_explicitly_unconfirmed(entry));
        }
    }
    if obs
        .get("alternate_txid")
        .and_then(serde_json::Value::as_str)
        .is_some_and(is_resolved)
    {
        return false;
    }
    let confirmations_zero = obs
        .get("alternate_confirmations")
        .and_then(serde_json::Value::as_u64)
        == Some(0);
    let not_finalized = obs
        .get("alternate_finalized")
        .and_then(serde_json::Value::as_bool)
        == Some(false);
    let not_included = match obs.get("alternate_included") {
        Some(v) => v.as_bool() == Some(false),
        None => true,
    };
    let status_ok = match obs.get("alternate_status") {
        Some(v) => matches!(v.as_str(), Some("unconfirmed" | "zero_confirmation")),
        None => true,
    };
    !(confirmations_zero && not_finalized && not_included && status_ok)
}

fn is_usdt_different_transfer_row(
    reason: &str,
    observation_status: Option<&str>,
    observation: Option<&serde_json::Value>,
) -> bool {
    reason == "upstream_inconsistent"
        && (observation_status == Some("usdt_different_transfer")
            || observation.is_some_and(|obs| {
                obs.get("alternate_transfers").is_some() || obs.get("alternate_txid").is_some()
            }))
}

/// One per-transfer Arbitrum USDT refund entry mapping a specific alternate
/// transfer tx hash (`alternate_txid`) on a `usdt_different_transfer` review to
/// its verified nonzero Arbitrum refund transaction hash (`refund_tx_hash`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlternateTransferRefund {
    pub alternate_txid: String,
    pub refund_tx_hash: String,
}

fn truncate_audit_note(text: &str) -> String {
    text.chars().take(500).collect()
}

/// Same as [`resolve_needs_review`], accepting an explicit `refund_tx_hash`
/// when resolving a USDT review as `ReviewOutcome::Refunded` with a separate
/// human-readable `note`. `Dismissed` is refused for confirmed-money reasons
/// (`payment_settled`, `other_rail`, and any `usdt_different_transfer` row
/// carrying a confirmed, included, finalized, or unknown-confirmation
/// alternate transfer). For multi-alternate `usdt_different_transfer` rows
/// carrying 2 or more unrefunded transfers, callers must use
/// [`resolve_needs_review_for_alternates`] to target each transfer explicitly.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_needs_review_with_refund_tx(
    pool: &PgPool,
    order_id: Uuid,
    invoice_id: Uuid,
    outcome: ReviewOutcome,
    note: &str,
    refund_tx_hash: Option<&str>,
    operator: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    resolve_needs_review_for_alternates(
        pool,
        order_id,
        invoice_id,
        outcome,
        note,
        refund_tx_hash,
        &[],
        operator,
        now,
    )
    .await
}

/// Outcome of resolving an open `needs_review` Paykit attempt via
/// [`resolve_needs_review_for_alternates_outcome`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlternateResolveOutcome {
    /// No open `needs_review` row matched `(order_id, invoice_id)`.
    NotFound,
    /// One or more targeted alternate transfers were recorded as refunded while
    /// the attempt remains in `needs_review` for `remaining_alternate_txids`.
    PartialRefund {
        remaining_alternate_txids: Vec<String>,
    },
    /// A non-`usdt_different_transfer` review was archived and handed off in
    /// place to `needs_review` for unresolved nested alternate transfers.
    HandedOff {
        remaining_alternate_txids: Vec<String>,
    },
    /// The attempt transitioned to terminal `state = 'resolved'`.
    Resolved,
}

/// Formats an [`AlternateResolveOutcome`] for the `paykit-attempts-admin` CLI,
/// guaranteeing partial refunds and nested-alternate handoffs are never
/// misreported as fully `resolved`.
pub fn format_cli_resolve_outcome(outcome: &AlternateResolveOutcome) -> anyhow::Result<String> {
    match outcome {
        AlternateResolveOutcome::NotFound => {
            anyhow::bail!("no released attempt with that order and invoice is waiting for review")
        }
        AlternateResolveOutcome::PartialRefund {
            remaining_alternate_txids,
        } => Ok(format!(
            "partial_refund recorded (still needs_review; {} remaining alternate transfer(s): {})",
            remaining_alternate_txids.len(),
            remaining_alternate_txids.join(", ")
        )),
        AlternateResolveOutcome::HandedOff {
            remaining_alternate_txids,
        } => Ok(format!(
            "handed_off (still needs_review; {} remaining alternate transfer(s): {})",
            remaining_alternate_txids.len(),
            remaining_alternate_txids.join(", ")
        )),
        AlternateResolveOutcome::Resolved => Ok("resolved".to_string()),
    }
}

/// Resolves an open `needs_review` Paykit attempt with explicit per-transfer
/// refund targeting for multi-alternate `usdt_different_transfer` rows.
///
/// Returns `Ok(true)` when a partial refund, handoff, or full resolution was
/// recorded, and `Ok(false)` when no matching `needs_review` row existed.
/// Callers that distinguish partial refunds from final resolution (such as
/// `paykit-attempts-admin`) should use
/// [`resolve_needs_review_for_alternates_outcome`].
#[allow(clippy::too_many_arguments)]
pub async fn resolve_needs_review_for_alternates(
    pool: &PgPool,
    order_id: Uuid,
    invoice_id: Uuid,
    outcome: ReviewOutcome,
    note: &str,
    refund_tx_hash: Option<&str>,
    alternate_refunds: &[AlternateTransferRefund],
    operator: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let result = resolve_needs_review_for_alternates_outcome(
        pool,
        order_id,
        invoice_id,
        outcome,
        note,
        refund_tx_hash,
        alternate_refunds,
        operator,
        now,
    )
    .await?;
    Ok(!matches!(result, AlternateResolveOutcome::NotFound))
}

/// Resolves an open `needs_review` Paykit attempt with explicit per-transfer
/// refund targeting and returns a typed [`AlternateResolveOutcome`]
/// distinguishing partial refunds and handoffs from final resolution.
///
/// When resolving a `usdt_different_transfer` review as `ReviewOutcome::Refunded`:
/// - With empty `alternate_refunds` and at most 1 unrefunded alternate transfer,
///   `refund_tx_hash` (or `note`) covers that single transfer and resolves the
///   row cleanly.
/// - With empty `alternate_refunds` and 2 or more unrefunded alternate transfers,
///   returns an error so unrefunded transfers can never be silently marked refunded.
/// - With `alternate_refunds` naming a strict subset of unrefunded alternates,
///   records each targeted transfer's refund in `paykit_attempt_resolutions` and
///   `observation.alternate_refunds` / `observation.refunded_alternate_txids`
///   while keeping the attempt in `needs_review` and returning
///   [`AlternateResolveOutcome::PartialRefund`].
/// - Once all unrefunded alternates are covered (in one batch or on the final
///   partial refund), transitions the attempt to `resolved` and returns
///   [`AlternateResolveOutcome::Resolved`].
#[allow(clippy::too_many_arguments)]
pub async fn resolve_needs_review_for_alternates_outcome(
    pool: &PgPool,
    order_id: Uuid,
    invoice_id: Uuid,
    outcome: ReviewOutcome,
    note: &str,
    refund_tx_hash: Option<&str>,
    alternate_refunds: &[AlternateTransferRefund],
    operator: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<AlternateResolveOutcome> {
    let note = note.trim();
    let operator = operator.trim();
    if note.is_empty() || note.chars().count() > 500 {
        anyhow::bail!("the note must be 1 to 500 characters");
    }
    if operator.is_empty() || operator.chars().count() > 128 {
        anyhow::bail!("the operator must be 1 to 128 characters");
    }
    if outcome == ReviewOutcome::Dismissed && refund_tx_hash.is_some() {
        anyhow::bail!("refund_tx_hash cannot be supplied for a dismissed resolution");
    }
    if outcome == ReviewOutcome::Dismissed && !alternate_refunds.is_empty() {
        anyhow::bail!("alternate_refunds cannot be supplied for a dismissed resolution");
    }
    if !alternate_refunds.is_empty() && refund_tx_hash.is_some() {
        anyhow::bail!(
            "supply refund transaction hashes inside alternate_refunds rather than both \
             refund_tx_hash and alternate_refunds"
        );
    }
    let mut tx = pool.begin().await?;
    // Lock the parent order row FOR KEY SHARE before locking
    // `paykit_superseded_attempts` so `resolve_needs_review` serializes
    // cleanly against `recheck_stale_usdt_finality_once`, `confirm_usdt_finality`,
    // and `apply_settled_status` (global DAG: payments -> orders ->
    // paykit_superseded_attempts -> refund-tx advisory lock ->
    // paykit_attempt_resolutions) and observes any concurrent finality promotion
    // under lock.
    let order_finality: Option<Option<String>> =
        sqlx::query_scalar("SELECT payment_finality FROM orders WHERE id = $1 FOR KEY SHARE")
            .bind(order_id)
            .fetch_optional(&mut *tx)
            .await?;
    let row: Option<(String, Option<String>, Option<serde_json::Value>)> = sqlx::query_as(
        "SELECT review_reason, observation->>'status', observation \
         FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2 AND state = 'needs_review' FOR UPDATE",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((reason, observation_status, observation)) = row else {
        tx.rollback().await?;
        return Ok(AlternateResolveOutcome::NotFound);
    };
    let preserved_resolved_alts = observation
        .as_ref()
        .map(collect_resolved_alternate_txids)
        .unwrap_or_default();
    let preserved_dismissed_alts = observation
        .as_ref()
        .map(collect_dismissed_unconfirmed_alternate_txids)
        .unwrap_or_default();
    let is_top_level_diff = is_usdt_different_transfer_row(
        &reason,
        observation_status.as_deref(),
        observation.as_ref(),
    );
    if !alternate_refunds.is_empty() && !is_top_level_diff {
        tx.rollback().await?;
        anyhow::bail!("alternate_refunds is only valid for usdt_different_transfer reviews");
    }
    if outcome == ReviewOutcome::Refunded
        && reason == "detected_unconfirmed"
        && matches!(
            observation_status.as_deref(),
            Some("usdt_finality_pending" | "usdt_finality_reverted")
        )
        && order_finality.flatten().as_deref() == Some("final")
    {
        tx.rollback().await?;
        anyhow::bail!(
            "order {order_id} USDT payment finality is already final; cannot resolve its \
             stale finality review as refunded"
        );
    }
    if outcome == ReviewOutcome::Dismissed
        && !matches!(
            reason.as_str(),
            "detected_unconfirmed" | "upstream_inconsistent"
        )
    {
        tx.rollback().await?;
        anyhow::bail!(
            "{reason} is confirmed money the order did not take: it closes only as refunded \
             with the refund reference"
        );
    }
    if outcome == ReviewOutcome::Dismissed
        && is_top_level_diff
        && usdt_different_transfer_requires_refund(observation.as_ref())
    {
        tx.rollback().await?;
        anyhow::bail!(
            "usdt_different_transfer carries a confirmed, included, or unverified alternate \
             USDT transfer: it closes only as refunded with a valid nonzero Arbitrum refund \
             transaction hash"
        );
    }

    // Per-transfer refund accounting for `usdt_different_transfer` rows: never
    // let a single refund hash silently mark multiple unrefunded alternate
    // transfers as refunded, and keep partial refunds in `needs_review` with
    // the remaining unrefunded transfers intact.
    if outcome == ReviewOutcome::Refunded && is_top_level_diff {
        let existing_alt_refunds: serde_json::Map<String, serde_json::Value> = observation
            .as_ref()
            .map(collect_alternate_refunds)
            .unwrap_or_default();
        let unrefunded_txids: Vec<String> = observation
            .as_ref()
            .and_then(|obs| {
                filter_unresolved_alternate_diff(
                    obs,
                    &preserved_resolved_alts,
                    &preserved_dismissed_alts,
                )
            })
            .and_then(|filtered| {
                filtered
                    .get("alternate_transfers")
                    .and_then(serde_json::Value::as_array)
                    .map(|arr| {
                        let mut out = Vec::new();
                        for entry in arr {
                            if let Some(tx_str) =
                                entry.get("txid").and_then(serde_json::Value::as_str)
                            {
                                let norm = tx_str.to_ascii_lowercase();
                                if !out.contains(&norm) {
                                    out.push(norm);
                                }
                            }
                        }
                        out
                    })
            })
            .unwrap_or_default();

        let existing_hash_used_for_other_alt = |alt_tx: &str, ref_hash: &str| {
            existing_alt_refunds.iter().any(|(other_alt, rec)| {
                !other_alt.eq_ignore_ascii_case(alt_tx)
                    && rec
                        .get("refund_tx_hash")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|h| h.eq_ignore_ascii_case(ref_hash))
            })
        };

        let mut covered: Vec<(String, String)> = Vec::new();
        let fallback_single_hash: Option<String>;
        if alternate_refunds.is_empty() {
            if unrefunded_txids.len() > 1 {
                tx.rollback().await?;
                anyhow::bail!(
                    "usdt_different_transfer has {} unrefunded alternate transfers ({}); \
                     specify per-transfer alternate_refunds so unrefunded transfers are not \
                     silently suppressed",
                    unrefunded_txids.len(),
                    unrefunded_txids.join(", ")
                );
            }
            let candidate = refund_tx_hash.map(str::trim).unwrap_or(note);
            let Some(normalized) =
                crate::refund_destination::normalize_nonzero_transaction_hash(candidate)
            else {
                tx.rollback().await?;
                anyhow::bail!(
                    "USDT refund resolution requires a valid nonzero Arbitrum transaction hash \
                     (0x followed by 64 hex characters)"
                );
            };
            if let Some(only_alt) = unrefunded_txids.first() {
                if existing_hash_used_for_other_alt(only_alt, &normalized) {
                    tx.rollback().await?;
                    anyhow::bail!(
                        "this Arbitrum transaction hash is already recorded as the refund of \
                         another alternate transfer on this review"
                    );
                }
                covered.push((only_alt.clone(), normalized.clone()));
            }
            if !crate::refund_destination::claim_unique_usdt_refund_tx_for_obligation(
                &mut tx,
                crate::refund_destination::UsdtRefundObligation::AttemptResolution,
                &normalized,
            )
            .await?
            {
                tx.rollback().await?;
                anyhow::bail!(
                    "this Arbitrum transaction hash is already recorded as the refund of another refund obligation"
                );
            }
            fallback_single_hash = Some(normalized);
        } else {
            fallback_single_hash = None;
            let mut batch_hashes: Vec<String> = Vec::new();
            for item in alternate_refunds {
                let Some(norm_alt) = crate::refund_destination::normalize_nonzero_transaction_hash(
                    item.alternate_txid.trim(),
                ) else {
                    tx.rollback().await?;
                    anyhow::bail!(
                        "alternate_txid must be a valid nonzero Arbitrum transaction hash \
                         (0x followed by 64 hex characters)"
                    );
                };
                if covered
                    .iter()
                    .any(|(seen_alt, _)| seen_alt.eq_ignore_ascii_case(&norm_alt))
                {
                    tx.rollback().await?;
                    anyhow::bail!("duplicate alternate_txid {norm_alt} in alternate_refunds");
                }
                if !unrefunded_txids
                    .iter()
                    .any(|u| u.eq_ignore_ascii_case(&norm_alt))
                {
                    tx.rollback().await?;
                    anyhow::bail!(
                        "alternate_txid {norm_alt} is not an unrefunded alternate transfer on \
                         this review"
                    );
                }
                let Some(norm_ref) = crate::refund_destination::normalize_nonzero_transaction_hash(
                    item.refund_tx_hash.trim(),
                ) else {
                    tx.rollback().await?;
                    anyhow::bail!(
                        "USDT refund resolution requires a valid nonzero Arbitrum transaction hash \
                         (0x followed by 64 hex characters)"
                    );
                };
                if existing_hash_used_for_other_alt(&norm_alt, &norm_ref)
                    || batch_hashes
                        .iter()
                        .any(|h| h.eq_ignore_ascii_case(&norm_ref))
                {
                    tx.rollback().await?;
                    anyhow::bail!(
                        "this Arbitrum transaction hash is already recorded as the refund of \
                         another alternate transfer on this review"
                    );
                }
                batch_hashes.push(norm_ref.clone());
                covered.push((norm_alt, norm_ref));
            }
            // Acquire leaf refund-tx advisory locks in deterministic sorted
            // order so concurrent multi-hash batches never deadlock.
            batch_hashes.sort();
            for norm_ref in &batch_hashes {
                if !crate::refund_destination::claim_unique_usdt_refund_tx_for_obligation(
                    &mut tx,
                    crate::refund_destination::UsdtRefundObligation::AttemptResolution,
                    norm_ref,
                )
                .await?
                {
                    tx.rollback().await?;
                    anyhow::bail!(
                        "this Arbitrum transaction hash is already recorded as the refund of another refund obligation"
                    );
                }
            }
        }

        let mut updated_refunded_alts = preserved_resolved_alts.clone();
        let mut updated_alt_refunds = existing_alt_refunds;
        for (alt_tx, ref_tx) in &covered {
            if !updated_refunded_alts
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(alt_tx))
            {
                updated_refunded_alts.push(alt_tx.clone());
            }
            updated_alt_refunds.insert(
                alt_tx.clone(),
                serde_json::json!({
                    "refund_tx_hash": ref_tx,
                    "note": note,
                    "operator": operator,
                    "recorded_at": now,
                }),
            );
        }
        let remaining_unrefunded: Vec<String> = unrefunded_txids
            .iter()
            .filter(|u| {
                !covered
                    .iter()
                    .any(|(alt_tx, _)| alt_tx.eq_ignore_ascii_case(u))
            })
            .cloned()
            .collect();

        if !remaining_unrefunded.is_empty() {
            // Partial refund: record immutable audit rows for every covered
            // transfer, strip ONLY the newly refunded transfer(s) from the
            // open `alternate_transfers`, and keep the row in `needs_review`
            // until all remaining alternates are resolved.
            for (alt_tx, ref_tx) in &covered {
                let partial_note = truncate_audit_note(&format!("[alt:{alt_tx}] {note}"));
                record_attempt_resolution_with_refund_tx(
                    &mut tx,
                    order_id,
                    invoice_id,
                    "refunded",
                    Some(reason.as_str()),
                    observation_status.as_deref(),
                    &partial_note,
                    Some(ref_tx.as_str()),
                    operator,
                    now,
                )
                .await?;
            }
            let mut next_obs = observation
                .as_ref()
                .and_then(|obs| {
                    filter_unresolved_alternate_diff(
                        obs,
                        &updated_refunded_alts,
                        &preserved_dismissed_alts,
                    )
                })
                .unwrap_or_else(|| observation.clone().unwrap_or_else(|| serde_json::json!({})));
            if let Some(map) = next_obs.as_object_mut() {
                map.insert(
                    "status".into(),
                    serde_json::json!("usdt_different_transfer"),
                );
                map.insert(
                    "refunded_alternate_txids".into(),
                    serde_json::json!(updated_refunded_alts),
                );
                map.insert(
                    "resolved_alternate_txids".into(),
                    serde_json::json!(updated_refunded_alts),
                );
                map.insert(
                    "alternate_refunds".into(),
                    serde_json::Value::Object(updated_alt_refunds),
                );
                if !preserved_dismissed_alts.is_empty() {
                    map.insert(
                        "dismissed_unconfirmed_alternate_txids".into(),
                        serde_json::json!(preserved_dismissed_alts),
                    );
                }
            }
            let updated = sqlx::query(
                "UPDATE paykit_superseded_attempts \
                 SET observation = $3, closed_at = $4 \
                 WHERE order_id = $1 AND invoice_id = $2 \
                   AND state = 'needs_review' AND review_reason = $5",
            )
            .bind(order_id)
            .bind(invoice_id)
            .bind(&next_obs)
            .bind(now)
            .bind(&reason)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            if updated.rows_affected() == 1 {
                tracing::info!(
                    order_id = %order_id,
                    invoice_id = %invoice_id,
                    covered_count = covered.len(),
                    remaining_count = remaining_unrefunded.len(),
                    "recorded partial alternate USDT transfer refund; review remains open"
                );
                return Ok(AlternateResolveOutcome::PartialRefund {
                    remaining_alternate_txids: remaining_unrefunded,
                });
            }
            return Ok(AlternateResolveOutcome::NotFound);
        }

        // All unrefunded alternate transfers are now covered: write audit
        // row(s) BEFORE updating `paykit_superseded_attempts` so migration
        // `0115`'s capture trigger deduplicates cleanly, and persist explicit
        // `refunded_alternate_txids` + `alternate_refunds` on the resolved row.
        if covered.len() <= 1 {
            let single_ref = covered
                .first()
                .map(|(_, ref_tx)| ref_tx.as_str())
                .or(fallback_single_hash.as_deref());
            record_attempt_resolution_with_refund_tx(
                &mut tx,
                order_id,
                invoice_id,
                "refunded",
                Some(reason.as_str()),
                observation_status.as_deref(),
                note,
                single_ref,
                operator,
                now,
            )
            .await?;
        } else {
            for (alt_tx, ref_tx) in &covered {
                let batch_note = truncate_audit_note(&format!("[alt:{alt_tx}] {note}"));
                record_attempt_resolution_with_refund_tx(
                    &mut tx,
                    order_id,
                    invoice_id,
                    "refunded",
                    Some(reason.as_str()),
                    observation_status.as_deref(),
                    &batch_note,
                    Some(ref_tx.as_str()),
                    operator,
                    now,
                )
                .await?;
            }
            record_attempt_resolution_with_refund_tx(
                &mut tx,
                order_id,
                invoice_id,
                "refunded",
                Some(reason.as_str()),
                observation_status.as_deref(),
                note,
                None,
                operator,
                now,
            )
            .await?;
        }
        let mut final_obs = observation.unwrap_or_else(|| serde_json::json!({}));
        if let Some(map) = final_obs.as_object_mut() {
            if !updated_refunded_alts.is_empty() {
                map.insert(
                    "refunded_alternate_txids".into(),
                    serde_json::json!(updated_refunded_alts),
                );
                map.insert(
                    "resolved_alternate_txids".into(),
                    serde_json::json!(updated_refunded_alts),
                );
            }
            if !updated_alt_refunds.is_empty() {
                map.insert(
                    "alternate_refunds".into(),
                    serde_json::Value::Object(updated_alt_refunds),
                );
            }
        }
        let resolved = sqlx::query(
            "UPDATE paykit_superseded_attempts \
             SET state = 'resolved', observation = $7, resolution_outcome = 'refunded', \
                 resolution_note = $3, resolved_by = $4, resolved_at = $5 \
             WHERE order_id = $1 AND invoice_id = $2 \
               AND state = 'needs_review' AND review_reason = $6",
        )
        .bind(order_id)
        .bind(invoice_id)
        .bind(note)
        .bind(operator)
        .bind(now)
        .bind(&reason)
        .bind(&final_obs)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        if resolved.rows_affected() == 1 {
            tracing::info!(
                order_id = %order_id,
                invoice_id = %invoice_id,
                outcome = "refunded",
                "released paykit attempt review resolved"
            );
            return Ok(AlternateResolveOutcome::Resolved);
        }
        return Ok(AlternateResolveOutcome::NotFound);
    }

    let validated_refund_tx = if outcome == ReviewOutcome::Refunded {
        if is_usdt_attempt_review(&reason, observation_status.as_deref(), observation.as_ref()) {
            let candidate = refund_tx_hash.map(str::trim).unwrap_or(note);
            let Some(normalized) =
                crate::refund_destination::normalize_nonzero_transaction_hash(candidate)
            else {
                tx.rollback().await?;
                anyhow::bail!(
                    "USDT refund resolution requires a valid nonzero Arbitrum transaction hash \
                     (0x followed by 64 hex characters)"
                );
            };
            if !crate::refund_destination::claim_unique_usdt_refund_tx_for_obligation(
                &mut tx,
                crate::refund_destination::UsdtRefundObligation::AttemptResolution,
                &normalized,
            )
            .await?
            {
                tx.rollback().await?;
                anyhow::bail!(
                    "this Arbitrum transaction hash is already recorded as the refund of another refund obligation"
                );
            }
            Some(normalized)
        } else {
            if refund_tx_hash.is_some() {
                tx.rollback().await?;
                anyhow::bail!("refund_tx_hash is only valid when resolving a USDT refund review");
            }
            if note == crate::refund_destination::ZERO_BARE_TRANSACTION_HASH
                || note.eq_ignore_ascii_case(crate::refund_destination::ZERO_TRANSACTION_HASH)
            {
                tx.rollback().await?;
                anyhow::bail!("a refund transaction reference cannot be an all-zero hash");
            }
            None
        }
    } else {
        None
    };
    // When resolving ANY non-`usdt_different_transfer` open review (including
    // `payment_settled` second-rail reviews AND `detected_unconfirmed` /
    // `usdt_finality_*` reviews) that carries unresolved nested
    // `prior_usdt_different_transfer` or `usdt_different_transfer` alternates,
    // archive ONLY the primary/second-rail resolution directly into
    // `paykit_attempt_resolutions` and atomically hand off the
    // `paykit_superseded_attempts` row IN PLACE to `state = 'needs_review'`,
    // `review_reason = 'upstream_inconsistent'`,
    // `observation.status = 'usdt_different_transfer'` so confirmed alternate
    // USDT transfer obligations can never be discarded from the operator queue.
    let nested_diff = if !is_top_level_diff {
        observation.as_ref().and_then(|obs| {
            obs.get("prior_usdt_different_transfer")
                .or_else(|| obs.get("usdt_different_transfer"))
                .and_then(|v| {
                    filter_unresolved_alternate_diff(
                        v,
                        &preserved_resolved_alts,
                        &preserved_dismissed_alts,
                    )
                })
        })
    } else {
        None
    };
    let final_outcome = if let Some(mut diff_obj) = nested_diff {
        let handed_off_remaining: Vec<String> = diff_obj
            .get("alternate_transfers")
            .and_then(serde_json::Value::as_array)
            .map(|arr| {
                let mut out = Vec::new();
                for entry in arr {
                    if let Some(tx_str) = entry.get("txid").and_then(serde_json::Value::as_str) {
                        let norm = tx_str.to_ascii_lowercase();
                        if !out.contains(&norm) {
                            out.push(norm);
                        }
                    }
                }
                out
            })
            .unwrap_or_default();
        if let Some(map) = diff_obj.as_object_mut() {
            map.insert(
                "status".into(),
                serde_json::json!("usdt_different_transfer"),
            );
            let mut prior_res = serde_json::json!({
                "outcome": outcome.as_str(),
                "note": note,
                "resolved_by": operator,
                "resolved_at": now,
                "review_reason": reason,
                "status": observation_status,
            });
            if let Some(ref tx_hash) = validated_refund_tx {
                prior_res["refund_tx_hash"] = serde_json::json!(tx_hash);
            }
            if let Some(prev_pr) = map.get("prior_resolution").cloned() {
                prior_res["prior_resolution"] = prev_pr;
            }
            map.insert("prior_resolution".into(), prior_res);
            let mut merged_alt_refunds =
                collect_alternate_refunds(&serde_json::Value::Object(map.clone()));
            if let Some(outer) = observation.as_ref() {
                if let Some(stale) = outer.get("usdt_finality_stale") {
                    map.entry("usdt_finality_stale".to_string())
                        .or_insert_with(|| stale.clone());
                }
                for (k, v) in collect_alternate_refunds(outer) {
                    merged_alt_refunds.entry(k).or_insert(v);
                }
            }
            if !merged_alt_refunds.is_empty() {
                map.insert(
                    "alternate_refunds".into(),
                    serde_json::Value::Object(merged_alt_refunds),
                );
            }
            if !preserved_resolved_alts.is_empty() {
                map.insert(
                    "refunded_alternate_txids".into(),
                    serde_json::json!(preserved_resolved_alts),
                );
                map.insert(
                    "resolved_alternate_txids".into(),
                    serde_json::json!(preserved_resolved_alts),
                );
            }
            if !preserved_dismissed_alts.is_empty() {
                map.insert(
                    "dismissed_unconfirmed_alternate_txids".into(),
                    serde_json::json!(preserved_dismissed_alts),
                );
            }
        }
        // Record the audit row FIRST (with exact `refund_tx_hash`) before
        // updating `paykit_superseded_attempts`.
        record_attempt_resolution_with_refund_tx(
            &mut tx,
            order_id,
            invoice_id,
            outcome.as_str(),
            Some(reason.as_str()),
            observation_status.as_deref(),
            note,
            validated_refund_tx.as_deref(),
            operator,
            now,
        )
        .await?;
        let handed_off = sqlx::query(
            "UPDATE paykit_superseded_attempts \
             SET state = 'needs_review', \
                 review_reason = 'upstream_inconsistent', \
                 observation = $3, \
                 closed_at = $4, \
                 resolution_outcome = NULL, \
                 resolution_note = NULL, \
                 resolved_by = NULL, \
                 resolved_at = NULL \
             WHERE order_id = $1 AND invoice_id = $2 \
               AND state = 'needs_review' AND review_reason = $5",
        )
        .bind(order_id)
        .bind(invoice_id)
        .bind(&diff_obj)
        .bind(now)
        .bind(&reason)
        .execute(&mut *tx)
        .await?;
        if handed_off.rows_affected() == 1 {
            AlternateResolveOutcome::HandedOff {
                remaining_alternate_txids: handed_off_remaining,
            }
        } else {
            AlternateResolveOutcome::NotFound
        }
    } else {
        // Insert into `paykit_attempt_resolutions` BEFORE updating
        // `paykit_superseded_attempts` so `refund_tx_hash` is persisted
        // explicitly even when `note` is freeform alongside `--refund-tx`, and
        // migration `0115`'s AFTER trigger deduplicates cleanly.
        record_attempt_resolution_with_refund_tx(
            &mut tx,
            order_id,
            invoice_id,
            outcome.as_str(),
            Some(reason.as_str()),
            observation_status.as_deref(),
            note,
            validated_refund_tx.as_deref(),
            operator,
            now,
        )
        .await?;
        let resolved = sqlx::query(
            "UPDATE paykit_superseded_attempts SET state = 'resolved', resolution_outcome = $3, \
             resolution_note = $4, resolved_by = $5, resolved_at = $6 \
             WHERE order_id = $1 AND invoice_id = $2 AND state = 'needs_review' \
             AND ($3 = 'refunded' OR review_reason IN ('detected_unconfirmed', 'upstream_inconsistent'))",
        )
        .bind(order_id)
        .bind(invoice_id)
        .bind(outcome.as_str())
        .bind(note)
        .bind(operator)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if resolved.rows_affected() == 1 {
            AlternateResolveOutcome::Resolved
        } else {
            AlternateResolveOutcome::NotFound
        }
    };
    tx.commit().await?;
    if !matches!(final_outcome, AlternateResolveOutcome::NotFound) {
        tracing::info!(
            order_id = %order_id,
            invoice_id = %invoice_id,
            outcome = outcome.as_str(),
            "released paykit attempt review resolved"
        );
    }
    Ok(final_outcome)
}

#[derive(sqlx::FromRow)]
struct PromotionReviewRow {
    state: String,
    review_reason: Option<String>,
    observation_status: Option<String>,
    observation: Option<serde_json::Value>,
    resolution_outcome: Option<String>,
    resolution_note: Option<String>,
    resolved_by: Option<String>,
    resolved_at: Option<DateTime<Utc>>,
}

/// Closes an open `detected_unconfirmed` / `usdt_finality_*` review row when
/// the order's USDT payment promotes to `final`.
///
/// Defense-in-depth across rolling deploys and all interleavings:
/// - If an open `detected_unconfirmed` / `usdt_finality_*` row carries an
///   unresolved nested `prior_usdt_different_transfer` or `usdt_different_transfer`,
///   transitions it atomically to `state = 'needs_review'`,
///   `review_reason = 'upstream_inconsistent'`,
///   `observation.status = 'usdt_different_transfer'` instead of dismissing it.
/// - If an already-resolved `payment_settled` row (e.g., from an earlier
///   rolling-deploy replica) carries unresolved nested `usdt_different_transfer`
///   alternates, reopens it atomically to `state = 'needs_review'`,
///   `review_reason = 'upstream_inconsistent'`,
///   `observation.status = 'usdt_different_transfer'` preserving all unresolved
///   alternates and the archived second-rail resolution.
pub(crate) async fn close_usdt_finality_review_on_promotion(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    invoice_id: Uuid,
    note: &str,
    operator: &str,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    let existing: Option<PromotionReviewRow> = sqlx::query_as(
        "SELECT state, review_reason, observation->>'status' AS observation_status, \
                observation, resolution_outcome, resolution_note, resolved_by, resolved_at \
         FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2 \
           AND ((state = 'needs_review' \
                 AND review_reason = 'detected_unconfirmed' \
                 AND observation->>'status' IN ('usdt_finality_pending', 'usdt_finality_reverted')) \
                OR (state = 'resolved' AND review_reason = 'payment_settled')) \
         FOR UPDATE",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = existing else {
        return Ok(());
    };
    let preserved_resolved_alts = row
        .observation
        .as_ref()
        .map(collect_resolved_alternate_txids)
        .unwrap_or_default();
    let preserved_dismissed_alts = row
        .observation
        .as_ref()
        .map(collect_dismissed_unconfirmed_alternate_txids)
        .unwrap_or_default();
    let nested_diff = row.observation.as_ref().and_then(|obs| {
        obs.get("prior_usdt_different_transfer")
            .or_else(|| obs.get("usdt_different_transfer"))
            .and_then(|v| {
                filter_unresolved_alternate_diff(
                    v,
                    &preserved_resolved_alts,
                    &preserved_dismissed_alts,
                )
            })
    });
    if row.state == "resolved" && row.review_reason.as_deref() == Some("payment_settled") {
        let Some(mut diff_obj) = nested_diff else {
            return Ok(());
        };
        if let (Some(outcome), Some(res_note), Some(res_by), Some(res_at)) = (
            row.resolution_outcome.as_deref(),
            row.resolution_note.as_deref(),
            row.resolved_by.as_deref(),
            row.resolved_at,
        ) {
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
            .bind(res_note)
            .bind(res_by)
            .bind(res_at)
            .fetch_one(&mut **tx)
            .await?;
            if !already_archived {
                record_attempt_resolution(
                    tx,
                    order_id,
                    invoice_id,
                    outcome,
                    row.review_reason.as_deref(),
                    row.observation_status.as_deref(),
                    res_note,
                    res_by,
                    res_at,
                )
                .await?;
            }
            if let Some(map) = diff_obj.as_object_mut() {
                map.insert(
                    "prior_resolution".into(),
                    serde_json::json!({
                        "outcome": outcome,
                        "note": res_note,
                        "resolved_by": res_by,
                        "resolved_at": res_at,
                        "review_reason": row.review_reason,
                        "status": row.observation_status,
                    }),
                );
            }
        }
        if let Some(map) = diff_obj.as_object_mut() {
            map.insert(
                "status".into(),
                serde_json::json!("usdt_different_transfer"),
            );
            map.insert("finality_confirmed_at".into(), serde_json::json!(now));
            map.insert("finality_confirmed_note".into(), serde_json::json!(note));
            let mut merged_alt_refunds =
                collect_alternate_refunds(&serde_json::Value::Object(map.clone()));
            if let Some(outer) = row.observation.as_ref() {
                for (k, v) in collect_alternate_refunds(outer) {
                    merged_alt_refunds.entry(k).or_insert(v);
                }
            }
            if !merged_alt_refunds.is_empty() {
                map.insert(
                    "alternate_refunds".into(),
                    serde_json::Value::Object(merged_alt_refunds),
                );
            }
            if !preserved_resolved_alts.is_empty() {
                map.insert(
                    "refunded_alternate_txids".into(),
                    serde_json::json!(preserved_resolved_alts),
                );
                map.insert(
                    "resolved_alternate_txids".into(),
                    serde_json::json!(preserved_resolved_alts),
                );
            }
            if !preserved_dismissed_alts.is_empty() {
                map.insert(
                    "dismissed_unconfirmed_alternate_txids".into(),
                    serde_json::json!(preserved_dismissed_alts),
                );
            }
        }
        sqlx::query(
            "UPDATE paykit_superseded_attempts \
             SET state = 'needs_review', \
                 review_reason = 'upstream_inconsistent', \
                 observation = $3, \
                 closed_at = $4, \
                 resolution_outcome = NULL, \
                 resolution_note = NULL, \
                 resolved_by = NULL, \
                 resolved_at = NULL \
             WHERE order_id = $1 AND invoice_id = $2 \
               AND state = 'resolved' AND review_reason = 'payment_settled'",
        )
        .bind(order_id)
        .bind(invoice_id)
        .bind(&diff_obj)
        .bind(now)
        .execute(&mut **tx)
        .await?;
        return Ok(());
    }
    if let Some(mut diff_obj) = nested_diff {
        if let Some(map) = diff_obj.as_object_mut() {
            map.insert(
                "status".into(),
                serde_json::json!("usdt_different_transfer"),
            );
            map.insert("finality_confirmed_at".into(), serde_json::json!(now));
            map.insert("finality_confirmed_note".into(), serde_json::json!(note));
            let mut merged_alt_refunds =
                collect_alternate_refunds(&serde_json::Value::Object(map.clone()));
            if let Some(outer) = row.observation.as_ref() {
                if let Some(pr) = outer.get("prior_resolution") {
                    map.entry("prior_resolution".to_string())
                        .or_insert_with(|| pr.clone());
                }
                for (k, v) in collect_alternate_refunds(outer) {
                    merged_alt_refunds.entry(k).or_insert(v);
                }
            }
            if !merged_alt_refunds.is_empty() {
                map.insert(
                    "alternate_refunds".into(),
                    serde_json::Value::Object(merged_alt_refunds),
                );
            }
            if !preserved_resolved_alts.is_empty() {
                map.insert(
                    "refunded_alternate_txids".into(),
                    serde_json::json!(preserved_resolved_alts),
                );
                map.insert(
                    "resolved_alternate_txids".into(),
                    serde_json::json!(preserved_resolved_alts),
                );
            }
            if !preserved_dismissed_alts.is_empty() {
                map.insert(
                    "dismissed_unconfirmed_alternate_txids".into(),
                    serde_json::json!(preserved_dismissed_alts),
                );
            }
        }
        sqlx::query(
            "UPDATE paykit_superseded_attempts \
             SET state = 'needs_review', \
                 review_reason = 'upstream_inconsistent', \
                 observation = $3, \
                 closed_at = $4, \
                 resolution_outcome = NULL, \
                 resolution_note = NULL, \
                 resolved_by = NULL, \
                 resolved_at = NULL \
             WHERE order_id = $1 AND invoice_id = $2 AND state = 'needs_review' \
               AND review_reason = 'detected_unconfirmed' \
               AND observation->>'status' IN ('usdt_finality_pending', 'usdt_finality_reverted')",
        )
        .bind(order_id)
        .bind(invoice_id)
        .bind(&diff_obj)
        .bind(now)
        .execute(&mut **tx)
        .await?;
        return Ok(());
    }
    sqlx::query(
        "UPDATE paykit_superseded_attempts SET state = 'resolved', \
         resolution_outcome = 'dismissed', resolution_note = $3, \
         resolved_by = $4, resolved_at = $5 \
         WHERE order_id = $1 AND invoice_id = $2 AND state = 'needs_review' \
         AND review_reason = 'detected_unconfirmed' \
         AND observation->>'status' IN ('usdt_finality_pending', 'usdt_finality_reverted')",
    )
    .bind(order_id)
    .bind(invoice_id)
    .bind(note)
    .bind(operator)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Operator recovery for a paid USDT order whose `payment_finality` remained
/// `pending` or `reverted` past the automatic 7-day polling cutoff: marks the
/// order's `payment_finality = 'final'`, appends an audited
/// `payment.finality_confirmed` event, durably stores the mandatory operator
/// note in `paykit_attempt_resolutions`, and resolves any matching open
/// `usdt_finality_*` `needs_review` row in the same transaction so manual
/// fulfillment and connector order pushes can proceed. Refuses if a USDT
/// finality review for this order and invoice was already resolved as `refunded`.
pub async fn confirm_usdt_finality(
    pool: &PgPool,
    order_id: Uuid,
    invoice_id: Uuid,
    note: &str,
    operator: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<bool> {
    let note = note.trim();
    let operator = operator.trim();
    if note.is_empty() || note.chars().count() > 500 {
        anyhow::bail!("the note must be 1 to 500 characters");
    }
    if operator.is_empty() || operator.chars().count() > 128 {
        anyhow::bail!("the operator must be 1 to 128 characters");
    }
    let mut tx = pool.begin().await?;
    let payment_state: Option<(String,)> =
        sqlx::query_as("SELECT state FROM payments WHERE order_id = $1 FOR UPDATE")
            .bind(order_id)
            .fetch_optional(&mut *tx)
            .await?;
    if payment_state.as_ref().map(|(state,)| state.as_str()) != Some("confirmed") {
        tx.rollback().await?;
        return Ok(false);
    }
    let Some(order) = fetch_order_for_update(&mut tx, order_id).await? else {
        tx.rollback().await?;
        return Ok(false);
    };
    let poll_days = crate::workers::USDT_FINALITY_POLL_DAYS;
    let Some(previous_finality) = order
        .payment_finality
        .as_deref()
        .filter(|f| matches!(*f, "pending" | "reverted"))
        .map(str::to_owned)
    else {
        tx.rollback().await?;
        return Ok(false);
    };
    if order.payment_method.as_deref() != Some("paykit")
        || order.payment_asset.as_deref() != Some("USDT")
        || order.paykit_api.as_deref() != Some("upstream")
        || order.paykit_request_state.as_deref() != Some("confirmed")
        || order.paykit_invoice_id != Some(invoice_id)
        || order
            .payment_finality_at
            .is_none_or(|since| since + chrono::Duration::days(poll_days) > now)
    {
        tx.rollback().await?;
        return Ok(false);
    }
    if has_refunded_usdt_finality_decision(&mut tx, order_id, invoice_id).await? {
        tx.rollback().await?;
        return Ok(false);
    }
    let updated: Option<(i64,)> = sqlx::query_as(
        "UPDATE orders SET payment_finality = 'final', payment_finality_at = $2, \
         paykit_last_check_completed_at = GREATEST(COALESCE(paykit_last_check_completed_at, $2), $2), \
         payment_finality_fence = payment_finality_fence + 1, \
         revision = revision + 1, updated_at = $2 \
         WHERE id = $1 \
           AND payment_method = 'paykit' \
           AND payment_asset = 'USDT' \
           AND paykit_api = 'upstream' \
           AND paykit_request_state = 'confirmed' \
           AND paykit_invoice_id = $3 \
           AND payment_finality IN ('pending', 'reverted') \
           AND payment_finality_at IS NOT NULL \
           AND payment_finality_at + make_interval(days => $4) <= $2 \
         RETURNING revision",
    )
    .bind(order_id)
    .bind(now)
    .bind(invoice_id)
    .bind(i32::try_from(poll_days)?)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((revision,)) = updated else {
        tx.rollback().await?;
        return Ok(false);
    };
    crate::executor::insert_event(
        &mut tx,
        Uuid::new_v4(),
        &ids::order_aggregate_id(order_id),
        revision,
        operator,
        "payment.finality_confirmed",
        now,
    )
    .await?;
    let previous_status = format!("usdt_finality_{previous_finality}");
    record_attempt_resolution(
        &mut tx,
        order_id,
        invoice_id,
        "finality_confirmed",
        Some("detected_unconfirmed"),
        Some(&previous_status),
        note,
        operator,
        now,
    )
    .await?;
    close_usdt_finality_review_on_promotion(&mut tx, order_id, invoice_id, note, operator, now)
        .await?;
    tx.commit().await?;
    tracing::info!(
        order_id = %order_id,
        invoice_id = %invoice_id,
        operator,
        "operator confirmed USDT payment finality"
    );
    Ok(true)
}
