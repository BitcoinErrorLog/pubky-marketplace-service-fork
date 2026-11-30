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

/// Records an operator's outcome for one `needs_review` attempt. Returns
/// false when the attempt is not waiting for review (unknown, or already
/// resolved). The note (refund reference or reason) and the operator are
/// required, and `Dismissed` is refused unless no money was confirmed.
pub async fn resolve_needs_review(
    pool: &PgPool,
    order_id: Uuid,
    invoice_id: Uuid,
    outcome: ReviewOutcome,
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
    let reason: Option<String> = sqlx::query_scalar(
        "SELECT review_reason FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2 AND state = 'needs_review' FOR UPDATE",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(reason) = reason else {
        tx.rollback().await?;
        return Ok(false);
    };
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
    tx.commit().await?;
    if resolved.rows_affected() == 1 {
        tracing::info!(
            order_id = %order_id,
            invoice_id = %invoice_id,
            outcome = outcome.as_str(),
            "released paykit attempt review resolved"
        );
    }
    Ok(resolved.rows_affected() == 1)
}

/// Operator recovery for a paid USDT order whose `payment_finality` remained
/// `pending` or `reverted` past the automatic 7-day polling cutoff: marks the
/// order's `payment_finality = 'final'`, appends an audited
/// `payment.finality_confirmed` event, and resolves any matching
/// `usdt_finality_*` `needs_review` row in the same transaction so manual
/// fulfillment and connector order pushes can proceed.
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
    if order.payment_method.as_deref() != Some("paykit")
        || order.payment_asset.as_deref() != Some("USDT")
        || order.paykit_api.as_deref() != Some("upstream")
        || order.paykit_request_state.as_deref() != Some("confirmed")
        || order.paykit_invoice_id != Some(invoice_id)
        || !matches!(
            order.payment_finality.as_deref(),
            Some("pending" | "reverted")
        )
        || order
            .payment_finality_at
            .is_none_or(|since| since + chrono::Duration::days(poll_days) > now)
    {
        tx.rollback().await?;
        return Ok(false);
    }
    let updated: Option<(i64,)> = sqlx::query_as(
        "UPDATE orders SET payment_finality = 'final', payment_finality_at = $2, \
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
    .execute(&mut *tx)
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
