//! The connector worker's passes: consume events, drive pushes and order
//! actions through the provider, apply inbound webhooks, poll stock (and, on
//! the same catalog walk, compare linked products with their base).
//!
//! Each pass is a plain async function over an [`AppState`] so tests drive
//! it one step at a time; [`run_forever`] is the loop the `connector-worker`
//! binary runs.
//!
//! Provider calls run under a timeout well inside the claim's lease
//! (`ConnectorSettings::validate` enforces `lease > 2 * timeout`), so a call
//! that outlives its lease cannot exist: by the time another worker may take
//! the row over, the first worker's request has been cancelled.

use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::PgPool;

use crate::clock::Clock;
use crate::AppState;

use super::config::after;
use super::inbound;
use super::ledger::{self, reason, ClaimedPush};
use super::order_push::{self, Withheld};
use super::outbox;
use super::product_sync;
use super::provider::{
    CancelOrder, ConnectionContext, ConnectorProvider, ExternalOrder, OrderPush, ProviderError,
    RefundRecord,
};
use super::refund;
use super::stock::{self, StockOutcome};
use super::store::{self, AlertKind, ConnectionRow, OpenError};
use super::{ConnectorRuntime, MAX_CATALOG_PAGES_PER_POLL};

const MAX_BATCHES_PER_PASS: usize = 20;
const MAX_ITEMS_PER_PASS: usize = 100;
const RESEAL_INTERVAL: Duration = Duration::from_secs(3600);

#[derive(Debug, Default, PartialEq, Eq)]
pub struct PassReport {
    pub events_scanned: u64,
    pub pushes_queued: u64,
    pub pushes_handled: u64,
    pub actions_handled: u64,
    pub inbound_handled: u64,
    pub drafts_purged: u64,
    pub app_secrets_purged: u64,
}

fn runtime_of(state: &AppState) -> Option<&std::sync::Arc<ConnectorRuntime>> {
    state.connectors.as_ref()
}

fn provider_names(runtime: &ConnectorRuntime) -> Vec<String> {
    runtime
        .providers
        .kinds()
        .into_iter()
        .map(|kind| kind.as_str().to_string())
        .collect()
}

/// One full pass in dependency order: events first so a payment confirmed a
/// moment ago is pushed in the same pass. It ends by deleting drafts that
/// expired and app secrets whose retention ended.
pub async fn run_pass(state: &AppState) -> Result<PassReport, sqlx::Error> {
    let mut report = PassReport::default();
    if runtime_of(state).is_none() {
        return Ok(report);
    }
    let consumed = consume_events(state).await?;
    report.events_scanned = consumed.0;
    report.pushes_queued = consumed.1;
    report.pushes_handled = drive_pushes(state, MAX_ITEMS_PER_PASS).await?;
    report.actions_handled = drive_actions(state, MAX_ITEMS_PER_PASS).await?;
    report.inbound_handled = drive_inbound(state, MAX_ITEMS_PER_PASS).await?;
    let purged = store::purge_expired(&state.pool, state.clock.now()).await?;
    report.drafts_purged = purged.drafts;
    report.app_secrets_purged = purged.app_secrets;
    Ok(report)
}

/// Consumes events until the cursor catches up. Returns `(events scanned,
/// pushes queued)`.
pub async fn consume_events(state: &AppState) -> Result<(u64, u64), sqlx::Error> {
    let mut scanned = 0;
    let mut queued = 0;
    for _ in 0..MAX_BATCHES_PER_PASS {
        let batch = outbox::consume_batch(&state.pool, state.clock.now()).await?;
        scanned += batch.scanned;
        queued += batch.pushes_queued;
        if batch.scanned == 0 {
            break;
        }
    }
    Ok((scanned, queued))
}

const CONNECTOR_HTTP_CONCURRENCY: usize = 8;
/// Claim at most one concurrent wave so every claimed push/action starts
/// immediately and finishes within `2 * provider_timeout < lease`.
const CONNECTOR_CLAIM_BATCH_SIZE: usize = CONNECTOR_HTTP_CONCURRENCY;
const CATALOG_CURSOR_MAX_AGE_HOURS: i64 = 24;
/// Smaller per-tick chunk for multi-tick catalog continuations so requested
/// mapping-save stock refreshes stay responsive between continuation passes.
const MAX_CATALOG_PAGES_PER_CONTINUATION: usize = 10;

pub async fn drive_pushes(state: &AppState, limit: usize) -> Result<u64, sqlx::Error> {
    let Some(runtime) = runtime_of(state) else {
        return Ok(0);
    };
    let providers = provider_names(runtime);
    let mut handled = 0usize;
    while handled < limit {
        let batch_size = (limit - handled).min(CONNECTOR_CLAIM_BATCH_SIZE);
        let claimed = ledger::claim_due_pushes(
            &state.pool,
            state.clock.now(),
            runtime.settings.lease,
            &providers,
            batch_size,
        )
        .await?;
        if claimed.is_empty() {
            break;
        }
        let batch_len = claimed.len();
        let results = crate::run_bounded(claimed, CONNECTOR_HTTP_CONCURRENCY, |claim| async move {
            process_push(state, runtime, claim).await
        })
        .await;
        for result in results {
            result?;
        }
        handled += batch_len;
    }
    Ok(handled as u64)
}

pub async fn drive_actions(state: &AppState, limit: usize) -> Result<u64, sqlx::Error> {
    let Some(runtime) = runtime_of(state) else {
        return Ok(0);
    };
    let providers = provider_names(runtime);
    let mut handled = 0usize;
    while handled < limit {
        let batch_size = (limit - handled).min(CONNECTOR_CLAIM_BATCH_SIZE);
        let claimed = ledger::claim_due_actions(
            &state.pool,
            state.clock.now(),
            runtime.settings.lease,
            &providers,
            batch_size,
        )
        .await?;
        if claimed.is_empty() {
            break;
        }
        let batch_len = claimed.len();
        let results = crate::run_bounded(
            claimed,
            CONNECTOR_HTTP_CONCURRENCY,
            |(action, push)| async move { process_action(state, runtime, action, push).await },
        )
        .await;
        for result in results {
            result?;
        }
        handled += batch_len;
    }
    Ok(handled as u64)
}

pub async fn drive_inbound(state: &AppState, limit: usize) -> Result<u64, sqlx::Error> {
    let Some(runtime) = runtime_of(state) else {
        return Ok(0);
    };
    inbound::process_due(state, runtime, limit).await
}

async fn with_timeout<T>(
    timeout: Duration,
    call: impl Future<Output = Result<T, ProviderError>>,
) -> Result<T, ProviderError> {
    match tokio::time::timeout(timeout, call).await {
        Ok(result) => result,
        Err(_) => Err(ProviderError::Unknown("the provider call timed out".into())),
    }
}

/// A short machine value safe to store as a quarantine reason.
fn reason_from_code(code: &str) -> String {
    let cleaned: String = code
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .take(64)
        .collect();
    if cleaned.is_empty() {
        reason::PROVIDER_REJECTED.to_string()
    } else {
        cleaned
    }
}

async fn open_for_call(
    state: &AppState,
    runtime: &ConnectorRuntime,
    connection: &ConnectionRow,
) -> Result<Result<ConnectionContext, (&'static str, String)>, sqlx::Error> {
    match runtime.open(&state.pool, connection).await {
        Ok(context) => Ok(Ok(context)),
        Err(OpenError::Unavailable) => Ok(Err((
            reason::CONNECTION_UNAVAILABLE,
            "The store is not connected.".to_string(),
        ))),
        Err(OpenError::Unreadable) => {
            tracing::error!(
                connection_id = %connection.id,
                "connector credential does not open under the configured keys"
            );
            Ok(Err((
                reason::CONNECTION_UNAVAILABLE,
                "The stored credential cannot be read.".to_string(),
            )))
        }
        Err(OpenError::Database(error)) => Err(error),
    }
}

async fn process_push(
    state: &AppState,
    runtime: &ConnectorRuntime,
    claim: ClaimedPush,
) -> Result<(), sqlx::Error> {
    let pool = &state.pool;
    let row = &claim.row;
    let now = state.clock.now();
    let Some(connection) = store::get(pool, row.connection_id).await? else {
        return Ok(());
    };
    let Some(provider) = connection
        .provider_kind()
        .and_then(|kind| runtime.providers.get(kind))
    else {
        ledger::release_to_pending(pool, row, after(now, runtime.settings.tick), "", now).await?;
        return Ok(());
    };
    if row.attempts > runtime.settings.max_attempts {
        ledger::quarantine_push(
            pool,
            row,
            &connection,
            reason::MAX_ATTEMPTS_EXCEEDED,
            "The store did not answer after repeated attempts.",
            now,
        )
        .await?;
        return Ok(());
    }
    let context = match open_for_call(state, runtime, &connection).await? {
        Ok(context) => context,
        Err((why, detail)) => {
            ledger::quarantine_push(pool, row, &connection, why, &detail, now).await?;
            return Ok(());
        }
    };
    if claim.lookup_first {
        if row.lease_until.is_some_and(|until| {
            after(state.clock.now(), runtime.settings.provider_timeout) >= until
        }) {
            tracing::warn!(
                push_id = %row.id,
                "push lease remaining is shorter than provider_timeout before remote lookup; yielding to next claim"
            );
            return Ok(());
        }
        let found = with_timeout(
            runtime.settings.provider_timeout,
            provider.find_pushed_order(&context, row.pubky_order_id),
        )
        .await;
        match found {
            Ok(Some(existing)) => {
                if ledger::mark_created(pool, row, &existing.id, state.clock.now()).await? {
                    // The order an earlier attempt created gets the same
                    // read-back as one created now: a store that added tax is
                    // reported on this path too.
                    verify_found_order(
                        state,
                        runtime,
                        provider.as_ref(),
                        &context,
                        &connection,
                        row,
                        &existing,
                    )
                    .await?;
                }
                return Ok(());
            }
            Ok(None) => {}
            Err(error) => {
                return push_failed(state, runtime, &connection, &claim, error, true).await;
            }
        }
    }
    let Some(order) = order_push::load_order(pool, row.pubky_order_id).await? else {
        ledger::quarantine_push(
            pool,
            row,
            &connection,
            reason::ORDER_NOT_FOUND,
            "The Pubky order no longer exists.",
            now,
        )
        .await?;
        return Ok(());
    };
    let paid_at = order_push::paid_at(pool, order.id)
        .await?
        .unwrap_or(order.created_at);
    let push =
        match order_push::build_push(pool, &runtime.keys, &connection, &order, paid_at).await? {
            Ok(push) => push,
            Err(Withheld { reason, .. }) if reason == reason::PAYMENT_NOT_FINAL => {
                // USDT finality is still pending or reverted: release back to
                // pending without charging an attempt or quarantining so the
                // push runs automatically once finality settles.
                ledger::defer_push_without_attempt(
                    pool,
                    row,
                    after(state.clock.now(), runtime.settings.tick),
                    state.clock.now(),
                )
                .await?;
                return Ok(());
            }
            Err(Withheld { reason, detail }) => {
                ledger::quarantine_push(pool, row, &connection, reason, &detail, now).await?;
                return Ok(());
            }
        };
    if row
        .lease_until
        .is_some_and(|until| after(state.clock.now(), runtime.settings.provider_timeout) >= until)
    {
        tracing::warn!(
            push_id = %row.id,
            "push lease remaining is shorter than provider_timeout before remote create; yielding to next claim"
        );
        return Ok(());
    }
    match with_timeout(
        runtime.settings.provider_timeout,
        provider.push_order(&context, &push),
    )
    .await
    {
        Ok(created) => {
            if !ledger::mark_created(pool, row, &created.id, state.clock.now()).await? {
                tracing::warn!(
                    push_id = %row.id,
                    "push finished after its claim was taken over; the new owner reconciles it"
                );
                return Ok(());
            }
            check_pushed_total(
                state,
                runtime,
                provider.as_ref(),
                &context,
                &connection,
                row,
                &created,
                &push,
            )
            .await
        }
        Err(error) => push_failed(state, runtime, &connection, &claim, error, false).await,
    }
}

/// The total check for an order a lookup found (an earlier attempt created it
/// and the answer was lost). The push is rebuilt only to know what the buyer
/// paid; a push that can no longer be built (the order was cancelled, a
/// mapping was removed) has nothing to compare and is skipped.
async fn verify_found_order(
    state: &AppState,
    runtime: &ConnectorRuntime,
    provider: &dyn ConnectorProvider,
    context: &ConnectionContext,
    connection: &ConnectionRow,
    row: &ledger::PushRow,
    existing: &ExternalOrder,
) -> Result<(), sqlx::Error> {
    let pool = &state.pool;
    let Some(order) = order_push::load_order(pool, row.pubky_order_id).await? else {
        return Ok(());
    };
    let paid_at = order_push::paid_at(pool, order.id)
        .await?
        .unwrap_or(order.created_at);
    let Ok(pushed) =
        order_push::build_push(pool, &runtime.keys, connection, &order, paid_at).await?
    else {
        return Ok(());
    };
    check_pushed_total(
        state, runtime, provider, context, connection, row, existing, &pushed,
    )
    .await
}

/// Asks the provider whether the order it just created is what the buyer paid,
/// and tells the seller if not. The order stays created; a failed check is
/// logged, never a reason to push again.
#[allow(clippy::too_many_arguments)]
async fn check_pushed_total(
    state: &AppState,
    runtime: &ConnectorRuntime,
    provider: &dyn ConnectorProvider,
    context: &ConnectionContext,
    connection: &ConnectionRow,
    row: &ledger::PushRow,
    created: &ExternalOrder,
    pushed: &OrderPush,
) -> Result<(), sqlx::Error> {
    match with_timeout(
        runtime.settings.provider_timeout,
        provider.verify_pushed_order(context, created, pushed),
    )
    .await
    {
        Ok(Some(message)) => {
            store::raise_alert(
                &state.pool,
                state.clock.now(),
                connection,
                AlertKind::PushTotalMismatch,
                Some(row.pubky_order_id),
                &message,
                &format!("push-total|{}", row.id),
            )
            .await
        }
        Ok(None) => Ok(()),
        Err(error) => {
            tracing::warn!(push_id = %row.id, error = %error, "could not verify the pushed order's total");
            Ok(())
        }
    }
}

/// `during_lookup` is true when the failing call was the lookup of an order
/// an earlier attempt may have created: a throttled lookup must not turn the
/// row back into a plain `pending` one, or the next claim would push without
/// looking first.
async fn push_failed(
    state: &AppState,
    runtime: &ConnectorRuntime,
    connection: &ConnectionRow,
    claim: &ClaimedPush,
    error: ProviderError,
    during_lookup: bool,
) -> Result<(), sqlx::Error> {
    let pool = &state.pool;
    let row = &claim.row;
    let now = state.clock.now();
    let backoff = runtime.settings.backoff(row.attempts);
    match error {
        ProviderError::Rejected { code, message } => {
            ledger::quarantine_push(
                pool,
                row,
                connection,
                &reason_from_code(&code),
                &message,
                now,
            )
            .await?;
        }
        ProviderError::Invalid(message) => {
            ledger::quarantine_push(
                pool,
                row,
                connection,
                reason::PROVIDER_REJECTED,
                &message,
                now,
            )
            .await?;
        }
        ProviderError::Unauthorized => {
            credentials_rejected(pool, connection, now).await?;
            ledger::quarantine_push(
                pool,
                row,
                connection,
                reason::CREDENTIALS_REJECTED,
                "The store no longer accepts the connection.",
                now,
            )
            .await?;
        }
        ProviderError::RateLimited { retry_after } => {
            let delay = retry_after.map_or(backoff, |wait| wait.max(backoff));
            if during_lookup {
                ledger::release_unknown(
                    pool,
                    row,
                    after(now, delay),
                    "The store is rate limiting.",
                    now,
                )
                .await?;
            } else {
                ledger::release_to_pending(
                    pool,
                    row,
                    after(now, delay),
                    "The store is rate limiting.",
                    now,
                )
                .await?;
            }
        }
        ProviderError::Unknown(message) => {
            if row.attempts >= runtime.settings.max_attempts {
                ledger::quarantine_push(
                    pool,
                    row,
                    connection,
                    reason::MAX_ATTEMPTS_EXCEEDED,
                    &message,
                    now,
                )
                .await?;
            } else {
                ledger::release_unknown(pool, row, after(now, backoff), &message, now).await?;
            }
        }
    }
    Ok(())
}

async fn credentials_rejected(
    pool: &PgPool,
    connection: &ConnectionRow,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    store::mark_error(pool, connection.id, "credentials_rejected", now).await?;
    store::raise_alert(
        pool,
        now,
        connection,
        AlertKind::CredentialsRejected,
        None,
        "The store no longer accepts the connection. Connect the store again.",
        &format!("credentials|{}", connection.id),
    )
    .await
}

async fn process_action(
    state: &AppState,
    runtime: &ConnectorRuntime,
    action: ledger::ActionRow,
    push: ledger::PushRow,
) -> Result<(), sqlx::Error> {
    let pool = &state.pool;
    let now = state.clock.now();
    let Some(connection) = store::get(pool, push.connection_id).await? else {
        return Ok(());
    };
    let Some(provider) = connection
        .provider_kind()
        .and_then(|kind| runtime.providers.get(kind))
    else {
        return Ok(());
    };
    let Some(external_id) = push.external_id.clone() else {
        ledger::release_action(pool, &action, after(now, runtime.settings.tick), "", now).await?;
        return Ok(());
    };
    let context = match open_for_call(state, runtime, &connection).await? {
        Ok(context) => context,
        Err((why, detail)) => {
            ledger::quarantine_action(pool, &action, &push, &connection, why, &detail, now).await?;
            return Ok(());
        }
    };
    if action
        .lease_until
        .is_some_and(|until| after(state.clock.now(), runtime.settings.provider_timeout) >= until)
    {
        tracing::warn!(
            action_id = %action.id,
            "mirror action lease remaining is shorter than provider_timeout before provider call; yielding to next claim"
        );
        return Ok(());
    }
    let order = ExternalOrder { id: external_id };
    let result = run_action(
        runtime,
        state.clock.as_ref(),
        provider.as_ref(),
        &context,
        &order,
        &action,
        &push,
    )
    .await;
    match result {
        Ok(ActionOutcome::Done) => {
            ledger::mark_action_done(pool, &action, state.clock.now()).await?;
        }
        Ok(ActionOutcome::LeaseExpired) => {
            return Ok(());
        }
        Err(ProviderError::Rejected { code, message }) => {
            ledger::quarantine_action(
                pool,
                &action,
                &push,
                &connection,
                &reason_from_code(&code),
                &message,
                now,
            )
            .await?;
        }
        Err(ProviderError::Invalid(message)) => {
            ledger::quarantine_action(
                pool,
                &action,
                &push,
                &connection,
                reason::PROVIDER_REJECTED,
                &message,
                now,
            )
            .await?;
        }
        Err(ProviderError::Unauthorized) => {
            credentials_rejected(pool, &connection, now).await?;
            ledger::quarantine_action(
                pool,
                &action,
                &push,
                &connection,
                reason::CREDENTIALS_REJECTED,
                "The store no longer accepts the connection.",
                now,
            )
            .await?;
        }
        Err(ProviderError::RateLimited { retry_after }) => {
            let backoff = runtime.settings.backoff(action.attempts);
            let delay = retry_after.map_or(backoff, |wait| wait.max(backoff));
            ledger::release_action(
                pool,
                &action,
                after(now, delay),
                "The store is rate limiting.",
                now,
            )
            .await?;
        }
        Err(ProviderError::Unknown(message)) => {
            if action.attempts >= runtime.settings.max_attempts {
                ledger::quarantine_action(
                    pool,
                    &action,
                    &push,
                    &connection,
                    reason::MAX_ATTEMPTS_EXCEEDED,
                    &message,
                    now,
                )
                .await?;
            } else {
                let backoff = runtime.settings.backoff(action.attempts);
                ledger::release_action(pool, &action, after(now, backoff), &message, now).await?;
            }
        }
    }
    Ok(())
}

enum ActionOutcome {
    Done,
    LeaseExpired,
}

async fn run_action(
    runtime: &ConnectorRuntime,
    clock: &dyn Clock,
    provider: &dyn ConnectorProvider,
    context: &ConnectionContext,
    order: &ExternalOrder,
    action: &ledger::ActionRow,
    push: &ledger::PushRow,
) -> Result<ActionOutcome, ProviderError> {
    let timeout = runtime.settings.provider_timeout;
    match action.kind.as_str() {
        "cancel" => {
            let reason = action
                .payload
                .get("reason")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("The order was cancelled in Pubky.")
                .to_string();
            let cancel = CancelOrder {
                pubky_order_id: push.pubky_order_id,
                reason,
            };
            with_timeout(timeout, provider.cancel_order(context, order, &cancel))
                .await
                .map(|()| ActionOutcome::Done)
        }
        "refund" => {
            let payload = &action.payload;
            if let Some(code) = payload
                .get("blocked_code")
                .and_then(serde_json::Value::as_str)
            {
                return Err(ProviderError::Rejected {
                    code: code.to_string(),
                    message: payload
                        .get("blocked_detail")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("The refund cannot be mirrored as recorded.")
                        .to_string(),
                });
            }
            let text = |name: &str| {
                payload
                    .get(name)
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_string()
            };
            let recorded_total_minor = payload
                .get("amount_minor")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or_default();
            let order_currency = text("order_currency");
            let store = with_timeout(timeout, provider.refunded_total(context, order)).await?;
            let Some(amount_minor) =
                refund::amount_to_mirror(recorded_total_minor, &order_currency, &store)?
            else {
                return Ok(ActionOutcome::Done);
            };
            let refund = RefundRecord {
                refund_id: action.action_key.clone(),
                pubky_order_id: push.pubky_order_id,
                amount_minor,
                recorded_total_minor,
                transaction_id: payload
                    .get("transaction_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
                order_total_minor: payload
                    .get("order_total_minor")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or_default(),
                order_currency,
                order_exponent: payload
                    .get("order_exponent")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(2) as i32,
                full: payload
                    .get("full")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false),
                basis: payload
                    .get("basis")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
            };
            if action
                .lease_until
                .is_some_and(|until| after(clock.now(), timeout) >= until)
            {
                tracing::warn!(
                    action_id = %action.id,
                    "refund action lease remaining is shorter than provider_timeout before record_refund; yielding to next claim"
                );
                return Ok(ActionOutcome::LeaseExpired);
            }
            with_timeout(timeout, provider.record_refund(context, order, &refund))
                .await
                .map(|()| ActionOutcome::Done)
        }
        other => Err(ProviderError::Invalid(format!(
            "unknown action kind {other}"
        ))),
    }
}

/// Reads each mapped connection's catalog and applies the stock it reports,
/// and compares each linked product with its base (`product_sync`). The
/// webhook path is the fast one; this closes the gaps a missed webhook leaves.
/// It first deletes the old snapshot rows of unlinked products and any expired
/// or orphaned catalog walk cursors. Returns how many listings' stock changed.
pub async fn poll_stock(state: &AppState) -> Result<u64, sqlx::Error> {
    let Some(runtime) = runtime_of(state) else {
        return Ok(0);
    };
    let now = state.clock.now();
    product_sync::delete_old_orphans(&state.pool, now).await?;
    store::delete_stale_or_orphaned_catalog_poll_states(
        &state.pool,
        now,
        CATALOG_CURSOR_MAX_AGE_HOURS,
    )
    .await?;
    let mut applied = 0;
    for connection in store::connected_with_mappings(&state.pool).await? {
        applied +=
            poll_connection_stock(state, runtime, &connection, MAX_CATALOG_PAGES_PER_POLL).await?;
    }
    Ok(applied)
}

/// Continues ONLY connections that currently have a due, unexpired,
/// active-mapped multi-tick catalog cursor in bounded continuation chunks so
/// fast continuation ticks never poll unrelated stores, never hammer errored
/// connections, and keep requested mapping-save refreshes responsive.
pub async fn continue_pending_stock_walks(state: &AppState) -> Result<u64, sqlx::Error> {
    let Some(runtime) = runtime_of(state) else {
        return Ok(0);
    };
    let now = state.clock.now();
    store::delete_stale_or_orphaned_catalog_poll_states(
        &state.pool,
        now,
        CATALOG_CURSOR_MAX_AGE_HOURS,
    )
    .await?;
    let mut applied = 0;
    for connection in
        store::connections_with_due_catalog_cursor(&state.pool, now, CATALOG_CURSOR_MAX_AGE_HOURS)
            .await?
    {
        applied += poll_connection_stock(
            state,
            runtime,
            &connection,
            MAX_CATALOG_PAGES_PER_CONTINUATION,
        )
        .await?;
    }
    Ok(applied)
}

/// Reads the catalog of each connection whose mappings were just saved and
/// applies its stock, so a listing linked a moment ago shows the store's
/// stock now rather than at the next periodic poll. Returns how many listings
/// changed.
pub async fn refresh_requested_stock(state: &AppState) -> Result<u64, sqlx::Error> {
    let Some(runtime) = runtime_of(state) else {
        return Ok(0);
    };
    let mut applied = 0;
    for (connection, requested_at) in
        store::stock_refresh_due(&state.pool, state.clock.now()).await?
    {
        store::clear_catalog_poll_state(&state.pool, connection.id).await?;
        applied +=
            poll_connection_stock(state, runtime, &connection, MAX_CATALOG_PAGES_PER_POLL).await?;
        store::clear_stock_refresh(&state.pool, connection.id, requested_at).await?;
    }
    Ok(applied)
}

async fn apply_catalog_product(
    state: &AppState,
    connection: &store::ConnectionRow,
    linked: &std::collections::BTreeSet<String>,
    seen: &mut std::collections::BTreeSet<String>,
    read_at: chrono::DateTime<chrono::Utc>,
    product: &super::provider::CatalogProduct,
) -> Result<u64, sqlx::Error> {
    let mut applied = 0;
    if linked.contains(&product.provider_product_id) {
        seen.insert(product.provider_product_id.clone());
        product_sync::observe(&state.pool, read_at, connection.id, product).await?;
    }
    for variant in &product.variants {
        if !variant.made_to_order && variant.stock.is_none() {
            continue;
        }
        let Some(mapping) = store::mapping_for_provider_variant(
            &state.pool,
            connection.id,
            &product.provider_product_id,
            &variant.provider_variant_id,
        )
        .await?
        else {
            continue;
        };
        let outcome = match variant.stock {
            Some(level) if !variant.made_to_order => {
                stock::apply_stock_level(state, connection, &mapping, level, None).await?
            }
            _ => stock::apply_made_to_order(state, connection, &mapping).await?,
        };
        if matches!(
            outcome,
            StockOutcome::Applied { .. } | StockOutcome::Switched { .. }
        ) {
            applied += 1;
        }
    }
    Ok(applied)
}

enum CatalogWalkStop {
    Complete,
    PageCapPaused,
    Unauthorized,
    InvalidCursor,
    TransientError { retry_after: Option<Duration> },
}

async fn poll_connection_stock(
    state: &AppState,
    runtime: &ConnectorRuntime,
    connection: &store::ConnectionRow,
    max_pages: usize,
) -> Result<u64, sqlx::Error> {
    let Some(provider) = connection
        .provider_kind()
        .and_then(|kind| runtime.providers.get(kind))
    else {
        return Ok(0);
    };
    let context = match open_for_call(state, runtime, connection).await? {
        Ok(context) => context,
        Err(_) => return Ok(0),
    };
    let mut applied = 0;
    let linked = product_sync::linked_products(&state.pool, connection.id).await?;
    let now = state.clock.now();
    let existing = store::load_catalog_poll_state(&state.pool, connection.id).await?;
    let saved = match existing {
        Some(saved)
            if saved.next_page.is_some()
                && saved.walk_started_at
                    + chrono::Duration::hours(CATALOG_CURSOR_MAX_AGE_HOURS)
                    > now =>
        {
            Some(saved)
        }
        Some(_) => {
            // Discard expired or empty walk state explicitly so it cannot linger.
            store::clear_catalog_poll_state(&state.pool, connection.id).await?;
            None
        }
        None => None,
    };
    let resumed_walk = saved.is_some();
    let (mut page, walk_started, mut seen): (
        Option<String>,
        chrono::DateTime<chrono::Utc>,
        std::collections::BTreeSet<String>,
    ) = match saved {
        Some(saved) => (
            saved.next_page,
            saved.walk_started_at,
            saved.seen_product_ids.into_iter().collect(),
        ),
        None => (None, now, std::collections::BTreeSet::new()),
    };
    let mut pages_fetched = 0usize;
    let mut stop = CatalogWalkStop::PageCapPaused;
    for _ in 0..max_pages.max(1) {
        let read_at = state.clock.now();
        let catalog = match with_timeout(
            runtime.settings.provider_timeout,
            provider.list_catalog(&context, page.as_deref()),
        )
        .await
        {
            Ok(catalog) => catalog,
            Err(ProviderError::Unauthorized) => {
                credentials_rejected(&state.pool, connection, state.clock.now()).await?;
                stop = CatalogWalkStop::Unauthorized;
                break;
            }
            Err(ProviderError::Rejected { code, message }) => {
                tracing::warn!(
                    connection_id = %connection.id,
                    code = %code,
                    message = %message,
                    "stock poll rejected cursor or request; resetting walk cursor"
                );
                stop = CatalogWalkStop::InvalidCursor;
                break;
            }
            Err(ProviderError::Invalid(message)) => {
                tracing::warn!(
                    connection_id = %connection.id,
                    message = %message,
                    "stock poll cursor is invalid; resetting walk cursor"
                );
                stop = CatalogWalkStop::InvalidCursor;
                break;
            }
            Err(ProviderError::RateLimited { retry_after }) => {
                tracing::warn!(
                    connection_id = %connection.id,
                    ?retry_after,
                    "stock poll rate limited; deferring cursor continuation"
                );
                stop = CatalogWalkStop::TransientError { retry_after };
                break;
            }
            Err(ProviderError::Unknown(message)) => {
                tracing::warn!(
                    connection_id = %connection.id,
                    message = %message,
                    "stock poll could not read the catalog; deferring cursor continuation"
                );
                stop = CatalogWalkStop::TransientError { retry_after: None };
                break;
            }
        };
        pages_fetched += 1;
        for product in &catalog.products {
            applied +=
                apply_catalog_product(state, connection, &linked, &mut seen, read_at, product)
                    .await?;
        }
        page = catalog.next_page;
        if page.is_none() {
            stop = CatalogWalkStop::Complete;
            break;
        }
    }
    match stop {
        CatalogWalkStop::Complete => {
            let verify_missing = resumed_walk || pages_fetched > 1;
            let missing: Vec<String> = linked.difference(&seen).cloned().collect();
            for product_id in missing {
                if verify_missing {
                    let read_at = state.clock.now();
                    match with_timeout(
                        runtime.settings.provider_timeout,
                        provider.fetch_product(&context, &product_id),
                    )
                    .await
                    {
                        Ok(Some(live_product)) => {
                            // Live product shifted across a page boundary during a
                            // multi-page/multi-tick walk: apply it instead of
                            // falsely marking it removed.
                            applied += apply_catalog_product(
                                state,
                                connection,
                                &linked,
                                &mut seen,
                                read_at,
                                &live_product,
                            )
                            .await?;
                            continue;
                        }
                        Ok(None) => {}
                        Err(ProviderError::Unauthorized) => {
                            credentials_rejected(&state.pool, connection, state.clock.now())
                                .await?;
                            break;
                        }
                        Err(ProviderError::RateLimited { retry_after }) => {
                            tracing::warn!(
                                connection_id = %connection.id,
                                provider_product_id = %product_id,
                                ?retry_after,
                                "stopping missing-product verification after rate limit; leaving remaining candidates unremoved"
                            );
                            break;
                        }
                        Err(ProviderError::Unknown(message)) => {
                            tracing::warn!(
                                connection_id = %connection.id,
                                provider_product_id = %product_id,
                                message = %message,
                                "stopping missing-product verification after transient provider error; leaving remaining candidates unremoved"
                            );
                            break;
                        }
                        Err(error) => {
                            tracing::warn!(
                                connection_id = %connection.id,
                                provider_product_id = %product_id,
                                error = %error,
                                "stopping missing-product verification after single-product check failure; leaving remaining candidates unremoved"
                            );
                            break;
                        }
                    }
                }
                product_sync::observe_removed(
                    &state.pool,
                    walk_started,
                    connection.id,
                    &product_id,
                )
                .await?;
            }
            store::clear_catalog_poll_state(&state.pool, connection.id).await?;
        }
        CatalogWalkStop::Unauthorized | CatalogWalkStop::InvalidCursor => {
            store::clear_catalog_poll_state(&state.pool, connection.id).await?;
        }
        CatalogWalkStop::PageCapPaused => {
            if let Some(next_page) = page.as_deref() {
                let seen_vec: Vec<String> = seen.into_iter().collect();
                store::save_catalog_poll_state(
                    &state.pool,
                    connection.id,
                    Some(next_page),
                    walk_started,
                    &seen_vec,
                    state.clock.now(),
                )
                .await?;
            }
        }
        CatalogWalkStop::TransientError { retry_after } => {
            if let Some(next_page) = page.as_deref() {
                // Defer continuation via `updated_at` so fast ticks do not
                // storm the store while it is returning 5xx/429/timeouts.
                let delay = retry_after
                    .unwrap_or(runtime.settings.stock_poll_interval)
                    .min(super::config::MAX_RETRY_DELAY);
                let seen_vec: Vec<String> = seen.into_iter().collect();
                store::save_catalog_poll_state(
                    &state.pool,
                    connection.id,
                    Some(next_page),
                    walk_started,
                    &seen_vec,
                    after(state.clock.now(), delay),
                )
                .await?;
            }
        }
    }
    Ok(applied)
}

/// The `connector-worker` loop: runs order pushes, mirror actions, inbound
/// webhooks, and credential re-seal on the fast tick loop, while running
/// periodic stock polling and requested refreshes in a supervised background
/// task so slow catalog walks never block order pushes or webhook processing.
pub async fn run_forever(state: AppState) -> anyhow::Result<()> {
    let Some(runtime) = runtime_of(&state).cloned() else {
        anyhow::bail!("connectors are not enabled");
    };
    let (shutdown_tx, mut stock_shutdown_rx) = tokio::sync::watch::channel(false);
    let stock_state = state.clone();
    let stock_tick_interval = runtime.settings.tick;
    let stock_poll_interval = runtime.settings.stock_poll_interval;
    let stock_task = tokio::spawn(async move {
        let mut stock_tick = tokio::time::interval(stock_tick_interval);
        stock_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_poll = tokio::time::Instant::now();
        loop {
            tokio::select! {
                _ = stock_shutdown_rx.changed() => {
                    if *stock_shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = stock_tick.tick() => {
                    // Requested mapping-save refreshes run on every stock tick
                    // independently so multi-tick catalog walks never starve them.
                    if let Err(error) = refresh_requested_stock(&stock_state).await {
                        tracing::error!(error = %error, "connector stock refresh failed");
                    }
                    if last_poll.elapsed() >= stock_poll_interval {
                        last_poll = tokio::time::Instant::now();
                        if let Err(error) = poll_stock(&stock_state).await {
                            tracing::error!(error = %error, "connector stock poll failed");
                        }
                    } else if let Err(error) = continue_pending_stock_walks(&stock_state).await {
                        tracing::error!(error = %error, "connector stock walk continuation failed");
                    }
                }
            }
        }
    });
    tokio::pin!(stock_task);

    let mut tick = tokio::time::interval(runtime.settings.tick);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_reseal: Option<tokio::time::Instant> = None;
    let shutdown = tokio::signal::ctrl_c();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                tracing::info!("connector worker stopping");
                let _ = shutdown_tx.send(true);
                let _ = stock_task.await;
                return Ok(());
            }
            outcome = &mut stock_task => {
                match outcome {
                    Ok(()) => {
                        tracing::error!("connector stock polling task exited unexpectedly");
                        anyhow::bail!("connector stock polling task exited unexpectedly");
                    }
                    Err(error) => {
                        tracing::error!(error = %error, "connector stock polling task panicked");
                        anyhow::bail!("connector stock polling task panicked: {error}");
                    }
                }
            }
            _ = tick.tick() => {
                if let Err(error) = run_pass(&state).await {
                    tracing::error!(error = %error, "connector pass failed");
                }
                if runtime.keys.has_previous()
                    && last_reseal.is_none_or(|at| at.elapsed() >= RESEAL_INTERVAL)
                {
                    last_reseal = Some(tokio::time::Instant::now());
                    match super::reseal_previous_key(&state.pool, &runtime.keys, state.clock.now()).await {
                        Ok(progress) => tracing::info!(
                            resealed = progress.resealed,
                            remaining_under_previous = progress.remaining_under_previous,
                            "connector credential re-seal pass finished"
                        ),
                        Err(error) => tracing::error!(error = %error, "connector credential re-seal failed"),
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_delay_beyond_any_date_is_scheduled_a_day_out() {
        let now: DateTime<Utc> = "2026-11-26T12:00:00Z".parse().expect("instant");
        assert_eq!(
            after(now, Duration::from_secs(30)),
            now + chrono::Duration::seconds(30)
        );
        for delay in [
            Duration::from_secs(9_000_000_000_000),
            Duration::from_secs(u64::MAX),
            Duration::MAX,
            Duration::from_secs(86_401),
        ] {
            assert_eq!(
                after(now, delay),
                now + chrono::Duration::days(1),
                "{delay:?}"
            );
        }
        assert_eq!(
            after(DateTime::<Utc>::MAX_UTC, Duration::MAX),
            DateTime::<Utc>::MAX_UTC
        );
    }
}
