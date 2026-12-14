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
use super::{ConnectorRuntime, MAX_CATALOG_PAGES_PER_POLL, MAX_MISSING_PRODUCT_CHECKS_PER_PASS};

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
    mut claim: ClaimedPush,
) -> Result<(), sqlx::Error> {
    let pool = &state.pool;
    let now = state.clock.now();
    let Some(connection) = store::get(pool, claim.row.connection_id).await? else {
        return Ok(());
    };
    let Some(provider) = connection
        .provider_kind()
        .and_then(|kind| runtime.providers.get(kind))
    else {
        ledger::release_to_pending(pool, &claim.row, after(now, runtime.settings.tick), "", now)
            .await?;
        return Ok(());
    };
    if claim.row.effective_attempts() > runtime.settings.max_attempts {
        ledger::quarantine_push(
            pool,
            &claim.row,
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
            ledger::quarantine_push(pool, &claim.row, &connection, why, &detail, now).await?;
            return Ok(());
        }
    };
    if claim.lookup_first {
        if claim.row.lease_until.is_some_and(|until| {
            after(state.clock.now(), runtime.settings.provider_timeout) >= until
        }) {
            tracing::warn!(
                push_id = %claim.row.id,
                "push lease remaining is shorter than provider_timeout before remote lookup; releasing unstarted claim"
            );
            let yield_now = state.clock.now();
            ledger::release_unstarted_sending_push(
                pool,
                &claim.row,
                after(yield_now, runtime.settings.tick),
                yield_now,
            )
            .await?;
            return Ok(());
        }
        let found = with_timeout(
            runtime.settings.provider_timeout,
            provider.find_pushed_order(&context, claim.row.pubky_order_id),
        )
        .await;
        match found {
            Ok(Some(existing)) => {
                if !ledger::mark_push_attempt_started(pool, &mut claim.row, state.clock.now())
                    .await?
                {
                    return Ok(());
                }
                if ledger::mark_created(pool, &claim.row, &existing.id, state.clock.now()).await? {
                    // The order an earlier attempt created gets the same
                    // read-back as one created now: a store that added tax is
                    // reported on this path too.
                    verify_found_order(
                        state,
                        runtime,
                        provider.as_ref(),
                        &context,
                        &connection,
                        &claim.row,
                        &existing,
                    )
                    .await?;
                }
                return Ok(());
            }
            Ok(None) => {}
            Err(error) => {
                if !ledger::mark_push_attempt_started(pool, &mut claim.row, state.clock.now())
                    .await?
                {
                    return Ok(());
                }
                return push_failed(state, runtime, &connection, &claim, error, true).await;
            }
        }
    }
    let Some(order) = order_push::load_order(pool, claim.row.pubky_order_id).await? else {
        ledger::quarantine_push(
            pool,
            &claim.row,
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
    let push = match order_push::build_push(pool, &runtime.keys, &connection, &order, paid_at)
        .await?
    {
        Ok(push) => push,
        Err(Withheld { reason, .. }) if reason == reason::PAYMENT_NOT_FINAL => {
            // USDT finality is still pending or reverted: release back to
            // pending without charging an attempt or quarantining so the
            // push runs automatically once finality settles.
            ledger::defer_push_without_attempt(
                pool,
                &claim.row,
                after(state.clock.now(), runtime.settings.tick),
                state.clock.now(),
            )
            .await?;
            return Ok(());
        }
        Err(Withheld { reason, detail }) => {
            ledger::quarantine_push(pool, &claim.row, &connection, reason, &detail, now).await?;
            return Ok(());
        }
    };
    if claim
        .row
        .lease_until
        .is_some_and(|until| after(state.clock.now(), runtime.settings.provider_timeout) >= until)
    {
        tracing::warn!(
            push_id = %claim.row.id,
            lookup_first = claim.lookup_first,
            "push lease remaining is shorter than provider_timeout before remote create; releasing unstarted claim"
        );
        let yield_now = state.clock.now();
        let next_at = after(yield_now, runtime.settings.tick);
        if claim.lookup_first {
            ledger::release_unstarted_sending_push(pool, &claim.row, next_at, yield_now).await?;
        } else {
            ledger::defer_push_without_attempt(pool, &claim.row, next_at, yield_now).await?;
        }
        return Ok(());
    }
    let previous_lease = claim.row.lease_until;
    let start_now = state.clock.now();
    if !ledger::mark_push_attempt_started_with_lease(
        pool,
        &mut claim.row,
        after(start_now, runtime.settings.lease),
        start_now,
    )
    .await?
    {
        return Ok(());
    }
    let post_now = state.clock.now();
    if previous_lease.is_some_and(|prev| post_now >= prev)
        || claim
            .row
            .lease_until
            .is_some_and(|until| after(post_now, runtime.settings.provider_timeout) >= until)
    {
        tracing::warn!(
            push_id = %claim.row.id,
            lookup_first = claim.lookup_first,
            "push lease elapsed or is shorter than provider_timeout after marking attempt started; yielding before remote create"
        );
        let yield_now = state.clock.now();
        let next_at = after(yield_now, runtime.settings.tick);
        ledger::yield_started_push_before_send(
            pool,
            &claim.row,
            claim.lookup_first,
            next_at,
            yield_now,
        )
        .await?;
        return Ok(());
    }
    match with_timeout(
        runtime.settings.provider_timeout,
        provider.push_order(&context, &push),
    )
    .await
    {
        Ok(created) => {
            if !ledger::mark_created(pool, &claim.row, &created.id, state.clock.now()).await? {
                tracing::warn!(
                    push_id = %claim.row.id,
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
                &claim.row,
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
    let backoff = runtime.settings.backoff(row.effective_attempts());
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
            if row.effective_attempts() >= runtime.settings.max_attempts {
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
    mut action: ledger::ActionRow,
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
            "mirror action lease remaining is shorter than provider_timeout before provider call; releasing unstarted claim"
        );
        let yield_now = state.clock.now();
        ledger::defer_action_without_attempt(
            pool,
            &action,
            after(yield_now, runtime.settings.tick),
            yield_now,
        )
        .await?;
        return Ok(());
    }
    let order = ExternalOrder { id: external_id };
    let result = run_action(
        pool,
        runtime,
        state.clock.as_ref(),
        provider.as_ref(),
        &context,
        &order,
        &mut action,
        &push,
    )
    .await?;
    match result {
        Ok(ActionOutcome::Done) => {
            ledger::mark_action_done(pool, &action, state.clock.now()).await?;
        }
        Ok(ActionOutcome::LeaseExpired) => {
            let yield_now = state.clock.now();
            ledger::defer_action_without_attempt(
                pool,
                &action,
                after(yield_now, runtime.settings.tick),
                yield_now,
            )
            .await?;
            return Ok(());
        }
        Ok(ActionOutcome::LeaseExpiredAfterStart) => {
            let yield_now = state.clock.now();
            ledger::yield_started_action_before_send(
                pool,
                &action,
                after(yield_now, runtime.settings.tick),
                yield_now,
            )
            .await?;
            return Ok(());
        }
        Ok(ActionOutcome::ClaimLost) => {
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
            let backoff = runtime.settings.backoff(action.effective_attempts());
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
            if action.effective_attempts() >= runtime.settings.max_attempts {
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
                let backoff = runtime.settings.backoff(action.effective_attempts());
                ledger::release_action(pool, &action, after(now, backoff), &message, now).await?;
            }
        }
    }
    Ok(())
}

enum ActionOutcome {
    Done,
    LeaseExpired,
    LeaseExpiredAfterStart,
    ClaimLost,
}

#[allow(clippy::too_many_arguments)]
async fn run_action(
    pool: &PgPool,
    runtime: &ConnectorRuntime,
    clock: &dyn Clock,
    provider: &dyn ConnectorProvider,
    context: &ConnectionContext,
    order: &ExternalOrder,
    action: &mut ledger::ActionRow,
    push: &ledger::PushRow,
) -> Result<Result<ActionOutcome, ProviderError>, sqlx::Error> {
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
            let previous_lease = action.lease_until;
            let start_now = clock.now();
            if !ledger::mark_action_attempt_started_with_lease(
                pool,
                action,
                after(start_now, runtime.settings.lease),
                start_now,
            )
            .await?
            {
                return Ok(Ok(ActionOutcome::ClaimLost));
            }
            let post_now = clock.now();
            if previous_lease.is_some_and(|prev| post_now >= prev)
                || action
                    .lease_until
                    .is_some_and(|until| after(post_now, timeout) >= until)
            {
                tracing::warn!(
                    action_id = %action.id,
                    "cancel action lease elapsed or is shorter than provider_timeout after marking attempt started; yielding before cancel_order"
                );
                return Ok(Ok(ActionOutcome::LeaseExpiredAfterStart));
            }
            Ok(
                with_timeout(timeout, provider.cancel_order(context, order, &cancel))
                    .await
                    .map(|()| ActionOutcome::Done),
            )
        }
        "refund" => {
            let payload = &action.payload;
            if let Some(code) = payload
                .get("blocked_code")
                .and_then(serde_json::Value::as_str)
            {
                return Ok(Err(ProviderError::Rejected {
                    code: code.to_string(),
                    message: payload
                        .get("blocked_detail")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("The refund cannot be mirrored as recorded.")
                        .to_string(),
                }));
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
            let store = match with_timeout(timeout, provider.refunded_total(context, order)).await {
                Ok(store) => store,
                Err(error) => {
                    if !ledger::mark_action_attempt_started(pool, action, clock.now()).await? {
                        return Ok(Ok(ActionOutcome::ClaimLost));
                    }
                    return Ok(Err(error));
                }
            };
            let amount_minor =
                match refund::amount_to_mirror(recorded_total_minor, &order_currency, &store) {
                    Ok(Some(amount)) => amount,
                    Ok(None) => {
                        if !ledger::mark_action_attempt_started(pool, action, clock.now()).await? {
                            return Ok(Ok(ActionOutcome::ClaimLost));
                        }
                        return Ok(Ok(ActionOutcome::Done));
                    }
                    Err(error) => return Ok(Err(error)),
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
                return Ok(Ok(ActionOutcome::LeaseExpired));
            }
            let previous_lease = action.lease_until;
            let start_now = clock.now();
            if !ledger::mark_action_attempt_started_with_lease(
                pool,
                action,
                after(start_now, runtime.settings.lease),
                start_now,
            )
            .await?
            {
                return Ok(Ok(ActionOutcome::ClaimLost));
            }
            let post_now = clock.now();
            if previous_lease.is_some_and(|prev| post_now >= prev)
                || action
                    .lease_until
                    .is_some_and(|until| after(post_now, timeout) >= until)
            {
                tracing::warn!(
                    action_id = %action.id,
                    "refund action lease elapsed or is shorter than provider_timeout after marking attempt started; yielding before record_refund"
                );
                return Ok(Ok(ActionOutcome::LeaseExpiredAfterStart));
            }
            Ok(
                with_timeout(timeout, provider.record_refund(context, order, &refund))
                    .await
                    .map(|()| ActionOutcome::Done),
            )
        }
        other => Ok(Err(ProviderError::Invalid(format!(
            "unknown action kind {other}"
        )))),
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
        let outcome = poll_connection_stock(
            state,
            runtime,
            &connection,
            MAX_CATALOG_PAGES_PER_POLL,
            CatalogPollMode::Periodic,
        )
        .await?;
        applied += outcome.applied;
        if !outcome.completed
            && !outcome.cursor_saved
            && !outcome.superseded
            && !outcome.terminal_stop
            && !outcome.deferred_by_backoff
        {
            if let Some(delay) = outcome.retry_after {
                let _ = store::schedule_stock_refresh_retry(
                    &state.pool,
                    connection.id,
                    after(state.clock.now(), delay),
                )
                .await?;
            }
        }
    }
    Ok(applied)
}

/// Continues ONLY connections that currently have a due, unexpired,
/// active-mapped multi-tick catalog cursor or pending missing-product
/// verification state in bounded continuation chunks so fast continuation
/// ticks never poll unrelated stores, never hammer errored connections, and
/// keep requested mapping-save refreshes responsive.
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
        let outcome = poll_connection_stock(
            state,
            runtime,
            &connection,
            MAX_CATALOG_PAGES_PER_CONTINUATION,
            CatalogPollMode::Continuation,
        )
        .await?;
        applied += outcome.applied;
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
        let Some(prepared_generation) =
            store::prepare_catalog_walk_for_refresh(&state.pool, connection.id, requested_at)
                .await?
        else {
            continue;
        };
        let outcome = poll_connection_stock(
            state,
            runtime,
            &connection,
            MAX_CATALOG_PAGES_PER_POLL,
            CatalogPollMode::RequestedRefresh {
                expected_generation: prepared_generation,
            },
        )
        .await?;
        applied += outcome.applied;
        if outcome.verification_deferred {
            if let Some(delay) = outcome.retry_after {
                store::defer_stock_refresh(
                    &state.pool,
                    connection.id,
                    requested_at,
                    after(state.clock.now(), delay),
                    prepared_generation,
                    outcome.provider_backoff,
                )
                .await?;
            }
        } else if outcome.deferred_by_backoff {
            // Another tick/replica recorded an active provider backoff before
            // this refresh called the store; keep the refresh pending until
            // the retry deadline elapses.
        } else if outcome.completed || outcome.cursor_saved || outcome.terminal_stop {
            let _ = store::clear_stock_refresh(
                &state.pool,
                connection.id,
                requested_at,
                prepared_generation,
            )
            .await?;
        } else if !outcome.superseded {
            if let Some(delay) = outcome.retry_after {
                store::defer_stock_refresh(
                    &state.pool,
                    connection.id,
                    requested_at,
                    after(state.clock.now(), delay),
                    prepared_generation,
                    outcome.provider_backoff,
                )
                .await?;
            }
        }
    }
    Ok(applied)
}

#[derive(Default)]
struct ApplyProductOutcome {
    applied: u64,
    needs_retry: bool,
    superseded: bool,
}

#[allow(clippy::too_many_arguments)]
async fn apply_catalog_product(
    state: &AppState,
    connection: &store::ConnectionRow,
    linked: &std::collections::BTreeSet<String>,
    seen: &mut std::collections::BTreeSet<String>,
    fences: &mut store::ConnectionStockFences,
    read_at: chrono::DateTime<chrono::Utc>,
    read_seq: i64,
    product: &super::provider::CatalogProduct,
) -> Result<ApplyProductOutcome, sqlx::Error> {
    let mut applied = 0;
    let mut needs_retry = false;
    let Some(walk_generation) = fences.walk_generation else {
        return Ok(ApplyProductOutcome::default());
    };
    if linked.contains(&product.provider_product_id) {
        let observed = product_sync::observe_fenced(
            &state.pool,
            read_at,
            connection.id,
            product,
            walk_generation,
        )
        .await?;
        if observed.superseded {
            return Ok(ApplyProductOutcome {
                applied: 0,
                needs_retry: false,
                superseded: true,
            });
        }
        seen.insert(product.provider_product_id.clone());
    }
    for variant in &product.variants {
        if !variant.made_to_order && variant.stock.is_none() {
            continue;
        }
        let key = (
            product.provider_product_id.clone(),
            variant.provider_variant_id.clone(),
        );
        let Some(mapping_fence) = fences.mappings.get(&key).cloned() else {
            // Mapping was added after the catalog read started; skip applying
            // pre-mapping stock until the post-mapping refresh runs.
            continue;
        };
        // Fail closed if the pre-read snapshot carried no live listing
        // revision: a catalog poll must never fall back to an unfenced write.
        let Some(expected_revision) = fences
            .listing_revisions
            .get(&mapping_fence.listing_id)
            .copied()
        else {
            continue;
        };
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
        if mapping.listing_id != mapping_fence.listing_id
            || mapping.variant_id != mapping_fence.variant_id
        {
            tracing::info!(
                connection_id = %connection.id,
                provider_product_id = %product.provider_product_id,
                provider_variant_id = %variant.provider_variant_id,
                "skipping stale catalog poll stock after mapping target changed"
            );
            continue;
        }
        let write_fence = stock::CatalogStockWriteFence {
            catalog_fence: crate::inventory::CatalogStockFence {
                connection_id: connection.id,
                walk_generation,
                mapping_id: mapping_fence.mapping_id,
                stock_epoch: mapping_fence.stock_epoch,
                webhook_revision_bumps: mapping_fence.webhook_revision_bumps,
                listing_id: mapping_fence.listing_id.clone(),
                variant_id: mapping_fence.variant_id.clone(),
                observed_at: read_at,
                observed_seq: read_seq,
            },
            expected_revision,
        };
        let outcome = match variant.stock {
            Some(level) if !variant.made_to_order => {
                stock::apply_stock_level_fenced(state, connection, &mapping, level, &write_fence)
                    .await?
            }
            _ => {
                stock::apply_made_to_order_fenced(state, connection, &mapping, &write_fence).await?
            }
        };
        match outcome {
            StockOutcome::Applied { .. } | StockOutcome::Switched { .. } => {
                if let Some(revision) = fences.listing_revisions.get_mut(&mapping_fence.listing_id)
                {
                    *revision += 1;
                }
                applied += 1;
            }
            StockOutcome::Retry(reason) => {
                let retryable = matches!(
                    reason.as_str(),
                    "revision_conflict"
                        | "catalog_rebase_required"
                        | "stock_not_tracked"
                        | "rate_limited"
                        | "internal"
                ) || reason.starts_with("status_5");
                tracing::warn!(
                    connection_id = %connection.id,
                    listing_id = %mapping.listing_id,
                    variant_id = %mapping.variant_id,
                    reason = %reason,
                    retryable,
                    "catalog stock write returned retry outcome"
                );
                if retryable {
                    needs_retry = true;
                }
            }
            StockOutcome::Unchanged
            | StockOutcome::AlreadyApplied
            | StockOutcome::Ignored(_)
            | StockOutcome::MappingError(_) => {}
        }
    }
    Ok(ApplyProductOutcome {
        applied,
        needs_retry,
        superseded: false,
    })
}

enum CatalogWalkStop {
    Complete,
    PageCapPaused,
    StockRetry,
    Unauthorized,
    InvalidCursor,
    TransientError { retry_after: Option<Duration> },
}

#[derive(Default)]
struct CatalogPollOutcome {
    applied: u64,
    superseded: bool,
    completed: bool,
    cursor_saved: bool,
    verification_deferred: bool,
    deferred_by_backoff: bool,
    terminal_stop: bool,
    retry_after: Option<Duration>,
    provider_backoff: bool,
}

async fn clear_catalog_cursor_on_terminal_open_failure(
    pool: &PgPool,
    connection_id: uuid::Uuid,
    expected_generation: Option<i64>,
) -> Result<bool, sqlx::Error> {
    let Some(snapshot) = store::load_catalog_poll_state(pool, connection_id).await? else {
        return Ok(false);
    };
    if expected_generation.is_some_and(|expected| snapshot.generation != expected) {
        return Ok(true);
    }
    if let Some(saved) = snapshot.state {
        let fence = store::CatalogWalkFence {
            generation: snapshot.generation,
            token: Some(saved.walk_token),
        };
        if store::retire_catalog_poll_state(pool, connection_id, fence)
            .await?
            .is_none()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[derive(Clone, Copy)]
enum CatalogPollMode {
    /// Periodic scheduled scan (`poll_stock`): starts a fresh catalog scan even
    /// when only missing-product retries remain so a single persistently
    /// failing product cannot starve catalog reads for other listings.
    Periodic,
    /// Bounded fast continuation (`continue_pending_stock_walks`): resumes
    /// saved cursors or pending missing-product checks without restarting from
    /// page 1.
    Continuation,
    /// Mapping-save or explicit stock refresh (`refresh_requested_stock`),
    /// fenced to its prepared walk generation.
    RequestedRefresh { expected_generation: i64 },
}

impl CatalogPollMode {
    fn expected_generation(self) -> Option<i64> {
        match self {
            Self::RequestedRefresh {
                expected_generation,
            } => Some(expected_generation),
            Self::Periodic | Self::Continuation => None,
        }
    }
}

async fn poll_connection_stock(
    state: &AppState,
    runtime: &ConnectorRuntime,
    connection: &store::ConnectionRow,
    max_pages: usize,
    mode: CatalogPollMode,
) -> Result<CatalogPollOutcome, sqlx::Error> {
    let expected_generation = mode.expected_generation();
    let Some(provider) = connection
        .provider_kind()
        .and_then(|kind| runtime.providers.get(kind))
    else {
        let superseded = clear_catalog_cursor_on_terminal_open_failure(
            &state.pool,
            connection.id,
            expected_generation,
        )
        .await?;
        return Ok(CatalogPollOutcome {
            superseded,
            terminal_stop: !superseded,
            ..CatalogPollOutcome::default()
        });
    };
    let context = match open_for_call(state, runtime, connection).await? {
        Ok(context) => context,
        Err(_) => {
            let superseded = clear_catalog_cursor_on_terminal_open_failure(
                &state.pool,
                connection.id,
                expected_generation,
            )
            .await?;
            return Ok(CatalogPollOutcome {
                superseded,
                terminal_stop: !superseded,
                ..CatalogPollOutcome::default()
            });
        }
    };
    let mut applied = 0;
    let Some(snapshot) = store::load_catalog_poll_state(&state.pool, connection.id).await? else {
        return Ok(CatalogPollOutcome::default());
    };
    if expected_generation.is_some_and(|expected| snapshot.generation != expected) {
        tracing::info!(
            connection_id = %connection.id,
            expected_generation,
            actual_generation = snapshot.generation,
            "catalog walk superseded before poll start; yielding"
        );
        return Ok(CatalogPollOutcome {
            applied: 0,
            superseded: true,
            ..CatalogPollOutcome::default()
        });
    }
    let now = state.clock.now();
    // Honor any active provider-imposed catalog retry deadline on BOTH the
    // saved-cursor path AND the no-cursor path (periodic poll and requested
    // refresh) before issuing any catalog or single-product request.
    if let Some(until) = snapshot.catalog_retry_after.filter(|&until| until > now) {
        tracing::debug!(
            connection_id = %connection.id,
            due_at = %until,
            "skipping catalog poll while connection retry deadline is active"
        );
        return Ok(CatalogPollOutcome {
            deferred_by_backoff: true,
            ..CatalogPollOutcome::default()
        });
    }
    let (fence, saved) = match snapshot.state {
        Some(saved)
            if (saved.next_page.is_some() || !saved.pending_missing_product_ids.is_empty())
                && saved.walk_started_at
                    + chrono::Duration::hours(CATALOG_CURSOR_MAX_AGE_HOURS)
                    > now =>
        {
            // Honor saved Retry-After / backoff deadlines on periodic polls,
            // fast continuations, and deferred refreshes so no path bypasses
            // an active cursor or verification backoff.
            if saved.updated_at > now {
                tracing::debug!(
                    connection_id = %connection.id,
                    due_at = %saved.updated_at,
                    "skipping catalog poll while saved walk retry backoff is active"
                );
                return Ok(CatalogPollOutcome {
                    deferred_by_backoff: true,
                    ..CatalogPollOutcome::default()
                });
            }
            let fence = store::CatalogWalkFence {
                generation: snapshot.generation,
                token: Some(saved.walk_token),
            };
            (fence, Some(saved))
        }
        Some(expired) => {
            // Also respect a deferred future `stock_refresh_requested_at` on
            // the no-cursor periodic path even if `catalog_retry_after` was
            // not set separately.
            if expected_generation.is_none()
                && snapshot
                    .stock_refresh_requested_at
                    .is_some_and(|at| at > now)
            {
                tracing::debug!(
                    connection_id = %connection.id,
                    due_at = ?snapshot.stock_refresh_requested_at,
                    "skipping periodic catalog poll while deferred refresh retry deadline is active"
                );
                return Ok(CatalogPollOutcome {
                    deferred_by_backoff: true,
                    ..CatalogPollOutcome::default()
                });
            }
            // Discard expired or empty walk state explicitly under its fence
            // so a concurrent replica or mapping refresh cannot be erased.
            let expired_fence = store::CatalogWalkFence {
                generation: snapshot.generation,
                token: Some(expired.walk_token),
            };
            let Some(next_generation) =
                store::clear_catalog_poll_state(&state.pool, connection.id, expired_fence).await?
            else {
                tracing::info!(
                    connection_id = %connection.id,
                    generation = snapshot.generation,
                    "expired catalog cursor was superseded before reset; yielding"
                );
                return Ok(CatalogPollOutcome {
                    applied: 0,
                    superseded: true,
                    ..CatalogPollOutcome::default()
                });
            };
            (
                store::CatalogWalkFence {
                    generation: next_generation,
                    token: None,
                },
                None,
            )
        }
        None => {
            // No saved cursor: periodic polls must still honor a deferred
            // future retry deadline stored on the connection (for example when
            // a requested refresh just received 429 on page 1 in the same tick).
            if expected_generation.is_none()
                && snapshot
                    .stock_refresh_requested_at
                    .is_some_and(|at| at > now)
            {
                tracing::debug!(
                    connection_id = %connection.id,
                    due_at = ?snapshot.stock_refresh_requested_at,
                    "skipping periodic catalog poll while no-cursor retry deadline is active"
                );
                return Ok(CatalogPollOutcome {
                    deferred_by_backoff: true,
                    ..CatalogPollOutcome::default()
                });
            }
            (
                store::CatalogWalkFence {
                    generation: snapshot.generation,
                    token: None,
                },
                None,
            )
        }
    };
    // A remap bumps the generation. Capture the fence before reading the IDs so
    // a concurrent remap invalidates the walk instead of consuming its refresh.
    let linked = product_sync::linked_products(&state.pool, connection.id).await?;
    struct InitialWalkState {
        page: Option<String>,
        walk_started: DateTime<Utc>,
        prior_walk_started: Option<DateTime<Utc>>,
        seen: std::collections::BTreeSet<String>,
        resumed_missing: Option<Vec<String>>,
        carried_missing: Vec<String>,
    }

    let resumed_walk = saved.is_some();
    let InitialWalkState {
        mut page,
        walk_started,
        prior_walk_started,
        mut seen,
        resumed_missing,
        carried_missing,
    } = match saved {
        Some(saved)
            if saved.next_page.is_none() && !saved.pending_missing_product_ids.is_empty() =>
        {
            let poll_overdue = matches!(mode, CatalogPollMode::Continuation)
                && chrono::Duration::from_std(runtime.settings.stock_poll_interval)
                    .ok()
                    .and_then(|interval| saved.walk_started_at.checked_add_signed(interval))
                    .is_some_and(|due_at| due_at <= now);
            if matches!(mode, CatalogPollMode::Periodic) || poll_overdue {
                // Periodic polls — and continuations once `stock_poll_interval`
                // has elapsed after `poll_stock` hit a transient retry backoff —
                // must scan the catalog from page 1 so a single persistently
                // failing missing product cannot starve live stock updates,
                // while retaining pending retries across passes.
                InitialWalkState {
                    page: None,
                    walk_started: now,
                    prior_walk_started: Some(saved.walk_started_at),
                    seen: std::collections::BTreeSet::new(),
                    resumed_missing: None,
                    carried_missing: saved.pending_missing_product_ids,
                }
            } else {
                InitialWalkState {
                    page: None,
                    walk_started: saved.walk_started_at,
                    prior_walk_started: Some(saved.walk_started_at),
                    seen: std::collections::BTreeSet::new(),
                    resumed_missing: Some(saved.pending_missing_product_ids),
                    carried_missing: Vec::new(),
                }
            }
        }
        Some(saved) => InitialWalkState {
            page: saved.next_page,
            walk_started: saved.walk_started_at,
            prior_walk_started: None,
            seen: saved.seen_product_ids.into_iter().collect(),
            resumed_missing: None,
            carried_missing: saved.pending_missing_product_ids,
        },
        None => InitialWalkState {
            page: None,
            walk_started: now,
            prior_walk_started: None,
            seen: std::collections::BTreeSet::new(),
            resumed_missing: None,
            carried_missing: Vec::new(),
        },
    };
    let mut pages_fetched = 0usize;
    let mut stop = if resumed_missing.is_some() {
        CatalogWalkStop::Complete
    } else {
        CatalogWalkStop::PageCapPaused
    };
    if resumed_missing.is_none() {
        for _ in 0..max_pages.max(1) {
            let mut stock_fences = store::snapshot_connection_stock_fences(
                &state.pool,
                connection.id,
                &connection.seller_pubky,
            )
            .await?;
            if stock_fences.walk_generation != Some(fence.generation) {
                tracing::info!(
                    connection_id = %connection.id,
                    expected_generation = fence.generation,
                    actual_generation = ?stock_fences.walk_generation,
                    "catalog walk superseded before page read; yielding"
                );
                return Ok(CatalogPollOutcome {
                    applied,
                    superseded: true,
                    ..CatalogPollOutcome::default()
                });
            }
            let read_at = state.clock.now();
            let read_seq = store::next_stock_observation_seq(&state.pool).await?;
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
            let current_page = page.clone();
            let mut page_needs_retry = false;
            for product in &catalog.products {
                let item = apply_catalog_product(
                    state,
                    connection,
                    &linked,
                    &mut seen,
                    &mut stock_fences,
                    read_at,
                    read_seq,
                    product,
                )
                .await?;
                if item.superseded {
                    tracing::info!(
                        connection_id = %connection.id,
                        expected_generation = fence.generation,
                        "catalog walk superseded while applying product observation; yielding"
                    );
                    return Ok(CatalogPollOutcome {
                        applied,
                        superseded: true,
                        ..CatalogPollOutcome::default()
                    });
                }
                applied += item.applied;
                page_needs_retry |= item.needs_retry;
            }
            if page_needs_retry {
                // Re-run this exact page on the next tick instead of advancing past
                // the conflicted product or marking the walk complete.
                page = current_page;
                stop = CatalogWalkStop::StockRetry;
                break;
            }
            page = catalog.next_page;
            if page.is_none() {
                stop = CatalogWalkStop::Complete;
                break;
            }
        }
    }
    let mut superseded = false;
    let mut completed = false;
    let mut cursor_saved = false;
    let mut verification_deferred = false;
    let mut terminal_stop = false;
    let mut deferred_retry: Option<Duration> = None;
    let mut provider_backoff = false;
    match stop {
        CatalogWalkStop::Complete => {
            let verify_missing = resumed_missing.is_some()
                || !carried_missing.is_empty()
                || resumed_walk
                || pages_fetched > 1;
            let missing: Vec<String> = match resumed_missing {
                Some(pending) => pending,
                None if !carried_missing.is_empty() => {
                    // Retain previously pending missing-product retries (still
                    // linked and still absent from the fresh scan) ahead of
                    // the rest of `linked - seen` so round-robin verification
                    // never starves the tail across bounded passes.
                    let mut combined: Vec<String> = Vec::new();
                    let mut queued: std::collections::HashSet<&str> =
                        std::collections::HashSet::new();
                    for id in &carried_missing {
                        if linked.contains(id) && !seen.contains(id) && queued.insert(id.as_str()) {
                            combined.push(id.clone());
                        }
                    }
                    for id in linked.difference(&seen) {
                        if queued.insert(id.as_str()) {
                            combined.push(id.clone());
                        }
                    }
                    combined
                }
                None => linked.difference(&seen).cloned().collect(),
            };
            if !verify_missing || missing.is_empty() {
                let Some(post_clear_generation) = store::complete_catalog_poll_state(
                    &state.pool,
                    connection.id,
                    fence,
                    state.clock.now(),
                )
                .await?
                else {
                    tracing::info!(
                        connection_id = %connection.id,
                        generation = fence.generation,
                        "catalog walk superseded before completion; skipping stale clear and removal reconciliation"
                    );
                    return Ok(CatalogPollOutcome {
                        applied,
                        superseded: true,
                        ..CatalogPollOutcome::default()
                    });
                };
                completed = true;
                for product_id in missing {
                    let observed = product_sync::observe_removed_fenced(
                        &state.pool,
                        walk_started,
                        connection.id,
                        &product_id,
                        post_clear_generation,
                    )
                    .await?;
                    if observed.superseded {
                        tracing::info!(
                            connection_id = %connection.id,
                            provider_product_id = %product_id,
                            expected_generation = post_clear_generation,
                            "catalog walk superseded during removal reconciliation; yielding"
                        );
                        return Ok(CatalogPollOutcome {
                            applied,
                            superseded: true,
                            ..CatalogPollOutcome::default()
                        });
                    }
                }
            } else {
                let mut retry_missing: Vec<String> = Vec::new();
                let mut remaining_from: Option<usize> = None;
                let mut verify_error_delay: Option<(Duration, bool)> = None;
                let mut checked = 0usize;
                let mut budget_capped = false;
                for (idx, product_id) in missing.iter().enumerate() {
                    if !linked.contains(product_id) {
                        continue;
                    }
                    if checked >= MAX_MISSING_PRODUCT_CHECKS_PER_PASS {
                        remaining_from = Some(idx);
                        budget_capped = true;
                        break;
                    }
                    checked += 1;
                    let mut stock_fences = store::snapshot_product_stock_fences(
                        &state.pool,
                        connection.id,
                        &connection.seller_pubky,
                        product_id,
                    )
                    .await?;
                    if stock_fences.walk_generation != Some(fence.generation) {
                        tracing::info!(
                            connection_id = %connection.id,
                            expected_generation = fence.generation,
                            actual_generation = ?stock_fences.walk_generation,
                            "catalog walk superseded during missing-product verification; yielding"
                        );
                        return Ok(CatalogPollOutcome {
                            applied,
                            superseded: true,
                            ..CatalogPollOutcome::default()
                        });
                    }
                    let read_at = state.clock.now();
                    let read_seq = store::next_stock_observation_seq(&state.pool).await?;
                    match with_timeout(
                        runtime.settings.provider_timeout,
                        provider.fetch_product(&context, product_id),
                    )
                    .await
                    {
                        Ok(Some(live_product)) => {
                            // Live product shifted across a page boundary during a
                            // multi-page/multi-tick walk: apply it instead of
                            // falsely marking it removed.
                            let item = apply_catalog_product(
                                state,
                                connection,
                                &linked,
                                &mut seen,
                                &mut stock_fences,
                                read_at,
                                read_seq,
                                &live_product,
                            )
                            .await?;
                            if item.superseded {
                                tracing::info!(
                                    connection_id = %connection.id,
                                    provider_product_id = %product_id,
                                    expected_generation = fence.generation,
                                    "catalog walk superseded after fetch_product live observation; yielding"
                                );
                                return Ok(CatalogPollOutcome {
                                    applied,
                                    superseded: true,
                                    ..CatalogPollOutcome::default()
                                });
                            }
                            applied += item.applied;
                            if item.needs_retry {
                                retry_missing.push(product_id.clone());
                            }
                            continue;
                        }
                        Ok(None) => {
                            let observed = product_sync::observe_removed_fenced(
                                &state.pool,
                                read_at,
                                connection.id,
                                product_id,
                                fence.generation,
                            )
                            .await?;
                            if observed.superseded {
                                tracing::info!(
                                    connection_id = %connection.id,
                                    provider_product_id = %product_id,
                                    expected_generation = fence.generation,
                                    "catalog walk superseded before committing removal; yielding"
                                );
                                return Ok(CatalogPollOutcome {
                                    applied,
                                    superseded: true,
                                    ..CatalogPollOutcome::default()
                                });
                            }
                        }
                        Err(ProviderError::Rejected { code, message }) => {
                            // Item-specific permanent rejection (e.g. a malformed
                            // or negative WooCommerce product ID): skip this
                            // mapping without marking it removed, and continue
                            // reconciling remaining missing products.
                            tracing::warn!(
                                connection_id = %connection.id,
                                provider_product_id = %product_id,
                                code = %code,
                                message = %message,
                                "skipping missing-product verification for rejected product id; continuing remaining candidates"
                            );
                            continue;
                        }
                        Err(ProviderError::Invalid(message)) => {
                            // Permanent invalid-input or capability failure
                            // where nothing was sent: skip without marking
                            // removed and without persisting into
                            // `pending_missing_product_ids` so verification
                            // does not permanently livelock the remaining tail.
                            tracing::warn!(
                                connection_id = %connection.id,
                                provider_product_id = %product_id,
                                message = %message,
                                "skipping missing-product verification for invalid product check; continuing remaining candidates"
                            );
                            continue;
                        }
                        Err(ProviderError::Unauthorized) => {
                            credentials_rejected(&state.pool, connection, state.clock.now())
                                .await?;
                            if store::retire_catalog_poll_state(&state.pool, connection.id, fence)
                                .await?
                                .is_none()
                            {
                                superseded = true;
                            } else {
                                terminal_stop = true;
                            }
                            break;
                        }
                        Err(ProviderError::RateLimited { retry_after }) => {
                            let delay = retry_after
                                .unwrap_or_else(|| runtime.settings.backoff(1))
                                .max(runtime.settings.tick)
                                .min(super::config::MAX_RETRY_DELAY);
                            tracing::warn!(
                                connection_id = %connection.id,
                                provider_product_id = %product_id,
                                ?retry_after,
                                "pausing missing-product verification after rate limit; retaining remaining candidates"
                            );
                            remaining_from = Some(idx);
                            verify_error_delay = Some((delay, true));
                            break;
                        }
                        Err(ProviderError::Unknown(message)) => {
                            let delay = runtime
                                .settings
                                .backoff(1)
                                .max(runtime.settings.tick)
                                .min(super::config::MAX_RETRY_DELAY);
                            tracing::warn!(
                                connection_id = %connection.id,
                                provider_product_id = %product_id,
                                message = %message,
                                "pausing missing-product verification after transient provider error; retaining remaining candidates"
                            );
                            // A 5xx or timeout can be specific to this product.
                            // Honor the backoff, then give the untried IDs their turn.
                            retry_missing.push(product_id.clone());
                            remaining_from = Some(idx + 1);
                            verify_error_delay = Some((delay, true));
                            break;
                        }
                    }
                }
                if !superseded && !terminal_stop {
                    // Process untouched IDs before retrying a stock conflict or
                    // an individual product lookup that failed.
                    let mut remaining: Vec<String> = Vec::new();
                    let mut queued: std::collections::HashSet<&str> =
                        std::collections::HashSet::new();
                    if let Some(start_idx) = remaining_from {
                        for id in &missing[start_idx..] {
                            if linked.contains(id) && queued.insert(id.as_str()) {
                                remaining.push(id.clone());
                            }
                        }
                    }
                    for id in &retry_missing {
                        if linked.contains(id) && queued.insert(id.as_str()) {
                            remaining.push(id.clone());
                        }
                    }
                    if remaining.is_empty() {
                        if store::complete_catalog_poll_state(
                            &state.pool,
                            connection.id,
                            fence,
                            state.clock.now(),
                        )
                        .await?
                        .is_none()
                        {
                            tracing::info!(
                                connection_id = %connection.id,
                                generation = fence.generation,
                                "catalog walk superseded before verification completion; preserving newer walk state"
                            );
                            superseded = true;
                        } else {
                            completed = true;
                        }
                    } else if budget_capped && verify_error_delay.is_none() {
                        // Stopped solely due to the per-pass verification cap:
                        // persist the untouched tail (plus any conflicted
                        // retries) as immediately due for the next continuation
                        // pass without imposing provider backoff.
                        if store::save_catalog_poll_state(
                            &state.pool,
                            connection.id,
                            fence,
                            None,
                            walk_started,
                            &[],
                            &remaining,
                            state.clock.now(),
                            None,
                        )
                        .await?
                        .is_none()
                        {
                            tracing::info!(
                                connection_id = %connection.id,
                                generation = fence.generation,
                                "catalog walk superseded before saving budgeted missing-product checks; preserving newer walk state"
                            );
                            superseded = true;
                        } else {
                            cursor_saved = true;
                        }
                    } else {
                        let (delay, is_provider_backoff) = verify_error_delay.unwrap_or((
                            runtime.settings.tick.min(super::config::MAX_RETRY_DELAY),
                            false,
                        ));
                        let retry_at = after(state.clock.now(), delay);
                        if store::save_catalog_poll_state(
                            &state.pool,
                            connection.id,
                            fence,
                            None,
                            walk_started,
                            &[],
                            &remaining,
                            retry_at,
                            is_provider_backoff.then_some(retry_at),
                        )
                        .await?
                        .is_none()
                        {
                            tracing::info!(
                                connection_id = %connection.id,
                                generation = fence.generation,
                                "catalog walk superseded before saving remaining missing-product checks; preserving newer walk state"
                            );
                            superseded = true;
                        } else {
                            cursor_saved = true;
                            verification_deferred = true;
                            deferred_retry = Some(delay);
                            provider_backoff = is_provider_backoff;
                        }
                    }
                }
            }
        }
        CatalogWalkStop::Unauthorized | CatalogWalkStop::InvalidCursor => {
            if store::retire_catalog_poll_state(&state.pool, connection.id, fence)
                .await?
                .is_none()
            {
                tracing::info!(
                    connection_id = %connection.id,
                    generation = fence.generation,
                    "catalog walk superseded before cursor reset; preserving newer walk state"
                );
                superseded = true;
            } else {
                terminal_stop = true;
            }
        }
        CatalogWalkStop::PageCapPaused => {
            if let Some(next_page) = page.as_deref() {
                let remaining_carried: Vec<String> = carried_missing
                    .into_iter()
                    .filter(|id| linked.contains(id) && !seen.contains(id))
                    .collect();
                let seen_vec: Vec<String> = seen.into_iter().collect();
                if store::save_catalog_poll_state(
                    &state.pool,
                    connection.id,
                    fence,
                    Some(next_page),
                    walk_started,
                    &seen_vec,
                    &remaining_carried,
                    state.clock.now(),
                    None,
                )
                .await?
                .is_none()
                {
                    tracing::info!(
                        connection_id = %connection.id,
                        generation = fence.generation,
                        "catalog walk superseded before cursor save; preserving newer walk state"
                    );
                    superseded = true;
                } else {
                    cursor_saved = true;
                }
            }
        }
        CatalogWalkStop::StockRetry => {
            let delay = runtime.settings.tick.min(super::config::MAX_RETRY_DELAY);
            let remaining_carried: Vec<String> = carried_missing
                .into_iter()
                .filter(|id| linked.contains(id) && !seen.contains(id))
                .collect();
            if let Some(retry_page) = page.as_deref() {
                let seen_vec: Vec<String> = seen.into_iter().collect();
                if store::save_catalog_poll_state(
                    &state.pool,
                    connection.id,
                    fence,
                    Some(retry_page),
                    walk_started,
                    &seen_vec,
                    &remaining_carried,
                    after(state.clock.now(), delay),
                    None,
                )
                .await?
                .is_none()
                {
                    tracing::info!(
                        connection_id = %connection.id,
                        generation = fence.generation,
                        "catalog walk superseded before stock-retry cursor save; preserving newer walk state"
                    );
                    superseded = true;
                } else {
                    cursor_saved = true;
                }
            } else if !remaining_carried.is_empty() {
                // Keep `cursor_saved = false` so callers like `poll_stock`
                // still schedule a full-scan retry (`stock_refresh_requested_at`)
                // instead of dropping page 1 and pages 2..N to a missing-only
                // continuation, and preserve `prior_walk_started` so an overdue
                // continuation also promotes back to page 1.
                if store::save_catalog_poll_state(
                    &state.pool,
                    connection.id,
                    fence,
                    None,
                    prior_walk_started.unwrap_or(walk_started),
                    &[],
                    &remaining_carried,
                    after(state.clock.now(), delay),
                    None,
                )
                .await?
                .is_none()
                {
                    tracing::info!(
                        connection_id = %connection.id,
                        generation = fence.generation,
                        "catalog walk superseded before page-1 stock-retry deferral; preserving newer walk state"
                    );
                    superseded = true;
                } else {
                    deferred_retry = Some(delay);
                }
            } else {
                deferred_retry = Some(delay);
            }
        }
        CatalogWalkStop::TransientError { retry_after } => {
            if let Some(next_page) = page.as_deref() {
                // Defer continuation via `updated_at` and connection-level
                // `catalog_retry_after` so fast ticks and periodic polls do
                // not storm the store while it is returning 5xx/429/timeouts.
                let delay = retry_after
                    .unwrap_or(runtime.settings.stock_poll_interval)
                    .max(runtime.settings.tick)
                    .min(super::config::MAX_RETRY_DELAY);
                let retry_at = after(state.clock.now(), delay);
                let remaining_carried: Vec<String> = carried_missing
                    .into_iter()
                    .filter(|id| linked.contains(id) && !seen.contains(id))
                    .collect();
                let seen_vec: Vec<String> = seen.into_iter().collect();
                if store::save_catalog_poll_state(
                    &state.pool,
                    connection.id,
                    fence,
                    Some(next_page),
                    walk_started,
                    &seen_vec,
                    &remaining_carried,
                    retry_at,
                    Some(retry_at),
                )
                .await?
                .is_none()
                {
                    tracing::info!(
                        connection_id = %connection.id,
                        generation = fence.generation,
                        "catalog walk superseded before transient cursor deferral; preserving newer walk state"
                    );
                    superseded = true;
                } else {
                    cursor_saved = true;
                }
            } else {
                // First-page transient failure (429/5xx/timeout): record the
                // connection retry deadline under our walk fence so both
                // no-cursor periodic polls and requested refreshes honor it
                // (clamped to at least one tick so `Retry-After: 0` cannot spin).
                let delay = retry_after
                    .unwrap_or_else(|| runtime.settings.backoff(1))
                    .max(runtime.settings.tick)
                    .min(super::config::MAX_RETRY_DELAY);
                let retry_at = after(state.clock.now(), delay);
                if !store::record_catalog_retry_after(&state.pool, connection.id, fence, retry_at)
                    .await?
                {
                    tracing::info!(
                        connection_id = %connection.id,
                        generation = fence.generation,
                        "catalog walk superseded before first-page retry deferral; preserving newer walk state"
                    );
                    superseded = true;
                } else {
                    deferred_retry = Some(delay);
                    provider_backoff = true;
                }
            }
        }
    }
    Ok(CatalogPollOutcome {
        applied,
        superseded,
        completed,
        cursor_saved,
        verification_deferred,
        deferred_by_backoff: false,
        terminal_stop,
        retry_after: deferred_retry,
        provider_backoff,
    })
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
