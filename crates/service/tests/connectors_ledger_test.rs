//! The order-push ledger against PostgreSQL: duplicate events, a crash
//! between `sending` and `created`, concurrent workers, throttling,
//! quarantine and retry, and the cancel and refund mirrors. Everything is
//! driven through the real event feed (`events`) by the worker passes, with
//! a real in-test provider.

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use common::connector_provider::*;
use common::{create_paid_order, execute, new_actor, order_command, PaidOrder, TestActor, TestApp};
use marketplace_service::clock::Clock;
use marketplace_service::connectors::ledger;
use marketplace_service::connectors::outbox;
use marketplace_service::connectors::worker;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

struct Scenario {
    app: TestApp,
    store: Arc<TestStore>,
    seller: TestActor,
    buyer: TestActor,
    connection: Uuid,
    order: PaidOrder,
}

/// A connected store, a mapped listing and one paid order whose
/// `payment.confirmed` event has not been consumed yet.
async fn scenario(pool: PgPool) -> Scenario {
    scenario_with_settings(pool, test_settings()).await
}

async fn scenario_with_settings(
    pool: PgPool,
    settings: marketplace_service::connectors::config::ConnectorSettings,
) -> Scenario {
    let (app, store) = connector_app_with(pool, test_keys(), settings).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let connection = connect_shop(&app, &seller, SHOP).await;
    let order = create_paid_order(&app, &seller, &buyer).await;
    map_listing(&app, &seller, connection, "boots_01", "prod-1", "var-1").await;
    Scenario {
        app,
        store,
        seller,
        buyer,
        connection,
        order,
    }
}

impl Scenario {
    async fn pass(&self) {
        settled_pass(&self.app).await;
    }

    async fn push(&self) -> (String, Option<String>, Option<String>, i32) {
        push_state(&self.app.pool, &self.order.order_id).await
    }

    fn after(&self, seconds: i64) {
        self.app.clock.advance_seconds(seconds);
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_paid_order_is_pushed_once_with_no_buyer_or_address(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    let (state, external, reason, attempts) = s.push().await;
    assert_eq!(state, "created");
    assert_eq!(external.as_deref(), Some("ext-1"));
    assert_eq!(reason, None);
    assert_eq!(attempts, 1);
    assert_eq!(s.store.pushes(), 1);
    assert_eq!(
        s.store.find_calls.load(Ordering::SeqCst),
        0,
        "a first attempt has nothing to look up"
    );
    let pushed = s
        .store
        .last_order_push
        .lock()
        .expect("push lock")
        .clone()
        .expect("a push was recorded");
    assert_eq!(pushed.pubky_order_id.to_string(), s.order.order_id);
    assert_eq!(pushed.lines.len(), 1);
    assert_eq!(pushed.lines[0].provider_product_id, "prod-1");
    assert_eq!(pushed.lines[0].provider_variant_id, "var-1");
    assert_eq!(pushed.lines[0].quantity, 1);
    assert_eq!(pushed.total_minor, s.order.total_minor);
    assert!(
        pushed.shipping_address.is_none(),
        "no opt-in, so no address reaches the store"
    );
    assert!(!format!("{pushed:?}").contains(&s.buyer.pubky));
    assert_eq!(
        s.store.last_app.lock().expect("app lock").as_deref(),
        Some(TEST_CLIENT_ID),
        "the provider call carries the connection's own app"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn duplicate_event_delivery_creates_one_ledger_row_and_one_push(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    for _ in 0..2 {
        sqlx::query("UPDATE connector_event_cursor SET sequence = 0 WHERE name = 'events'")
            .execute(&s.app.pool)
            .await
            .expect("rewind cursor");
        s.pass().await;
    }
    assert_eq!(
        common::count(&s.app.pool, "SELECT COUNT(*) FROM connector_order_push").await,
        1
    );
    assert_eq!(s.store.pushes(), 1);
    assert_eq!(s.store.remote_orders().len(), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn crash_after_the_remote_create_is_reconciled_by_a_lookup(pool: PgPool) {
    let s = scenario(pool).await;
    settled_consume(&s.app).await;
    let mut claim = ledger::claim_next_push(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(60),
        &["shopify".to_string()],
    )
    .await
    .expect("claim")
    .expect("a due push");
    assert!(!claim.lookup_first);
    assert!(
        ledger::mark_push_attempt_started(&s.app.pool, &mut claim.row, s.app.clock.now())
            .await
            .expect("start crashed attempt")
    );
    s.store.plant_order(claim.row.pubky_order_id, "ext-crashed");
    assert_eq!(s.push().await.0, "sending");

    worker::drive_pushes(&s.app.state, 10).await.expect("drive");
    assert_eq!(s.store.pushes(), 0);
    assert_eq!(s.push().await.0, "sending");

    s.after(61);
    worker::drive_pushes(&s.app.state, 10).await.expect("drive");
    let (state, external, _, attempts) = s.push().await;
    assert_eq!(state, "created");
    assert_eq!(external.as_deref(), Some("ext-crashed"));
    assert_eq!(attempts, 2);
    assert_eq!(s.store.find_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        s.store.pushes(),
        0,
        "the order already existed; no second push"
    );
    assert_eq!(s.store.remote_orders().len(), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn crash_before_the_remote_create_pushes_once_after_the_lookup_finds_nothing(pool: PgPool) {
    let s = scenario(pool).await;
    settled_consume(&s.app).await;
    ledger::claim_next_push(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(60),
        &["shopify".to_string()],
    )
    .await
    .expect("claim")
    .expect("a due push");
    s.after(61);
    worker::drive_pushes(&s.app.state, 10).await.expect("drive");
    assert_eq!(s.push().await.0, "created");
    assert_eq!(s.store.find_calls.load(Ordering::SeqCst), 1);
    assert_eq!(s.store.pushes(), 1);
    assert_eq!(s.store.remote_orders().len(), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unknown_outcome_after_a_real_create_never_duplicates(pool: PgPool) {
    let s = scenario(pool).await;
    s.store.script(PushScript::CreateThenUnknown);
    s.pass().await;
    let (state, external, _, attempts) = s.push().await;
    assert_eq!(
        state, "sending",
        "the outcome is unknown, so the row stays sending"
    );
    assert_eq!(external, None);
    assert_eq!(attempts, 1);
    assert_eq!(s.store.remote_orders().len(), 1);

    s.after(5);
    s.pass().await;
    assert_eq!(s.store.pushes(), 1);

    s.after(10);
    s.pass().await;
    let (state, external, _, _) = s.push().await;
    assert_eq!(state, "created");
    assert_eq!(external.as_deref(), Some("ext-1"));
    assert_eq!(s.store.pushes(), 1, "found by lookup; not pushed again");
    assert_eq!(s.store.remote_orders().len(), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unknown_outcome_without_a_create_is_retried_after_the_lookup(pool: PgPool) {
    let s = scenario(pool).await;
    s.store.script(PushScript::UnknownWithoutCreate);
    s.pass().await;
    assert_eq!(s.push().await.0, "sending");
    s.after(11);
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    assert_eq!(s.store.find_calls.load(Ordering::SeqCst), 1);
    assert_eq!(s.store.pushes(), 2);
    assert_eq!(s.store.remote_orders().len(), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_provider_call_that_outlives_its_timeout_is_an_unknown_outcome(pool: PgPool) {
    let mut settings = test_settings();
    settings.provider_timeout = Duration::from_secs(1);
    let (app, store) = connector_app_with(pool, test_keys(), settings).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let connection = connect_shop(&app, &seller, SHOP).await;
    let order = create_paid_order(&app, &seller, &buyer).await;
    map_listing(&app, &seller, connection, "boots_01", "prod-1", "var-1").await;
    *store.push_delay.lock().expect("delay lock") = Duration::from_secs(5);
    settled_pass(&app).await;
    let (state, _, _, _) = push_state(&app.pool, &order.order_id).await;
    assert_eq!(state, "sending");
    assert_eq!(
        store.remote_orders().len(),
        0,
        "the cancelled call never reached its create"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_workers_on_one_order_push_exactly_once(pool: PgPool) {
    let s = scenario(pool).await;
    settled_consume(&s.app).await;
    *s.store.push_delay.lock().expect("delay lock") = Duration::from_millis(200);
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let state = s.app.state.clone();
        tasks.push(tokio::spawn(async move {
            worker::drive_pushes(&state, 5).await.expect("drive")
        }));
    }
    let mut handled = 0;
    for task in tasks {
        handled += task.await.expect("worker task");
    }
    assert_eq!(handled, 1, "one worker owned the row");
    assert_eq!(s.store.pushes(), 1);
    assert_eq!(s.store.remote_orders().len(), 1);
    assert_eq!(s.push().await.0, "created");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_second_worker_interleaved_with_an_open_push_does_nothing(pool: PgPool) {
    let s = scenario(pool).await;
    settled_consume(&s.app).await;
    let gate = s.store.open_gate();

    let first = {
        let state = s.app.state.clone();
        tokio::spawn(async move { worker::drive_pushes(&state, 5).await.expect("worker A") })
    };
    gate.entered.notified().await;
    assert_eq!(s.push().await.0, "sending");
    assert_eq!(s.store.remote_orders().len(), 0);

    assert_eq!(
        worker::drive_pushes(&s.app.state, 5)
            .await
            .expect("worker B"),
        0
    );
    s.after(30);
    assert_eq!(
        worker::drive_pushes(&s.app.state, 5)
            .await
            .expect("worker C"),
        0
    );
    assert_eq!(s.store.pushes(), 1);

    gate.release.notify_one();
    assert_eq!(first.await.expect("worker A task"), 1);
    assert_eq!(s.push().await.0, "created");
    assert_eq!(s.store.pushes(), 1);
    assert_eq!(s.store.remote_orders().len(), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_worker_that_lost_its_lease_cannot_overwrite_the_new_owner(pool: PgPool) {
    let s = scenario(pool).await;
    settled_consume(&s.app).await;
    let mut stale = ledger::claim_next_push(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(60),
        &["shopify".to_string()],
    )
    .await
    .expect("claim")
    .expect("a due push");
    assert!(
        ledger::mark_push_attempt_started(&s.app.pool, &mut stale.row, s.app.clock.now())
            .await
            .expect("start stale attempt")
    );

    s.after(61);
    worker::drive_pushes(&s.app.state, 5)
        .await
        .expect("takeover");
    let (state, external, _, attempts) = s.push().await;
    assert_eq!((state.as_str(), attempts), ("created", 2));

    let now = s.app.clock.now();
    assert!(
        !ledger::mark_created(&s.app.pool, &stale.row, "ext-late", now)
            .await
            .expect("late created")
    );
    assert!(
        !ledger::release_unknown(&s.app.pool, &stale.row, now, "late", now)
            .await
            .expect("late release")
    );
    let connection =
        marketplace_service::connectors::store::get(&s.app.pool, stale.row.connection_id)
            .await
            .expect("connection read")
            .expect("connection");
    assert!(
        !ledger::quarantine_push(&s.app.pool, &stale.row, &connection, "late", "late", now)
            .await
            .expect("late quarantine")
    );
    let (state, after_external, _, _) = s.push().await;
    assert_eq!(state, "created");
    assert_eq!(after_external, external);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_throttled_push_waits_and_then_goes_without_a_lookup(pool: PgPool) {
    let s = scenario(pool).await;
    s.store
        .script(PushScript::RateLimited(Some(Duration::from_secs(120))));
    s.pass().await;
    let (state, _, _, attempts) = s.push().await;
    assert_eq!((state.as_str(), attempts), ("pending", 1));
    assert_eq!(s.store.remote_orders().len(), 0);

    s.after(60);
    s.pass().await;
    assert_eq!(s.store.pushes(), 1, "Retry-After is honoured");

    s.after(61);
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    assert_eq!(
        s.store.find_calls.load(Ordering::SeqCst),
        0,
        "a throttle is a definite refusal, so no lookup is needed"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_retry_after_beyond_any_date_waits_at_most_a_day(pool: PgPool) {
    let s = scenario(pool).await;
    let hints = [
        Duration::from_secs(9_000_000_000_000),
        Duration::from_secs(u64::MAX),
        Duration::MAX,
    ];
    for (n, hint) in hints.into_iter().enumerate() {
        s.store.script(PushScript::RateLimited(Some(hint)));
        s.pass().await;
        let (state, _, _, attempts) = s.push().await;
        assert_eq!((state.as_str(), attempts), ("pending", n as i32 + 1));
        let next: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
            "SELECT next_attempt_at FROM connector_order_push WHERE pubky_order_id = $1::uuid",
        )
        .bind(&s.order.order_id)
        .fetch_one(&s.app.pool)
        .await
        .expect("push row");
        assert_eq!(
            next - s.app.clock.now(),
            chrono::Duration::days(1),
            "{hint:?}"
        );
        s.after(86_400);
    }
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_rate_limited_cancel_beyond_any_date_waits_at_most_a_day(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    let order_id = s.order.order_id.as_str();
    execute(
        &s.app,
        &s.buyer.token,
        &order_command(
            "order.cancel_request",
            order_id,
            2,
            json!({ "reason": "changed my mind" }),
            1_401,
        ),
    )
    .await;
    let (status, body) = execute(
        &s.app,
        &s.seller.token,
        &order_command("order.cancel_approve", order_id, 3, json!({}), 1_402),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    *s.store
        .cancel_rate_limited_once
        .lock()
        .expect("cancel rate limit lock") = Some(Duration::from_secs(9_000_000_000_000));
    s.pass().await;
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 1);
    let next: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT next_attempt_at FROM connector_order_actions WHERE kind = 'cancel'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("cancel action");
    assert_eq!(next - s.app.clock.now(), chrono::Duration::days(1));

    s.after(86_400);
    s.pass().await;
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 2);
    assert!(s.store.remote_orders()[0].cancelled);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refused_push_is_quarantined_alerted_and_retried_after_a_lookup(pool: PgPool) {
    let s = scenario(pool).await;
    s.store.script(PushScript::Rejected("validation"));
    s.pass().await;
    let (state, external, reason, _) = s.push().await;
    assert_eq!(state, "quarantined");
    assert_eq!(external, None);
    assert_eq!(reason.as_deref(), Some("validation"));

    let (status, alerts) = api(
        &s.app,
        "GET",
        "/v1/connectors/alerts?unresolved=true",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(alerts["alerts"].as_array().expect("alerts").len(), 1);
    assert_eq!(alerts["alerts"][0]["kind"], "push_quarantined");
    assert_eq!(alerts["alerts"][0]["pubky_order_id"], s.order.order_id);

    let (status, pushes) = api(
        &s.app,
        "GET",
        &format!("/v1/connectors/{}/pushes", s.connection),
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pushes["pushes"][0]["quarantine_reason"], "validation");
    assert_eq!(
        pushes["pushes"][0]["quarantine_severity"],
        "action_required"
    );

    let url = format!(
        "/v1/connectors/{}/pushes/{}/retry",
        s.connection, s.order.order_id
    );
    let (status, queued) = api(&s.app, "POST", &url, Some(&s.seller.token), &json!(null)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
    assert_eq!(queued["push"]["state"], "sending");
    let (status, again) = api(&s.app, "POST", &url, Some(&s.seller.token), &json!(null)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(again["error"]["code"], "not_retryable");

    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    assert_eq!(
        s.store.find_calls.load(Ordering::SeqCst),
        1,
        "a retry looks the order up first"
    );
    assert_eq!(s.store.remote_orders().len(), 1);

    let (status, done) = api(&s.app, "POST", &url, Some(&s.seller.token), &json!(null)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(done["error"]["code"], "already_created");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_mapping_removed_before_the_push_sets_the_order_aside_until_it_is_restored(pool: PgPool) {
    let (app, store) = connector_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let connection = connect_shop(&app, &seller, SHOP).await;
    let order = create_paid_order(&app, &seller, &buyer).await;
    map_listing(&app, &seller, connection, "boots_01", "prod-1", "var-1").await;
    settled_consume(&app).await;
    // The seller removes the mapping between the event and the push.
    api(
        &app,
        "PUT",
        &format!("/v1/connectors/{connection}/mappings"),
        Some(&seller.token),
        &json!({ "mappings": [] }),
    )
    .await;
    worker::drive_pushes(&app.state, 10).await.expect("drive");
    let (state, _, reason, _) = push_state(&app.pool, &order.order_id).await;
    assert_eq!(state, "quarantined");
    assert_eq!(reason.as_deref(), Some("no_mapped_lines"));
    assert_eq!(store.pushes(), 0);
    // Not sent, and never silently: one `listing_not_linked` alert on the
    // order names the listing, and no generic quarantine alert.
    let alerts: Vec<(String, Option<uuid::Uuid>, String)> =
        sqlx::query_as("SELECT kind, pubky_order_id, detail FROM connector_alerts")
            .fetch_all(&app.pool)
            .await
            .expect("alerts");
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    assert_eq!(alerts[0].0, "listing_not_linked");
    assert_eq!(
        alerts[0].1.map(|id| id.to_string()).as_deref(),
        Some(order.order_id.as_str())
    );
    assert!(
        alerts[0].2.contains("listing boots_01 is not linked"),
        "{}",
        alerts[0].2
    );
    let (_, pushes) = api(
        &app,
        "GET",
        &format!("/v1/connectors/{connection}/pushes"),
        Some(&seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(pushes["pushes"][0]["quarantine_severity"], "info");

    map_listing(&app, &seller, connection, "boots_01", "prod-1", "var-1").await;
    let (status, _) = api(
        &app,
        "POST",
        &format!(
            "/v1/connectors/{connection}/pushes/{}/retry",
            order.order_id
        ),
        Some(&seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    settled_pass(&app).await;
    assert_eq!(push_state(&app.pool, &order.order_id).await.0, "created");
    assert_eq!(
        common::count(
            &app.pool,
            "SELECT COUNT(*) FROM connector_alerts \
             WHERE kind = 'listing_not_linked' AND resolved_at IS NULL"
        )
        .await,
        0,
        "the order reached the store, so its not-linked alert is resolved"
    );
}

/// A second listing of the same seller, registered next to `boots_01`.
fn second_listing_command(seller: &str) -> serde_json::Value {
    let mut command = common::register_command(seller, 2);
    command["command_id"] = json!("018f47d2-6a27-7c23-a49d-6b21bb770121");
    command["aggregate_id"] = json!(format!("listing:{seller}_socks_01"));
    command["payload"]["listing_id"] = json!("socks_01");
    command
}

/// One checkout with a line for each of the seller's two listings, paid.
async fn two_line_order(app: &TestApp, seller: &TestActor, buyer: &TestActor) -> String {
    for command in [
        common::register_command(&seller.pubky, 3),
        second_listing_command(&seller.pubky),
    ] {
        let (status, body) = execute(app, &seller.token, &command).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let mut checkout = common::checkout_command(&seller.pubky);
    checkout["payload"]["lines"] = json!([
        { "listing_aggregate_id": common::listing_aggregate(&seller.pubky), "expected_revision": 1, "quantity": 1 },
        { "listing_aggregate_id": format!("listing:{}_socks_01", seller.pubky), "expected_revision": 1, "quantity": 1 },
    ]);
    let (status, body) = execute(app, &buyer.token, &checkout).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let order_id = body["result"]["orders"][0]["id"]
        .as_str()
        .expect("order")
        .to_string();
    let payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment")
        .to_string();
    let (status, body) = execute(
        app,
        &buyer.token,
        &common::payment_command(&payment_id, 1, "confirmed", 1, 1_050),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    order_id
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_order_with_no_mapped_line_is_a_pubky_only_sale_and_is_not_pushed(pool: PgPool) {
    let (app, store) = connector_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let connection = connect_shop(&app, &seller, SHOP).await;
    let order = create_paid_order(&app, &seller, &buyer).await;
    // The store maps some other listing, so the connection has mappings but
    // none for this order.
    let (status, body) = execute(&app, &seller.token, &second_listing_command(&seller.pubky)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    map_listing(&app, &seller, connection, "socks_01", "prod-9", "var-9").await;
    settled_pass(&app).await;
    assert_eq!(
        common::count(&app.pool, "SELECT COUNT(*) FROM connector_order_push").await,
        0,
        "{}",
        order.order_id
    );
    assert_eq!(
        common::count(&app.pool, "SELECT COUNT(*) FROM connector_alerts").await,
        0
    );
    assert_eq!(store.pushes(), 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_order_with_only_some_lines_mapped_is_quarantined_with_an_alert(pool: PgPool) {
    let (app, store) = connector_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let connection = connect_shop(&app, &seller, SHOP).await;
    let order_id = two_line_order(&app, &seller, &buyer).await;
    map_listing(&app, &seller, connection, "boots_01", "prod-1", "var-1").await;
    settled_pass(&app).await;
    let (state, _, reason, _) = push_state(&app.pool, &order_id).await;
    assert_eq!(state, "quarantined");
    assert_eq!(reason.as_deref(), Some("unmapped_variant"));
    assert_eq!(store.pushes(), 0);
    let (_, alerts) = api(
        &app,
        "GET",
        "/v1/connectors/alerts?unresolved=true",
        Some(&seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(alerts["alerts"].as_array().expect("alerts").len(), 1);
    assert!(alerts["alerts"][0]["detail"]
        .as_str()
        .expect("detail")
        .contains("socks_01"));

    // Mapping the other line and retrying pushes the whole order.
    let (status, _) = api(
        &app,
        "PUT",
        &format!("/v1/connectors/{connection}/mappings"),
        Some(&seller.token),
        &json!({ "mappings": [
            { "listing_id": "boots_01", "provider_product_id": "prod-1", "provider_variant_id": "var-1" },
            { "listing_id": "socks_01", "provider_product_id": "prod-2", "provider_variant_id": "var-2" },
        ] }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    api(
        &app,
        "POST",
        &format!("/v1/connectors/{connection}/pushes/{order_id}/retry"),
        Some(&seller.token),
        &json!(null),
    )
    .await;
    settled_pass(&app).await;
    assert_eq!(push_state(&app.pool, &order_id).await.0, "created");
    let pushed = store
        .last_order_push
        .lock()
        .expect("lock")
        .clone()
        .expect("push");
    assert_eq!(pushed.lines.len(), 2);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn rejected_credentials_close_the_push_and_flag_the_connection(pool: PgPool) {
    let s = scenario(pool).await;
    s.store.script(PushScript::Unauthorized);
    s.pass().await;
    let (state, _, reason, _) = s.push().await;
    assert_eq!(state, "quarantined");
    assert_eq!(reason.as_deref(), Some("credentials_rejected"));
    let (_, list) = api(
        &s.app,
        "GET",
        "/v1/connectors",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(list["connections"][0]["status"], "error");
    assert_eq!(
        list["connections"][0]["last_error"]["message"],
        "credentials_rejected"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn too_many_failed_attempts_quarantine_the_push(pool: PgPool) {
    let s = scenario(pool).await;
    for _ in 0..5 {
        s.store.script(PushScript::UnknownWithoutCreate);
    }
    for _ in 0..8 {
        s.pass().await;
        s.after(700);
    }
    let (state, _, reason, attempts) = s.push().await;
    assert_eq!(state, "quarantined");
    assert_eq!(reason.as_deref(), Some("max_attempts_exceeded"));
    assert_eq!(attempts, 5);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_order_cancelled_before_the_push_is_set_aside_without_an_alert(pool: PgPool) {
    let s = scenario(pool).await;
    let order_id = s.order.order_id.as_str();
    let (status, body) = execute(
        &s.app,
        &s.buyer.token,
        &order_command(
            "order.cancel_request",
            order_id,
            2,
            json!({ "reason": "changed my mind" }),
            1_401,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = execute(
        &s.app,
        &s.seller.token,
        &order_command("order.cancel_approve", order_id, 3, json!({}), 1_402),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    s.pass().await;
    let (state, _, reason, _) = s.push().await;
    assert_eq!(state, "quarantined");
    assert_eq!(reason.as_deref(), Some("order_cancelled_before_push"));
    assert_eq!(s.store.pushes(), 0);
    assert_eq!(
        common::count(&s.app.pool, "SELECT COUNT(*) FROM connector_alerts").await,
        0
    );
    let (_, pushes) = api(
        &s.app,
        "GET",
        &format!("/v1/connectors/{}/pushes?state=quarantined", s.connection),
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(pushes["pushes"][0]["quarantine_severity"], "info");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_cancel_after_the_push_is_mirrored_once_and_never_refunds(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    let order_id = s.order.order_id.as_str();
    execute(
        &s.app,
        &s.buyer.token,
        &order_command(
            "order.cancel_request",
            order_id,
            2,
            json!({ "reason": "changed my mind" }),
            1_401,
        ),
    )
    .await;
    let (status, body) = execute(
        &s.app,
        &s.seller.token,
        &order_command("order.cancel_approve", order_id, 3, json!({}), 1_402),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    s.store.cancel_unknown_once.store(true, Ordering::SeqCst);
    s.pass().await;
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 1);
    assert!(
        !s.store.remote_orders()[0].cancelled,
        "the first attempt timed out"
    );
    s.after(11);
    s.pass().await;
    s.after(700);
    s.pass().await;
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 2);
    let remote = &s.store.remote_orders()[0];
    assert!(remote.cancelled);
    assert!(
        remote.refunds.is_empty(),
        "a cancel never records a store refund"
    );
    let action_state: String =
        sqlx::query_scalar("SELECT state FROM connector_order_actions WHERE kind = 'cancel'")
            .fetch_one(&s.app.pool)
            .await
            .expect("cancel action");
    assert_eq!(action_state, "done");

    sqlx::query("UPDATE connector_event_cursor SET sequence = 0 WHERE name = 'events'")
        .execute(&s.app.pool)
        .await
        .expect("rewind");
    s.after(700);
    s.pass().await;
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        common::count(&s.app.pool, "SELECT COUNT(*) FROM connector_order_actions").await,
        1
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_pubky_refund_is_mirrored_to_the_store_once(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    let order_id = s.order.order_id.as_str();
    for (seller, kind, revision, payload, number) in [
        (
            true,
            "fulfillment.ship",
            2,
            json!({ "carrier": "Sandbox Post", "tracking_number": "T-1" }),
            1_210,
        ),
        (false, "fulfillment.confirm_delivery", 3, json!({}), 1_211),
        (
            false,
            "return.request",
            4,
            json!({ "reason": "wrong size", "requested_amount_minor": s.order.total_minor }),
            1_212,
        ),
        (true, "return.approve", 5, json!({}), 1_213),
        (true, "return.receive", 6, json!({}), 1_214),
        (
            true,
            "refund.record_external",
            7,
            json!({ "amount_minor": s.order.total_minor, "transaction_id": "bitcoin-tx-1" }),
            1_215,
        ),
    ] {
        let token = if seller {
            &s.seller.token
        } else {
            &s.buyer.token
        };
        let (status, body) = execute(
            &s.app,
            token,
            &order_command(kind, order_id, revision, payload, number),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{kind}: {body}");
    }
    s.pass().await;
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 1);
    let refund = s
        .store
        .last_refund
        .lock()
        .expect("refund lock")
        .clone()
        .expect("a refund was recorded");
    assert_eq!(refund.amount_minor, s.order.total_minor);
    assert_eq!(refund.transaction_id.as_deref(), Some("bitcoin-tx-1"));
    assert!(refund.full);
    assert_eq!(refund.pubky_order_id.to_string(), s.order.order_id);

    sqlx::query("UPDATE connector_event_cursor SET sequence = 0 WHERE name = 'events'")
        .execute(&s.app.pool)
        .await
        .expect("rewind");
    s.after(700);
    s.pass().await;
    assert_eq!(
        s.store.refund_calls.load(Ordering::SeqCst),
        1,
        "the refund id is the event id, so a replay makes no second action"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_order_paid_before_the_connection_existed_is_not_pushed(pool: PgPool) {
    let (app, store) = connector_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_paid_order(&app, &seller, &buyer).await;
    app.clock.advance_seconds(60);
    let connection = connect_shop(&app, &seller, SHOP).await;
    map_listing(&app, &seller, connection, "boots_01", "prod-1", "var-1").await;
    settled_pass(&app).await;
    assert_eq!(
        common::count(&app.pool, "SELECT COUNT(*) FROM connector_order_push").await,
        0,
        "{}",
        order.order_id
    );
    assert_eq!(store.pushes(), 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_cursor_never_skips_an_event_whose_transaction_is_still_open(pool: PgPool) {
    let (app, _store) = connector_app(pool).await;
    let now = app.clock.now();
    let insert = "INSERT INTO events (id, command_id, aggregate_id, revision, actor_pubky, kind, occurred_at) \
                  VALUES ($1, $2, $3, 1, 'actor', 'test.noop', $4)";

    let mut slow = app.pool.begin().await.expect("slow tx");
    sqlx::query(insert)
        .bind(Uuid::new_v4())
        .bind(Uuid::new_v4())
        .bind("noop:a")
        .bind(now)
        .execute(&mut *slow)
        .await
        .expect("slow insert");
    sqlx::query(insert)
        .bind(Uuid::new_v4())
        .bind(Uuid::new_v4())
        .bind("noop:b")
        .bind(now)
        .execute(&app.pool)
        .await
        .expect("fast insert");
    let committed_first: i64 =
        sqlx::query_scalar("SELECT sequence FROM events WHERE aggregate_id = 'noop:b'")
            .fetch_one(&app.pool)
            .await
            .expect("fast sequence");

    let blocked = outbox::consume_batch(&app.pool, now).await.expect("batch");
    assert_eq!(
        blocked.scanned, 0,
        "nothing is final past the open transaction"
    );
    let cursor: i64 =
        sqlx::query_scalar("SELECT sequence FROM connector_event_cursor WHERE name = 'events'")
            .fetch_one(&app.pool)
            .await
            .expect("cursor");
    assert!(cursor < committed_first - 1);

    slow.commit().await.expect("slow commit");
    let caught_up = outbox::consume_batch(&app.pool, now).await.expect("batch");
    assert_eq!(caught_up.scanned, 2);
    assert_eq!(caught_up.cursor, committed_first);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn two_consumers_do_not_read_the_feed_at_once(pool: PgPool) {
    let (app, _store) = connector_app(pool).await;
    let mut holder = app.pool.begin().await.expect("holder");
    sqlx::query("SELECT sequence FROM connector_event_cursor WHERE name = 'events' FOR UPDATE")
        .execute(&mut *holder)
        .await
        .expect("hold cursor");
    let other = outbox::consume_batch(&app.pool, app.clock.now())
        .await
        .expect("batch");
    assert!(other.busy);
    holder.rollback().await.expect("release");
    let free = outbox::consume_batch(&app.pool, app.clock.now())
        .await
        .expect("batch");
    assert!(!free.busy);
}

// === A quarantined push and the mirrors queued behind it =====================

async fn cancel_order(s: &Scenario) {
    let order_id = s.order.order_id.as_str();
    for (token, kind, revision, payload, number) in [
        (
            &s.buyer.token,
            "order.cancel_request",
            2,
            json!({ "reason": "changed my mind" }),
            1_401,
        ),
        (&s.seller.token, "order.cancel_approve", 3, json!({}), 1_402),
    ] {
        let (status, body) = execute(
            &s.app,
            token,
            &order_command(kind, order_id, revision, payload, number),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{kind}: {body}");
    }
}

/// The seller records an external refund of the whole order, through the
/// return flow.
async fn refund_order(s: &Scenario) {
    refund_order_of(s, s.order.total_minor).await;
}

/// The seller records an external refund of `amount_minor`, through the
/// return flow.
async fn refund_order_of(s: &Scenario, amount_minor: i64) {
    refund_order_with(
        s,
        json!({ "amount_minor": amount_minor, "transaction_id": "bitcoin-tx-1" }),
    )
    .await;
}

/// The seller records an external refund of `sats`, named as sats, through
/// the return flow.
async fn refund_order_in_sats(s: &Scenario, sats: i64) {
    refund_order_with(
        s,
        json!({ "amount_minor": sats, "transaction_id": "bitcoin-tx-1", "amount_unit": "sat" }),
    )
    .await;
}

async fn refund_order_with(s: &Scenario, refund: Value) {
    let order_id = s.order.order_id.as_str();
    for (seller, kind, revision, payload, number) in [
        (
            true,
            "fulfillment.ship",
            2,
            json!({ "carrier": "Sandbox Post", "tracking_number": "T-1" }),
            1_210,
        ),
        (false, "fulfillment.confirm_delivery", 3, json!({}), 1_211),
        (
            false,
            "return.request",
            4,
            json!({ "reason": "wrong size", "requested_amount_minor": s.order.total_minor }),
            1_212,
        ),
        (true, "return.approve", 5, json!({}), 1_213),
        (true, "return.receive", 6, json!({}), 1_214),
        (true, "refund.record_external", 7, refund, 1_215),
    ] {
        let token = if seller {
            &s.seller.token
        } else {
            &s.buyer.token
        };
        let (status, body) = execute(
            &s.app,
            token,
            &order_command(kind, order_id, revision, payload, number),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{kind}: {body}");
    }
}

async fn actions(s: &Scenario) -> Vec<(String, String, Option<String>)> {
    sqlx::query_as(
        "SELECT kind, state, quarantine_reason FROM connector_order_actions \
         ORDER BY kind, action_key",
    )
    .fetch_all(&s.app.pool)
    .await
    .expect("actions")
}

fn parked(kind: &str) -> (String, String, Option<String>) {
    (
        kind.to_string(),
        "quarantined".to_string(),
        Some("push_quarantined".to_string()),
    )
}

fn waiting(kind: &str) -> (String, String, Option<String>) {
    (kind.to_string(), "pending".to_string(), None)
}

/// The store rejects the push while it is in flight, so the push ends
/// quarantined. `meanwhile` runs between the push being claimed and the
/// store's answer, with the push `sending`.
async fn reject_a_push_in_flight<F, Fut>(s: &Scenario, meanwhile: F)
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    settled_consume(&s.app).await;
    s.store.script(PushScript::Rejected("validation"));
    let gate = s.store.open_gate();
    let task = {
        let state = s.app.state.clone();
        tokio::spawn(async move { worker::drive_pushes(&state, 5).await.expect("worker") })
    };
    gate.entered.notified().await;
    assert_eq!(s.push().await.0, "sending");
    meanwhile().await;
    gate.release.notify_one();
    assert_eq!(task.await.expect("worker task"), 1);
    let (state, _, reason, _) = s.push().await;
    assert_eq!(state, "quarantined");
    assert_eq!(reason.as_deref(), Some("validation"));
}

async fn quarantine_a_push(s: &Scenario) {
    s.store.script(PushScript::Rejected("validation"));
    s.pass().await;
    let (state, _, reason, _) = s.push().await;
    assert_eq!(state, "quarantined");
    assert_eq!(reason.as_deref(), Some("validation"));
}

/// The seller's retry. The earlier attempt in truth reached the store, so
/// the lookup before the push finds the order.
async fn retry_after_the_store_took_the_order(s: &Scenario) -> serde_json::Value {
    s.store
        .plant_order(s.order.order_id.parse().expect("order id"), "ext-planted");
    let (status, queued) = api(
        &s.app,
        "POST",
        &format!(
            "/v1/connectors/{}/pushes/{}/retry",
            s.connection, s.order.order_id
        ),
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
    queued
}

async fn pushes_view(s: &Scenario) -> serde_json::Value {
    let (status, pushes) = api(
        &s.app,
        "GET",
        &format!("/v1/connectors/{}/pushes", s.connection),
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    pushes
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_cancel_queued_while_the_push_is_in_flight_is_parked_by_its_quarantine_and_runs_after_a_retry(
    pool: PgPool,
) {
    let s = scenario(pool).await;
    reject_a_push_in_flight(&s, || async {
        cancel_order(&s).await;
        settled_consume(&s.app).await;
        assert_eq!(actions(&s).await, vec![waiting("cancel")]);
    })
    .await;

    assert_eq!(
        actions(&s).await,
        vec![parked("cancel")],
        "the cancel does not stay queued behind a push that can no longer create"
    );
    let view = pushes_view(&s).await;
    assert_eq!(view["pushes"][0]["actions"][0]["state"], "quarantined");
    assert_eq!(
        view["pushes"][0]["actions"][0]["quarantine_reason"],
        "push_quarantined"
    );
    assert_eq!(
        worker::drive_actions(&s.app.state, 5).await.expect("drive"),
        0
    );
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 0);

    let queued = retry_after_the_store_took_the_order(&s).await;
    assert_eq!(queued["push"]["actions"][0]["state"], "pending");
    assert_eq!(actions(&s).await, vec![waiting("cancel")]);
    s.pass().await;
    let (state, external, _, _) = s.push().await;
    assert_eq!(
        (state.as_str(), external.as_deref()),
        ("created", Some("ext-planted"))
    );
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 1);
    assert!(s.store.remote_orders()[0].cancelled);
    assert_eq!(
        actions(&s).await,
        vec![("cancel".to_string(), "done".to_string(), None)]
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_recorded_while_the_push_is_in_flight_is_parked_by_its_quarantine_and_runs_after_a_retry(
    pool: PgPool,
) {
    let s = scenario(pool).await;
    reject_a_push_in_flight(&s, || async {
        refund_order(&s).await;
        settled_consume(&s.app).await;
        assert_eq!(actions(&s).await, vec![waiting("refund")]);
    })
    .await;

    assert_eq!(actions(&s).await, vec![parked("refund")]);
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);

    retry_after_the_store_took_the_order(&s).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        actions(&s).await,
        vec![("refund".to_string(), "done".to_string(), None)]
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_cancel_recorded_on_a_quarantined_push_waits_for_the_retry(pool: PgPool) {
    let s = scenario(pool).await;
    quarantine_a_push(&s).await;
    cancel_order(&s).await;
    s.pass().await;
    assert_eq!(actions(&s).await, vec![parked("cancel")]);
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 0);

    retry_after_the_store_took_the_order(&s).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 1);
    assert!(s.store.remote_orders()[0].cancelled);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_recorded_on_a_quarantined_push_waits_for_the_retry(pool: PgPool) {
    let s = scenario(pool).await;
    quarantine_a_push(&s).await;
    refund_order(&s).await;
    s.pass().await;
    assert_eq!(actions(&s).await, vec![parked("refund")]);
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);

    retry_after_the_store_took_the_order(&s).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_retry_that_finds_no_store_order_for_a_refunded_order_withholds_it_and_leaves_no_action(
    pool: PgPool,
) {
    let s = scenario(pool).await;
    quarantine_a_push(&s).await;
    refund_order(&s).await;
    s.pass().await;
    assert_eq!(actions(&s).await, vec![parked("refund")]);

    let (status, _) = api(
        &s.app,
        "POST",
        &format!(
            "/v1/connectors/{}/pushes/{}/retry",
            s.connection, s.order.order_id
        ),
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    s.pass().await;
    let (state, _, reason, _) = s.push().await;
    assert_eq!(state, "quarantined");
    assert_eq!(reason.as_deref(), Some("order_cancelled_before_push"));
    assert_eq!(
        actions(&s).await,
        Vec::<(String, String, Option<String>)>::new(),
        "no store order exists, so there is nothing to mirror"
    );
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        s.store.pushes(),
        1,
        "the refunded order is not pushed again"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_recorded_while_the_push_is_pending_never_leaves_an_action_behind(pool: PgPool) {
    let s = scenario(pool).await;
    settled_consume(&s.app).await;
    assert_eq!(s.push().await.0, "pending");
    refund_order(&s).await;
    settled_consume(&s.app).await;
    assert_eq!(
        actions(&s).await,
        vec![waiting("refund")],
        "a refund seen before the push starts is queued, not dropped"
    );

    s.pass().await;
    let (state, _, reason, _) = s.push().await;
    assert_eq!(state, "quarantined");
    assert_eq!(reason.as_deref(), Some("order_cancelled_before_push"));
    assert_eq!(
        actions(&s).await,
        Vec::<(String, String, Option<String>)>::new()
    );
    assert_eq!(s.store.pushes(), 0);
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        common::count(&s.app.pool, "SELECT COUNT(*) FROM connector_alerts").await,
        0
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_cancel_and_a_refund_recorded_before_the_push_start_leave_no_action(pool: PgPool) {
    let s = scenario(pool).await;
    settled_consume(&s.app).await;
    cancel_order(&s).await;
    let (status, body) = execute(
        &s.app,
        &s.seller.token,
        &order_command(
            "refund.record_external",
            &s.order.order_id,
            4,
            json!({ "amount_minor": s.order.total_minor, "transaction_id": "bitcoin-tx-2" }),
            1_403,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    s.pass().await;
    let (state, _, reason, _) = s.push().await;
    assert_eq!(state, "quarantined");
    assert_eq!(reason.as_deref(), Some("order_cancelled_before_push"));
    assert_eq!(
        actions(&s).await,
        Vec::<(String, String, Option<String>)>::new()
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_queued_on_a_pending_push_is_applied_once_the_push_creates_the_order(
    pool: PgPool,
) {
    let s = scenario(pool).await;
    settled_consume(&s.app).await;
    assert_eq!(s.push().await.0, "pending");
    let order_id: Uuid = s.order.order_id.parse().expect("order id");
    let mut tx = s.app.pool.begin().await.expect("tx");
    assert!(ledger::has_mirrorable_push(&mut tx, order_id)
        .await
        .expect("mirrorable"));
    ledger::on_refund_recorded(
        &mut tx,
        s.app.clock.now(),
        order_id,
        "refund-1",
        &json!({
            "amount_minor": 1_000,
            "transaction_id": "bitcoin-tx-9",
            "order_total_minor": s.order.total_minor,
            "order_currency": "USD",
            "order_exponent": 2,
            "full": false,
        }),
        Uuid::new_v4(),
    )
    .await
    .expect("queue the refund");
    tx.commit().await.expect("commit");
    assert_eq!(actions(&s).await, vec![waiting("refund")]);
    assert_eq!(
        worker::drive_actions(&s.app.state, 5).await.expect("drive"),
        0,
        "the refund waits for the store order"
    );

    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 1);
    let refund = s
        .store
        .last_refund
        .lock()
        .expect("refund lock")
        .clone()
        .expect("a refund was recorded");
    assert_eq!(refund.amount_minor, 1_000);
    assert_eq!(refund.transaction_id.as_deref(), Some("bitcoin-tx-9"));
    assert!(!refund.full);
    assert_eq!(
        actions(&s).await,
        vec![("refund".to_string(), "done".to_string(), None)]
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_cancel_of_a_pending_push_drops_the_mirror_already_queued_for_it(pool: PgPool) {
    let s = scenario(pool).await;
    settled_consume(&s.app).await;
    let order_id: Uuid = s.order.order_id.parse().expect("order id");
    let now = s.app.clock.now();
    let mut tx = s.app.pool.begin().await.expect("tx");
    ledger::on_refund_recorded(
        &mut tx,
        now,
        order_id,
        "refund-1",
        &json!({ "amount_minor": 1_000 }),
        Uuid::new_v4(),
    )
    .await
    .expect("queue the refund");
    ledger::on_order_cancelled(&mut tx, now, order_id, "cancelled", Uuid::new_v4())
        .await
        .expect("cancel");
    tx.commit().await.expect("commit");
    let (state, _, reason, _) = s.push().await;
    assert_eq!(state, "quarantined");
    assert_eq!(reason.as_deref(), Some("order_cancelled_before_push"));
    assert_eq!(
        actions(&s).await,
        Vec::<(String, String, Option<String>)>::new(),
        "a push set aside for good leaves no queued mirror"
    );
}

// === Events racing a retry or a quarantine of the push they mirror onto ======
//
// Two transactions are held in the interleaving that used to lose or strand a
// mirror: one reads the push as it was, the other is changing it. The
// handlers lock the push rows they read, so the later transaction waits for
// the earlier one and then sees what it did.

#[derive(Clone, Copy)]
enum Mirror {
    Cancel,
    Refund,
}

impl Mirror {
    fn kind(self) -> &'static str {
        match self {
            Mirror::Cancel => "cancel",
            Mirror::Refund => "refund",
        }
    }

    fn other(self) -> Mirror {
        match self {
            Mirror::Cancel => Mirror::Refund,
            Mirror::Refund => Mirror::Cancel,
        }
    }

    /// The Pubky event itself, through the command path, not yet consumed.
    async fn happens(self, s: &Scenario) {
        match self {
            Mirror::Cancel => cancel_order(s).await,
            Mirror::Refund => refund_order(s).await,
        }
    }

    /// The event consumer's handler, in a transaction the caller holds open.
    async fn queue_in(self, s: &Scenario, tx: &mut sqlx::Transaction<'_, sqlx::Postgres>) {
        let order_id: Uuid = s.order.order_id.parse().expect("order id");
        let now = s.app.clock.now();
        match self {
            Mirror::Cancel => {
                ledger::on_order_cancelled(tx, now, order_id, "cancelled", Uuid::new_v4())
                    .await
                    .expect("cancel handler")
            }
            Mirror::Refund => ledger::on_refund_recorded(
                tx,
                now,
                order_id,
                &Uuid::new_v4().to_string(),
                &json!({
                    "amount_minor": 1_000,
                    "order_currency": "USD",
                    "order_total_minor": s.order.total_minor,
                    "order_exponent": 2,
                }),
                Uuid::new_v4(),
            )
            .await
            .expect("refund handler"),
        }
    }

    async fn queue(self, s: &Scenario) {
        let mut tx = s.app.pool.begin().await.expect("tx");
        self.queue_in(s, &mut tx).await;
        tx.commit().await.expect("commit");
    }
}

async fn waiting_backends(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_stat_activity \
         WHERE datname = current_database() AND wait_event_type = 'Lock'",
    )
    .fetch_one(pool)
    .await
    .expect("waiting backends")
}

async fn wait_for_waiters(pool: &PgPool, count: i64) {
    for _ in 0..200 {
        if waiting_backends(pool).await >= count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("expected {count} backends waiting on a lock");
}

/// Holds the row lock of a mirror, so a statement that updates it waits.
async fn hold_the_mirror(pool: &PgPool, kind: &str) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut tx = pool.begin().await.expect("tx");
    sqlx::query("SELECT id FROM connector_order_actions WHERE kind = $1 FOR UPDATE")
        .bind(kind)
        .fetch_one(&mut *tx)
        .await
        .expect("lock the mirror");
    tx
}

/// Gives the task a chance to finish. A task that does not finish in this
/// time is waiting on a lock.
async fn finishes_unaided<T>(task: &mut tokio::task::JoinHandle<T>) -> bool {
    tokio::time::timeout(Duration::from_millis(1_500), task)
        .await
        .is_ok()
}

fn retry_task(s: &Scenario) -> tokio::task::JoinHandle<()> {
    let pool = s.app.pool.clone();
    let connection = s.connection;
    let order_id: Uuid = s.order.order_id.parse().expect("order id");
    let now = s.app.clock.now();
    tokio::spawn(async move {
        let outcome = ledger::retry_push(&pool, connection, order_id, now)
            .await
            .expect("retry");
        assert!(matches!(outcome, ledger::RetryOutcome::Queued(_)));
    })
}

/// The retry has run, and every mirror was queued behind the push waiting for
/// it: the push resolves to `created` and each mirror reaches the store.
async fn both_mirrors_run_after_the_retry(s: &Scenario) {
    assert_eq!(s.push().await.0, "sending");
    assert_eq!(
        actions(s).await,
        vec![waiting("cancel"), waiting("refund")],
        "no mirror is parked behind a push that is on its way to created"
    );
    s.store
        .plant_order(s.order.order_id.parse().expect("order id"), "ext-planted");
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 1);
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        actions(s).await,
        vec![
            ("cancel".to_string(), "done".to_string(), None),
            ("refund".to_string(), "done".to_string(), None)
        ]
    );
}

/// A retry holding the push, stalled on another mirror, while the event is
/// consumed.
async fn a_retry_under_way_when_the_event_is_consumed(pool: PgPool, event: Mirror) {
    let s = scenario(pool).await;
    quarantine_a_push(&s).await;
    event.other().queue(&s).await;
    assert_eq!(actions(&s).await, vec![parked(event.other().kind())]);
    event.happens(&s).await;

    let anchor = hold_the_mirror(&s.app.pool, event.other().kind()).await;
    let retry = retry_task(&s);
    wait_for_waiters(&s.app.pool, 1).await;
    let mut consume = {
        let state = s.app.state.clone();
        tokio::spawn(async move { worker::consume_events(&state).await.expect("consume") })
    };
    if !finishes_unaided(&mut consume).await {
        wait_for_waiters(&s.app.pool, 2).await;
    }
    anchor.commit().await.expect("release");
    retry.await.expect("retry task");
    consume.await.expect("consume task");
    both_mirrors_run_after_the_retry(&s).await;
}

/// The event handler holding the push, uncommitted, when the retry arrives.
async fn an_event_under_way_when_the_retry_arrives(pool: PgPool, event: Mirror) {
    let s = scenario(pool).await;
    quarantine_a_push(&s).await;
    event.other().queue(&s).await;

    let mut tx = s.app.pool.begin().await.expect("tx");
    event.queue_in(&s, &mut tx).await;
    let mut retry = retry_task(&s);
    finishes_unaided(&mut retry).await;
    tx.commit().await.expect("commit");
    retry.await.expect("retry task");
    both_mirrors_run_after_the_retry(&s).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_cancel_consumed_while_a_retry_is_under_way_is_queued_behind_the_new_attempt(
    pool: PgPool,
) {
    a_retry_under_way_when_the_event_is_consumed(pool, Mirror::Cancel).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_consumed_while_a_retry_is_under_way_is_queued_behind_the_new_attempt(
    pool: PgPool,
) {
    a_retry_under_way_when_the_event_is_consumed(pool, Mirror::Refund).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_retry_that_arrives_while_a_cancel_is_being_queued_re_queues_it(pool: PgPool) {
    an_event_under_way_when_the_retry_arrives(pool, Mirror::Cancel).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_retry_that_arrives_while_a_refund_is_being_queued_re_queues_it(pool: PgPool) {
    an_event_under_way_when_the_retry_arrives(pool, Mirror::Refund).await;
}

fn both_parked() -> Vec<(String, String, Option<String>)> {
    vec![parked("cancel"), parked("refund")]
}

/// The claimed push, with a pending refund queued behind it.
async fn a_push_in_flight_with_a_mirror(s: &Scenario) -> ledger::ClaimedPush {
    settled_consume(&s.app).await;
    let claim = ledger::claim_next_push(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(60),
        &["shopify".to_string()],
    )
    .await
    .expect("claim")
    .expect("a due push");
    Mirror::Refund.queue(s).await;
    assert_eq!(actions(s).await, vec![waiting("refund")]);
    claim
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_cancel_consumed_while_the_push_is_being_quarantined_is_parked_with_the_rest(
    pool: PgPool,
) {
    let s = scenario(pool).await;
    let claim = a_push_in_flight_with_a_mirror(&s).await;
    cancel_order(&s).await;

    let anchor = hold_the_mirror(&s.app.pool, "refund").await;
    let quarantining = {
        let pool = s.app.pool.clone();
        let row = claim.row.clone();
        let now = s.app.clock.now();
        tokio::spawn(async move {
            let connection = marketplace_service::connectors::store::get(&pool, row.connection_id)
                .await
                .expect("connection read")
                .expect("connection");
            ledger::quarantine_push(&pool, &row, &connection, "validation", "refused", now)
                .await
                .expect("quarantine")
        })
    };
    wait_for_waiters(&s.app.pool, 1).await;
    let mut consume = {
        let state = s.app.state.clone();
        tokio::spawn(async move { worker::consume_events(&state).await.expect("consume") })
    };
    if !finishes_unaided(&mut consume).await {
        wait_for_waiters(&s.app.pool, 2).await;
    }
    anchor.commit().await.expect("release");
    assert!(quarantining.await.expect("quarantine task"));
    consume.await.expect("consume task");

    assert_eq!(s.push().await.0, "quarantined");
    assert_eq!(
        actions(&s).await,
        both_parked(),
        "no mirror is left pending behind a quarantined push"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_quarantine_that_arrives_while_a_cancel_is_being_queued_parks_it(pool: PgPool) {
    let s = scenario(pool).await;
    let claim = a_push_in_flight_with_a_mirror(&s).await;

    let mut tx = s.app.pool.begin().await.expect("tx");
    Mirror::Cancel.queue_in(&s, &mut tx).await;
    let mut quarantining = {
        let pool = s.app.pool.clone();
        let row = claim.row.clone();
        let now = s.app.clock.now();
        tokio::spawn(async move {
            let connection = marketplace_service::connectors::store::get(&pool, row.connection_id)
                .await
                .expect("connection read")
                .expect("connection");
            ledger::quarantine_push(&pool, &row, &connection, "validation", "refused", now)
                .await
                .expect("quarantine")
        })
    };
    finishes_unaided(&mut quarantining).await;
    tx.commit().await.expect("commit");
    assert!(quarantining.await.expect("quarantine task"));

    assert_eq!(s.push().await.0, "quarantined");
    assert_eq!(actions(&s).await, both_parked());
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_reversed_before_its_event_is_consumed_mirrors_nothing(pool: PgPool) {
    let s = scenario(pool).await;
    settled_consume(&s.app).await;
    assert_eq!(s.push().await.0, "pending");
    refund_order(&s).await;
    sqlx::query(
        "UPDATE orders SET state = 'return_received', external_refund = NULL \
         WHERE id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .execute(&s.app.pool)
    .await
    .expect("the refund is reversed and the order reopened");

    s.pass().await;
    assert_eq!(
        actions(&s).await,
        Vec::<(String, String, Option<String>)>::new(),
        "a refund the order no longer holds has nothing to mirror"
    );
    assert_eq!(s.push().await.0, "created", "the reopened order is pushed");
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);
}

// === A refund reversed and recorded again ====================================

/// What a cancelled reversal leaves on the order, and the event it emits: the
/// order holds no refund and is open again. The revision moves on as it does
/// for any order change.
async fn reverse_the_refund(s: &Scenario) -> i64 {
    let revision: i64 = sqlx::query_scalar(
        "UPDATE orders SET state = 'return_received', external_refund = NULL, \
         revision = revision + 1 WHERE id = $1::uuid RETURNING revision",
    )
    .bind(&s.order.order_id)
    .fetch_one(&s.app.pool)
    .await
    .expect("reverse the refund");
    sqlx::query(
        "INSERT INTO events (id, command_id, aggregate_id, revision, actor_pubky, kind, \
         occurred_at) VALUES ($1, $2, $3, $4, 'paypal', 'refund.reversal_cancelled', $5)",
    )
    .bind(Uuid::new_v4())
    .bind(Uuid::new_v4())
    .bind(format!("order:{}", s.order.order_id))
    .bind(revision)
    .bind(s.app.clock.now())
    .execute(&s.app.pool)
    .await
    .expect("reversal event");
    revision
}

async fn record_the_refund_again(s: &Scenario, revision: i64, amount_minor: i64, txn: &str) {
    let (status, body) = execute(
        &s.app,
        &s.seller.token,
        &order_command(
            "refund.record_external",
            &s.order.order_id,
            revision,
            json!({ "amount_minor": amount_minor, "transaction_id": txn }),
            1_216,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

fn refund_amounts(s: &Scenario) -> Vec<i64> {
    s.store
        .refund_amounts
        .lock()
        .expect("refund amounts")
        .clone()
}

async fn refund_actions(s: &Scenario) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT state, action_key FROM connector_order_actions WHERE kind = 'refund' \
         ORDER BY created_at, id",
    )
    .fetch_all(&s.app.pool)
    .await
    .expect("refund actions")
}

async fn reversal_alerts(pool: &PgPool) -> i64 {
    common::count(
        pool,
        "SELECT COUNT(*) FROM connector_alerts WHERE dedupe_key LIKE 'refund_reversed|%'",
    )
    .await
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_recorded_again_after_a_reversal_reaches_the_store_once_with_its_own_amount(
    pool: PgPool,
) {
    let s = scenario(pool).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    refund_order(&s).await;
    let revision = reverse_the_refund(&s).await;
    let second = s.order.total_minor / 2;
    record_the_refund_again(&s, revision, second, "bitcoin-tx-2").await;

    s.pass().await;
    assert_eq!(
        refund_amounts(&s),
        vec![second],
        "the store gets the second amount, once"
    );
    let actions = refund_actions(&s).await;
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].0, "done");
    assert_eq!(reversal_alerts(&s.app.pool).await, 0);

    sqlx::query("UPDATE connector_event_cursor SET sequence = 0 WHERE name = 'events'")
        .execute(&s.app.pool)
        .await
        .expect("rewind");
    s.after(700);
    s.pass().await;
    assert_eq!(refund_amounts(&s), vec![second], "a replay adds none");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_already_mirrored_when_it_is_reversed_is_flagged_and_a_smaller_new_one_adds_nothing(
    pool: PgPool,
) {
    let s = scenario(pool).await;
    s.pass().await;
    refund_order(&s).await;
    s.pass().await;
    assert_eq!(refund_amounts(&s), vec![s.order.total_minor]);

    let revision = reverse_the_refund(&s).await;
    s.pass().await;
    assert_eq!(reversal_alerts(&s.app.pool).await, 1);
    let second = s.order.total_minor / 2;
    record_the_refund_again(&s, revision, second, "bitcoin-tx-2").await;
    s.pass().await;
    assert_eq!(
        refund_amounts(&s),
        vec![s.order.total_minor],
        "the store already shows the first refund, which is the larger: the second adds nothing"
    );
    assert_eq!(reversal_alerts(&s.app.pool).await, 1);
    let (_, alerts) = api(
        &s.app,
        "GET",
        "/v1/connectors/alerts?unresolved=true",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(alerts["alerts"][0]["kind"], "refund_reversed_after_mirror");
    assert_eq!(alerts["alerts"][0]["pubky_order_id"], s.order.order_id);
    assert!(alerts["alerts"][0]["detail"]
        .as_str()
        .expect("detail")
        .contains("reversed or reduced"));
    let states: Vec<String> = refund_actions(&s)
        .await
        .into_iter()
        .map(|(state, _)| state)
        .collect();
    assert_eq!(states, vec!["done", "done"]);

    s.pass().await;
    assert_eq!(
        reversal_alerts(&s.app.pool).await,
        1,
        "one alert per mirror"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_reversed_before_it_reached_the_store_is_dropped_without_an_alert(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    refund_order(&s).await;
    settled_consume(&s.app).await;
    assert_eq!(refund_actions(&s).await.len(), 1);

    reverse_the_refund(&s).await;
    settled_consume(&s.app).await;
    assert_eq!(refund_actions(&s).await.len(), 0);
    s.pass().await;
    assert!(refund_amounts(&s).is_empty());
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);
    assert_eq!(reversal_alerts(&s.app.pool).await, 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_retry_and_a_reversal_over_the_same_parked_mirrors_lock_them_in_one_order(pool: PgPool) {
    let s = scenario(pool).await;
    quarantine_a_push(&s).await;
    Mirror::Refund.queue(&s).await;
    Mirror::Refund.queue(&s).await;
    let ids: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM connector_order_actions ORDER BY id")
        .fetch_all(&s.app.pool)
        .await
        .expect("mirror ids");
    assert_eq!(ids.len(), 2);
    reverse_the_refund(&s).await;

    // Another transaction holds the mirror that sorts last. The retry takes
    // the first and waits for the last; the reversal then wants the first.
    // Were the two to take the pair in different orders, each would hold the
    // row the other waits for as soon as the last is released.
    let mut holder = s.app.pool.begin().await.expect("tx");
    sqlx::query("SELECT id FROM connector_order_actions WHERE id = $1 FOR UPDATE")
        .bind(ids[1])
        .fetch_one(&mut *holder)
        .await
        .expect("hold the last mirror");
    let retry = retry_task(&s);
    wait_for_waiters(&s.app.pool, 1).await;
    let consume = {
        let state = s.app.state.clone();
        tokio::spawn(async move { worker::consume_events(&state).await.expect("consume") })
    };
    wait_for_waiters(&s.app.pool, 2).await;
    holder.commit().await.expect("release");
    retry.await.expect("the retry is not a deadlock victim");
    consume
        .await
        .expect("the reversal is not a deadlock victim");

    assert_eq!(s.push().await.0, "sending");
    assert_eq!(
        actions(&s).await,
        Vec::<(String, String, Option<String>)>::new(),
        "the reversal drops the mirrors the retry had re-queued"
    );
}

// === The refund model: unit, difference, full ===============================

fn refund_payload(s: &Scenario, amount_minor: i64) -> serde_json::Value {
    json!({
        "amount_minor": amount_minor,
        "transaction_id": "bitcoin-tx-9",
        "order_total_minor": s.order.total_minor,
        "order_currency": "USD",
        "order_exponent": 2,
        "full": amount_minor >= s.order.total_minor,
    })
}

async fn queue_refund(s: &Scenario, key: &str, amount_minor: i64) {
    let mut tx = s.app.pool.begin().await.expect("tx");
    ledger::on_refund_recorded(
        &mut tx,
        s.app.clock.now(),
        s.order.order_id.parse().expect("order id"),
        key,
        &refund_payload(s, amount_minor),
        Uuid::new_v4(),
    )
    .await
    .expect("queue the refund");
    tx.commit().await.expect("commit");
}

fn last_refund(s: &Scenario) -> marketplace_service::connectors::provider::RefundRecord {
    s.store
        .last_refund
        .lock()
        .expect("refund lock")
        .clone()
        .expect("a refund was recorded")
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_partial_refund_is_recorded_in_the_order_currency_and_is_not_full(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    let half = s.order.total_minor / 2;
    refund_order_of(&s, half).await;
    s.pass().await;
    let refund = last_refund(&s);
    assert_eq!(refund.amount_minor, half);
    assert_eq!(refund.recorded_total_minor, half);
    assert_eq!(refund.order_total_minor, s.order.total_minor);
    assert_eq!(refund.order_currency, "USD");
    assert!(!refund.full, "half of the order is not a full refund");
    assert_eq!(refund.basis, None);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_of_the_whole_order_is_full(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    refund_order(&s).await;
    s.pass().await;
    let refund = last_refund(&s);
    assert_eq!(refund.amount_minor, s.order.total_minor);
    assert!(refund.full);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_later_larger_refund_mirrors_only_the_difference(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    queue_refund(&s, "refund-a", 3_000).await;
    s.pass().await;
    assert_eq!(
        s.store.refund_amounts.lock().expect("amounts").clone(),
        vec![3_000]
    );

    queue_refund(&s, "refund-b", 8_000).await;
    s.pass().await;
    assert_eq!(
        s.store.refund_amounts.lock().expect("amounts").clone(),
        vec![3_000, 5_000],
        "the store is told the 5,000 still to mirror, not the 8,000 total"
    );
    let refund = last_refund(&s);
    assert_eq!(refund.recorded_total_minor, 8_000);

    queue_refund(&s, "refund-c", 8_000).await;
    queue_refund(&s, "refund-d", 6_000).await;
    s.pass().await;
    assert_eq!(
        s.store.refund_amounts.lock().expect("amounts").len(),
        2,
        "a repeat, or a smaller total, adds nothing"
    );
    assert!(actions(&s)
        .await
        .iter()
        .all(|(_, state, _)| state == "done"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_the_merchant_already_made_in_the_store_counts(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    s.store.refund_in_store("ext-1", 2_000);
    queue_refund(&s, "refund-a", 5_000).await;
    s.pass().await;
    assert_eq!(
        s.store.refund_amounts.lock().expect("amounts").clone(),
        vec![3_000],
        "the store already shows 2,000 refunded"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_above_the_payment_is_quarantined_and_never_sent(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    queue_refund(&s, "refund-a", s.order.total_minor + 1).await;
    s.pass().await;
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        actions(&s).await,
        vec![(
            "refund".to_string(),
            "quarantined".to_string(),
            Some("refund_exceeds_payment".to_string())
        )]
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_store_order_in_another_currency_is_never_refunded_against(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    sqlx::query("UPDATE connector_order_push SET external_id = 'ext-other'")
        .execute(&s.app.pool)
        .await
        .expect("repoint");
    s.store.plant_order_paid(
        s.order.order_id.parse().expect("order id"),
        "ext-other",
        1_000_000,
        "CHF",
    );
    queue_refund(&s, "refund-a", 1_000).await;
    s.pass().await;
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        actions(&s).await,
        vec![(
            "refund".to_string(),
            "quarantined".to_string(),
            Some("currency_mismatch".to_string())
        )]
    );
}

/// Reprices the paid, unpushed order in EUR and records that it was paid with
/// USDT (`payment_amount_minor` USDT0 millionths for `cents` USD cents).
async fn paid_in_usdt0_for_a_eur_order(s: &Scenario, cents: Option<i64>) -> i64 {
    let payment_millionths = cents.unwrap_or(2 * s.order.total_minor) * 10_000;
    sqlx::query(
        "UPDATE orders SET currency = 'EUR', payment_method = 'usdt', payment_asset = 'USDT', \
         payment_network = 'arbitrum-one', payment_amount_minor = $2, payment_exponent = 6, \
         payment_quote_basis = 'usd-parity', paykit_total_sats = $2, \
         payment_finality = 'final', payment_finality_at = now(), \
         payment_finality_fence = payment_finality_fence + 1 WHERE id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .bind(payment_millionths)
    .execute(&s.app.pool)
    .await
    .expect("pay in USDT");
    if let Some(cents) = cents {
        sqlx::query(
            "UPDATE orders SET usd_conversion_pair = 'EURUSD', usd_conversion_source = 'blocktank', \
             usd_conversion_usd_rate = 100000, usd_conversion_currency_rate = 92000, \
             usd_conversion_fetched_at = now(), usd_conversion_cents = $2 WHERE id = $1::uuid",
        )
        .bind(&s.order.order_id)
        .bind(cents)
        .execute(&s.app.pool)
        .await
        .expect("record the conversion");
    }
    payment_millionths
}

/// What `refund.record_external` leaves on a USDT-paid non-USD order: the
/// refund in USDT0 units, the order refunded, and the event.
async fn record_a_usdt0_refund(s: &Scenario, millionths: i64) {
    let revision: i64 = sqlx::query_scalar(
        "UPDATE orders SET state = 'refunded_external', revision = revision + 1, \
         external_refund = jsonb_build_object('amount_minor', $2::bigint, \
             'transaction_id', '0x' || repeat('ab', 32), 'recorded_at', '2026-10-15T12:00:00.000Z') \
         WHERE id = $1::uuid RETURNING revision",
    )
    .bind(&s.order.order_id)
    .bind(millionths)
    .fetch_one(&s.app.pool)
    .await
    .expect("record the refund");
    sqlx::query(
        "INSERT INTO events (id, command_id, aggregate_id, revision, actor_pubky, kind, \
         occurred_at) VALUES ($1, $2, $3, $4, $5, 'refund.recorded_external', $6)",
    )
    .bind(Uuid::new_v4())
    .bind(Uuid::new_v4())
    .bind(format!("order:{}", s.order.order_id))
    .bind(revision)
    .bind(&s.seller.pubky)
    .bind(s.app.clock.now())
    .execute(&s.app.pool)
    .await
    .expect("refund event");
}

/// Records that the paid order's 137.00 USD were paid as `received` sats
/// through Paykit.
async fn paid_in_sats(s: &Scenario, received: i64) {
    sqlx::query(
        "UPDATE orders SET payment_method = 'paykit', paykit_total_sats = $2, \
         paykit_observed_sats = $2 WHERE id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .bind(received)
    .execute(&s.app.pool)
    .await
    .expect("pay in sats");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_sats_refund_of_a_usd_priced_order_is_mirrored_in_proportion_in_cents(pool: PgPool) {
    let s = scenario(pool).await;
    assert_eq!(s.order.total_minor, 13_700);
    paid_in_sats(&s, 51_637).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    // Half the sats received, recorded by the seller in sats.
    refund_order_in_sats(&s, 25_819).await;
    s.pass().await;
    let refund = last_refund(&s);
    assert_eq!(refund.amount_minor, 6_850, "half of 137.00 USD");
    assert_eq!(refund.recorded_total_minor, 6_850);
    assert_eq!(refund.order_currency, "USD");
    assert!(!refund.full);
    let basis = refund.basis.expect("the basis is recorded for the note");
    assert!(
        basis.contains("25819 of the 51637 sats received for 137.00 USD"),
        "{basis}"
    );
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_sats_refund_of_everything_received_is_the_whole_order(pool: PgPool) {
    let s = scenario(pool).await;
    paid_in_sats(&s, 51_637).await;
    s.pass().await;
    refund_order_in_sats(&s, 51_637).await;
    s.pass().await;
    let refund = last_refund(&s);
    assert_eq!(refund.amount_minor, s.order.total_minor);
    assert!(refund.full);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt0_refund_of_a_non_usd_order_is_converted_with_the_orders_own_conversion(
    pool: PgPool,
) {
    let s = scenario(pool).await;
    let total = s.order.total_minor;
    let payment = paid_in_usdt0_for_a_eur_order(&s, Some(2 * total)).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    assert_eq!(
        s.store.remote_orders()[0].currency,
        "EUR",
        "the store order is in the order currency"
    );

    // A quarter of the payment, in USDT0 millionths.
    record_a_usdt0_refund(&s, payment / 4).await;
    s.pass().await;
    let expected = (total + 2) / 4;
    let refund = last_refund(&s);
    assert_eq!(
        refund.amount_minor, expected,
        "a quarter of the order, rounded half up, in the order currency"
    );
    assert_eq!(refund.recorded_total_minor, expected);
    assert_eq!(refund.order_currency, "EUR");
    assert!(!refund.full);
    let basis = refund.basis.expect("the basis is recorded for the note");
    assert!(basis.contains("USDT0"), "{basis}");
    assert!(basis.contains("EURUSD"), "{basis}");
    assert!(basis.contains("rounded half up"), "{basis}");
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt0_refund_of_the_whole_payment_is_the_whole_order(pool: PgPool) {
    let s = scenario(pool).await;
    let total = s.order.total_minor;
    let payment = paid_in_usdt0_for_a_eur_order(&s, Some(2 * total)).await;
    s.pass().await;
    record_a_usdt0_refund(&s, payment).await;
    s.pass().await;
    let refund = last_refund(&s);
    assert_eq!(refund.amount_minor, total);
    assert!(refund.full);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt0_refund_with_no_recorded_conversion_is_quarantined_not_sent(pool: PgPool) {
    // The order records USDT terms but no conversion (its columns are NULL).
    let s = scenario(pool).await;
    let payment = paid_in_usdt0_for_a_eur_order(&s, None).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    record_a_usdt0_refund(&s, payment / 4).await;
    s.pass().await;
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        actions(&s).await,
        vec![(
            "refund".to_string(),
            "quarantined".to_string(),
            Some("refund_amount_unconvertible".to_string())
        )]
    );
    let (_, alerts) = api(
        &s.app,
        "GET",
        "/v1/connectors/alerts?unresolved=true",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(alerts["alerts"][0]["kind"], "action_quarantined");
    assert!(alerts["alerts"][0]["detail"]
        .as_str()
        .expect("detail")
        .contains("by hand"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_order_without_usdt_terms_is_unaffected_by_the_conversion_columns(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    let half = s.order.total_minor / 2;
    refund_order_of(&s, half).await;
    s.pass().await;
    let refund = last_refund(&s);
    assert_eq!(refund.amount_minor, half);
    assert_eq!(refund.basis, None);
}

// === One mirror at a time per store order ====================================

fn refunded_at_the_store(s: &Scenario) -> i64 {
    s.store.remote_orders()[0].refunded_minor
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn two_workers_and_two_refund_mirrors_of_one_order_make_one_store_refund(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    // Two records of the same 5,000 refund (a refund recorded again), and a
    // cancel that is not due yet.
    queue_refund(&s, "refund-a", 5_000).await;
    queue_refund(&s, "refund-b", 5_000).await;
    Mirror::Cancel.queue(&s).await;
    sqlx::query(
        "UPDATE connector_order_actions SET next_attempt_at = next_attempt_at + interval '1 hour' \
         WHERE kind = 'cancel'",
    )
    .execute(&s.app.pool)
    .await
    .expect("delay the cancel");

    // Worker A takes a refund mirror and the store is slow to answer.
    let gate = s.store.open_refund_gate();
    let worker_a = {
        let state = s.app.state.clone();
        tokio::spawn(async move { worker::drive_actions(&state, 1).await.expect("worker A") })
    };
    gate.entered.notified().await;
    assert_eq!(
        s.store.refund_calls.load(Ordering::SeqCst),
        1,
        "A is inside the store's refund call, which has not recorded anything yet"
    );
    assert_eq!(refunded_at_the_store(&s), 0);
    sqlx::query(
        "UPDATE connector_order_actions SET next_attempt_at = next_attempt_at - interval '2 hours' \
         WHERE kind = 'cancel'",
    )
    .execute(&s.app.pool)
    .await
    .expect("the cancel is due");

    // Worker B, another replica, finds the order busy: the other refund
    // mirror and the cancel both wait, so B neither reads the store's total
    // nor writes.
    let mut worker_b = {
        let state = s.app.state.clone();
        tokio::spawn(async move { worker::drive_actions(&state, 5).await.expect("worker B") })
    };
    let b_result = tokio::time::timeout(Duration::from_millis(1_500), &mut worker_b).await;
    // Let every store call finish, whether or not the code under test let B in.
    gate.release.notify_one();
    gate.release.notify_one();
    *s.store.refund_gate.lock().expect("gate") = None;
    assert_eq!(
        b_result
            .expect("worker B does not wait inside a store call for an order that is busy")
            .expect("worker B task"),
        0,
        "nothing of a busy order is claimed"
    );
    assert_eq!(worker_a.await.expect("worker A task"), 1);
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 1);
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 0);
    assert_eq!(refunded_at_the_store(&s), 5_000);

    // With A finished, B takes the rest: the second record finds the store
    // already shows 5,000 and records nothing; the cancel runs.
    assert_eq!(
        worker::drive_actions(&s.app.state, 5)
            .await
            .expect("worker B"),
        2
    );
    assert_eq!(
        s.store.refund_amounts.lock().expect("amounts").clone(),
        vec![5_000],
        "exactly one store refund, of the right amount"
    );
    assert_eq!(refunded_at_the_store(&s), 5_000);
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 1);
    assert!(actions(&s)
        .await
        .iter()
        .all(|(_, state, _)| state == "done"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_worker_that_died_mid_call_leaves_the_order_busy_until_its_lease_lapses(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    queue_refund(&s, "refund-a", 5_000).await;
    queue_refund(&s, "refund-b", 5_000).await;

    // A worker claims a mirror, its refund reaches the store, and the worker
    // dies before it hears back.
    let _lost = ledger::claim_next_action(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(60),
        &["shopify".to_string()],
    )
    .await
    .expect("claim")
    .expect("a due mirror");
    s.store.refund_in_store("ext-1", 5_000);

    assert_eq!(
        worker::drive_actions(&s.app.state, 5).await.expect("drive"),
        0,
        "while the lease holds, the order's other mirror waits"
    );

    // The lease lapses. The next claimant re-reads what the store shows, so
    // neither mirror writes the 5,000 again.
    s.after(61);
    assert_eq!(
        worker::drive_actions(&s.app.state, 5).await.expect("drive"),
        2
    );
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);
    assert_eq!(refunded_at_the_store(&s), 5_000);
    assert!(actions(&s)
        .await
        .iter()
        .all(|(_, state, _)| state == "done"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn mirrors_of_one_order_in_different_stores_run_side_by_side(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    queue_refund(&s, "refund-a", 5_000).await;
    // The same order also pushed to a second store, with its own created push.
    let woo = connect_woo_shop(&s.app, &s.seller, "woo.test-store.example").await;
    let order_id: Uuid = s.order.order_id.parse().expect("order id");
    sqlx::query(
        "INSERT INTO connector_order_push \
         (id, connection_id, seller_pubky, pubky_order_id, provider, state, external_id, \
          attempts, next_attempt_at, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, 'woocommerce', 'created', 'woo-1', 1, now(), now(), now())",
    )
    .bind(Uuid::new_v4())
    .bind(woo)
    .bind(&s.seller.pubky)
    .bind(order_id)
    .execute(&s.app.pool)
    .await
    .expect("a push to the second store");
    let mut tx = s.app.pool.begin().await.expect("tx");
    ledger::on_refund_recorded(
        &mut tx,
        s.app.clock.now(),
        order_id,
        "refund-a",
        &refund_payload(&s, 5_000),
        Uuid::new_v4(),
    )
    .await
    .expect("queue the refund");
    tx.commit().await.expect("commit");
    assert_eq!(actions(&s).await.len(), 2, "one mirror per store");

    let providers = ["shopify".to_string(), "woocommerce".to_string()];
    let first = ledger::claim_next_action(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(60),
        &providers,
    )
    .await
    .expect("claim")
    .expect("a mirror");
    let second = ledger::claim_next_action(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(60),
        &providers,
    )
    .await
    .expect("claim")
    .expect("the other store's mirror, not held up by the first");
    assert_ne!(first.1.connection_id, second.1.connection_id);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_legacy_usdt_order_with_no_terms_to_convert_with_is_quarantined_not_sent(pool: PgPool) {
    // `payment_method = 'usdt'` with no asset terms and no conversion: the
    // refund is in USDT0 units by the rule main applies, and nothing here can
    // convert it.
    let s = scenario(pool).await;
    sqlx::query(
        "UPDATE orders SET currency = 'EUR', payment_method = 'usdt', \
         payment_finality = 'final', payment_finality_at = now(), \
         payment_finality_fence = payment_finality_fence + 1 WHERE id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .execute(&s.app.pool)
    .await
    .expect("a legacy USDT order");
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    record_a_usdt0_refund(&s, 1_000).await;
    s.pass().await;
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        actions(&s).await,
        vec![(
            "refund".to_string(),
            "quarantined".to_string(),
            Some("refund_amount_unconvertible".to_string())
        )]
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usd_order_paid_in_usdt_records_in_the_order_currency(pool: PgPool) {
    // A USD price paid in USDT records its refund in cents, like any rail.
    let s = scenario(pool).await;
    sqlx::query(
        "UPDATE orders SET payment_method = 'usdt', payment_asset = 'USDT', \
         payment_network = 'arbitrum-one', payment_amount_minor = total_minor * 10000, \
         payment_exponent = 6, payment_quote_basis = 'usd-parity', \
         payment_finality = 'final', payment_finality_at = now(), \
         payment_finality_fence = payment_finality_fence + 1 WHERE id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .execute(&s.app.pool)
    .await
    .expect("USDT terms");
    s.pass().await;
    let half = s.order.total_minor / 2;
    sqlx::query("UPDATE orders SET paykit_total_sats = total_minor * 10000 WHERE id = $1::uuid")
        .bind(&s.order.order_id)
        .execute(&s.app.pool)
        .await
        .expect("cap");
    record_a_usdt0_refund(&s, half).await;
    s.pass().await;
    let refund = last_refund(&s);
    assert_eq!(refund.amount_minor, half);
    assert_eq!(refund.basis, None);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_push_of_a_disconnected_connection_gets_no_mirror(pool: PgPool) {
    let s = scenario(pool).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");
    let (status, _) = api(
        &s.app,
        "DELETE",
        &format!("/v1/connectors/{}", s.connection),
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let order_id: Uuid = s.order.order_id.parse().expect("order id");
    let mut tx = s.app.pool.begin().await.expect("tx");
    assert!(
        !ledger::has_mirrorable_push(&mut tx, order_id)
            .await
            .expect("mirrorable"),
        "nothing of that push can ever run"
    );
    tx.rollback().await.expect("rollback");
    queue_refund(&s, "refund-a", 5_000).await;
    Mirror::Cancel.queue(&s).await;
    assert_eq!(
        actions(&s).await,
        Vec::<(String, String, Option<String>)>::new(),
        "no mirror is queued behind a disconnected connection"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn unfinalized_usdt_order_push_is_deferred_until_payment_finality_is_final(pool: PgPool) {
    let s = scenario(pool).await;
    // Mark the paid order as a USDT payment whose finality is still pending.
    sqlx::query(
        "UPDATE orders SET payment_method = 'paykit', payment_asset = 'USDT', \
         payment_network = 'arbitrum-one', payment_amount_minor = total_minor * 10000, \
         payment_exponent = 6, payment_quote_basis = 'usd-parity', \
         payment_finality = 'pending', payment_finality_at = $2 \
         WHERE id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .bind(s.app.clock.now())
    .execute(&s.app.pool)
    .await
    .expect("mark pending USDT finality");

    // Pass consumes payment.confirmed and enqueues the ledger push, but does
    // NOT push to Shopify/WooCommerce while payment_finality is pending.
    s.pass().await;
    assert_eq!(s.push().await.0, "pending", "pending finality defers push");
    assert_eq!(
        s.store.push_calls.load(Ordering::SeqCst),
        0,
        "nothing pushed to store"
    );

    // Same while finality is reverted.
    sqlx::query(
        "UPDATE orders SET payment_finality = 'reverted', payment_finality_at = $2 \
         WHERE id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .bind(s.app.clock.now())
    .execute(&s.app.pool)
    .await
    .expect("mark reverted USDT finality");
    s.pass().await;
    assert_eq!(s.push().await.0, "pending", "reverted finality defers push");
    assert_eq!(
        s.store.push_calls.load(Ordering::SeqCst),
        0,
        "still nothing pushed"
    );

    // NULL payment_finality on a USDT order (payment_asset = 'USDT' or
    // payment_method = 'usdt') must ALSO be deferred, never bypassed.
    sqlx::query(
        "UPDATE orders SET payment_finality = NULL, payment_finality_at = NULL \
         WHERE id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .execute(&s.app.pool)
    .await
    .expect("mark NULL USDT finality");
    s.pass().await;
    assert_eq!(
        s.push().await.0,
        "pending",
        "NULL finality defers USDT push"
    );
    assert_eq!(
        s.store.push_calls.load(Ordering::SeqCst),
        0,
        "NULL-finality USDT order must never push to store"
    );

    // Once payment_finality becomes final, the next pass pushes automatically.
    sqlx::query(
        "UPDATE orders SET payment_finality = 'final', payment_finality_at = $2, \
         payment_finality_fence = payment_finality_fence + 1 \
         WHERE id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .bind(s.app.clock.now())
    .execute(&s.app.pool)
    .await
    .expect("mark final USDT finality");
    s.pass().await;
    assert_eq!(
        s.push().await.0,
        "created",
        "final USDT pushes automatically"
    );
    assert_eq!(s.store.push_calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn catalog_poll_persists_cursor_across_ticks_past_page_limit(pool: PgPool) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    // Populate 55 single-product pages (> MAX_CATALOG_PAGES_PER_POLL = 50),
    // placing the mapped boots product ("prod-1" / "var-1") on page 55 (index
    // 54) so tick 1 cannot reach it without persistent cursor resumption.
    let make_product = |pid: String, vid: String, title: String, stock: i64| CatalogProduct {
        provider_product_id: pid,
        handle: None,
        title,
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid,
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        for i in 0..54 {
            catalog.push(make_product(
                format!("prod-pad-{i}"),
                format!("var-pad-{i}"),
                format!("Padding {i}"),
                1,
            ));
        }
        catalog.push(make_product(
            "prod-1".to_string(),
            "var-1".to_string(),
            "Boots".to_string(),
            7,
        ));
    }

    // Tick 1 walks 50 pages and saves cursor "50" in connector_catalog_poll_state.
    let changed1 = worker::poll_stock(&s.app.state).await.expect("poll 1");
    assert_eq!(changed1, 0, "product on page 55 not reached on tick 1");
    let saved_cursor: Option<String> = sqlx::query_scalar(
        "SELECT next_page FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_optional(&s.app.pool)
    .await
    .expect("cursor lookup")
    .flatten();
    assert_eq!(
        saved_cursor.as_deref(),
        Some("50"),
        "walk cursor persisted at page 50"
    );

    // Tick 2 resumes from page 50, reaches page 55, applies stock level 7,
    // and clears connector_catalog_poll_state upon completing the full walk.
    let changed2 = worker::poll_stock(&s.app.state).await.expect("poll 2");
    assert_eq!(changed2, 1, "product on page 55 updated on tick 2");
    let remaining_cursor: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("cursor cleared");
    assert_eq!(remaining_cursor, 0, "cursor cleared after full walk");
    let available: i64 =
        sqlx::query_scalar("SELECT available_quantity FROM listings WHERE listing_id = 'boots_01'")
            .fetch_one(&s.app.pool)
            .await
            .expect("listing stock");
    assert_eq!(available, 7, "stock updated from page 55");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn multi_tick_catalog_walk_defers_on_503_clears_on_rejected_and_does_not_starve_refresh(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    let make_product = |pid: String, vid: String, stock: i64| CatalogProduct {
        provider_product_id: pid,
        handle: None,
        title: "Item".to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid,
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        for i in 0..54 {
            catalog.push(make_product(
                format!("prod-pad-{i}"),
                format!("var-pad-{i}"),
                1,
            ));
        }
        catalog.push(make_product("prod-1".to_string(), "var-1".to_string(), 9));
    }

    // Tick 1: poll_stock pauses seller1 at page 50.
    worker::poll_stock(&s.app.state).await.expect("poll 1");

    // Second seller connected with NO pending catalog cursor: should NEVER be
    // polled during a fast continuation tick for seller 1, yet MUST still be
    // refreshed when requested via stock_refresh_requested_at.
    let seller2 = new_actor(&s.app).await;
    let conn2 = connect_shop(&s.app, &seller2, "second.test-store.example").await;
    let (status, body) = execute(
        &s.app,
        &seller2.token,
        &common::register_command(&seller2.pubky, 3),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "register seller2: {body}");
    map_listing(&s.app, &seller2, conn2, "boots_01", "prod-1", "var-1").await;
    sqlx::query("UPDATE connector_connections SET stock_refresh_requested_at = NULL WHERE id = $1")
        .bind(conn2)
        .execute(&s.app.pool)
        .await
        .expect("clear seller2 refresh");

    // Inject transient 503 at page 50 for seller1: continue_pending_stock_walks
    // saves cursor with future backoff `updated_at > now`, so immediate next
    // continuation tick does ZERO catalog calls instead of fast-tick storming.
    *s.store.catalog_fault_at_page.lock().expect("fault lock") = Some((50, CatalogFault::Unknown));
    let calls_before_err = s.store.catalog_calls.load(Ordering::SeqCst);
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("continue hitting 503");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_before_err + 1,
        "only seller1's cursor connection was polled, never unrelated seller2"
    );

    let calls_after_err = s.store.catalog_calls.load(Ordering::SeqCst);
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("fast tick while deferred");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_after_err,
        "errored cursor is deferred instead of fast-tick hammering"
    );

    // Meanwhile, a mapping-save refresh requested on seller2 runs independently.
    sqlx::query("UPDATE connector_connections SET stock_refresh_requested_at = $2 WHERE id = $1")
        .bind(conn2)
        .bind(s.app.clock.now())
        .execute(&s.app.pool)
        .await
        .expect("request refresh on seller2");
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("refresh runs independently");
    let seller2_refresh_left: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
    )
    .bind(conn2)
    .fetch_one(&s.app.pool)
    .await
    .expect("refresh cleared");
    assert!(
        seller2_refresh_left.is_none(),
        "refresh_requested_stock completed without starvation"
    );

    // After backoff elapses, a Rejected cursor error clears connector_catalog_poll_state.
    *s.store.catalog_fault_at_page.lock().expect("fault lock") =
        Some((50, CatalogFault::Rejected("invalid_cursor")));
    s.app.clock.advance_seconds(3_600);
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("continue hitting Rejected");
    let rows_left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("cursor row count");
    assert_eq!(
        rows_left, 0,
        "Rejected cursor clears connector_catalog_poll_state immediately"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn multi_tick_catalog_walk_verifies_shifted_live_product_and_removes_deleted_one(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    // Register a second listing mapped to a product we will genuinely delete.
    let mut second_listing = common::register_listing_command(&s.seller.pubky, "hat_01", 5, 9001);
    second_listing["payload"]["listing_id"] = json!("hat_01");
    let (status, body) = execute(&s.app, &s.seller.token, &second_listing).await;
    assert_eq!(status, StatusCode::OK, "register hat_01: {body}");
    // Map BOTH boots_01 (prod-shifted, live on page 51 -> shifts to page 50)
    // and hat_01 (prod-deleted, genuinely deleted between tick 1 and tick 2).
    let (status, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "prod-shifted",
                    "provider_variant_id": "var-shifted",
                    "sku": "BOOTS"
                },
                {
                    "listing_id": "hat_01",
                    "variant_id": "",
                    "provider_product_id": "prod-deleted",
                    "provider_variant_id": "var-deleted",
                    "sku": "HAT"
                }
            ]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "save mappings: {body}");

    let make_product = |pid: String, vid: String, stock: i64| CatalogProduct {
        provider_product_id: pid,
        handle: None,
        title: "Item".to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid,
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        // Pages 0..50: padding products (including prod-lower-0 at index 0).
        for i in 0..50 {
            catalog.push(make_product(
                format!("prod-lower-{i}"),
                format!("var-lower-{i}"),
                1,
            ));
        }
        // Page 50 (index 50): live linked product `prod-shifted` with stock 4.
        catalog.push(make_product(
            "prod-shifted".to_string(),
            "var-shifted".to_string(),
            4,
        ));
        // Page 51 (index 51): `prod-deleted`.
        catalog.push(make_product(
            "prod-deleted".to_string(),
            "var-deleted".to_string(),
            2,
        ));
    }

    // Seed baseline snapshots for both linked products by completing an initial
    // full walk (2 ticks) first.
    worker::poll_stock(&s.app.state).await.expect("seed tick 1");
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("seed tick 2");

    // Start a fresh multi-tick walk: tick 1 reads pages 0..50 and pauses at
    // page 50.
    worker::poll_stock(&s.app.state)
        .await
        .expect("shift walk tick 1");

    // Between tick 1 and tick 2, delete `prod-lower-0` from index 0 (shifting
    // live `prod-shifted` from index 50 -> index 49, so tick 2 starting at
    // page 50 skips it!) AND delete `prod-deleted` completely. Also update
    // `prod-shifted`'s stock to 6.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.remove(0); // shifts index 50 -> 49
        catalog.retain(|p| p.provider_product_id != "prod-deleted");
        if let Some(shifted) = catalog
            .iter_mut()
            .find(|p| p.provider_product_id == "prod-shifted")
        {
            shifted.variants[0].stock = Some(6);
        }
    }

    // Tick 2 resumes at page 50, sees end-of-catalog without seeing either
    // `prod-shifted` or `prod-deleted`, and verifies both via `fetch_product`.
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("shift walk tick 2");

    assert!(
        s.store.fetch_product_calls.load(Ordering::SeqCst) >= 2,
        "missing candidates on multi-tick walk verified via fetch_product"
    );
    // Live shifted product `prod-shifted` MUST NOT have a removal change queued,
    // and its updated stock (6) MUST be applied!
    let shifted_removed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_product_changes \
         WHERE connection_id = $1 AND provider_product_id = 'prod-shifted' \
           AND field_group = 'status' AND state = 'pending'",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("shifted changes");
    assert_eq!(
        shifted_removed, 0,
        "live product shifted across page offset must NEVER be marked removed"
    );
    let shifted_stock: i64 =
        sqlx::query_scalar("SELECT available_quantity FROM listings WHERE listing_id = 'boots_01'")
            .fetch_one(&s.app.pool)
            .await
            .expect("shifted stock");
    assert_eq!(
        shifted_stock, 6,
        "live shifted product stock updated via fetch_product"
    );

    // Genuinely deleted product `prod-deleted` MUST be marked removed.
    let deleted_removed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_product_changes \
         WHERE connection_id = $1 AND provider_product_id = 'prod-deleted' \
           AND field_group = 'status' AND state = 'pending'",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("deleted changes");
    assert_eq!(
        deleted_removed, 1,
        "genuinely deleted product confirmed via fetch_product is marked removed"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn missing_product_verification_breaks_on_transient_error_and_never_bypasses_on_invalid(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    let mut second_listing = common::register_listing_command(&s.seller.pubky, "hat_01", 5, 9002);
    second_listing["payload"]["listing_id"] = json!("hat_01");
    let (status, body) = execute(&s.app, &s.seller.token, &second_listing).await;
    assert_eq!(status, StatusCode::OK, "register hat_01: {body}");
    let (status, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "prod-a",
                    "provider_variant_id": "var-a",
                    "sku": "A"
                },
                {
                    "listing_id": "hat_01",
                    "variant_id": "",
                    "provider_product_id": "prod-b",
                    "provider_variant_id": "var-b",
                    "sku": "B"
                }
            ]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "save mappings: {body}");

    let make_product = |pid: &str, vid: &str| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(3),
            made_to_order: false,
            image_url: None,
        }],
    };
    // Seed baseline snapshots for both linked products.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-a", "var-a"),
            make_product("prod-b", "var-b"),
        ];
    }
    worker::poll_stock(&s.app.state).await.expect("seed poll");

    // Now simulate a fresh 2-page walk (`pages_fetched == 2`, `!resumed_walk`)
    // where neither linked product appears on the 2 pages.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-other-1", "var-other-1"),
            make_product("prod-other-2", "var-other-2"),
        ];
    }

    // 1. On RateLimited or Unknown during fetch_product verification, break
    //    after the FIRST candidate (no fan-out across remaining missing
    //    products), retain the remaining IDs with a retry deadline, and mark
    //    ZERO products removed.
    for (label, fault, backoff_secs) in [
        ("RateLimited", FetchProductFault::RateLimited, 30_i64),
        ("Unknown", FetchProductFault::Unknown, 10_i64),
    ] {
        *s.store.fetch_product_fault.lock().expect("fault lock") = Some(fault);
        let calls_before = s.store.fetch_product_calls.load(Ordering::SeqCst);
        worker::poll_stock(&s.app.state)
            .await
            .expect("poll with fetch_product fault");
        assert_eq!(
            s.store.fetch_product_calls.load(Ordering::SeqCst),
            calls_before + 1,
            "verification loop breaks after first {label} instead of fanning out across all missing products"
        );
        // Immediate poll before retry deadline elapses makes zero calls.
        worker::poll_stock(&s.app.state)
            .await
            .expect("poll before verification retry deadline");
        assert_eq!(
            s.store.fetch_product_calls.load(Ordering::SeqCst),
            calls_before + 1,
            "verification retry deadline suppresses immediate retry on {label}"
        );
        let removed: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM connector_product_changes \
             WHERE connection_id = $1 AND field_group = 'status' AND state = 'pending'",
        )
        .bind(s.connection)
        .fetch_one(&s.app.pool)
        .await
        .expect("count pending removals");
        assert_eq!(removed, 0, "no removals queued on {label}");
        s.after(backoff_secs + 1);
    }

    // 2. On permanent ProviderError::Invalid, never bypass verification to mark
    //    products removed, and do not livelock by persisting unfetchable IDs in
    //    connector_catalog_poll_state.
    *s.store.fetch_product_fault.lock().expect("fault lock") = Some(FetchProductFault::Invalid);
    worker::poll_stock(&s.app.state)
        .await
        .expect("poll with permanent Invalid fault");
    let removed_invalid: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_product_changes \
         WHERE connection_id = $1 AND field_group = 'status' AND state = 'pending'",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("count pending removals after Invalid");
    assert_eq!(removed_invalid, 0, "no removals queued on Invalid");
    let poll_rows_after_invalid: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("poll rows after Invalid");
    assert_eq!(
        poll_rows_after_invalid, 0,
        "permanent Invalid must clear poll state instead of livelocking"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn process_push_yields_without_calling_push_order_when_lease_within_provider_timeout(
    pool: PgPool,
) {
    let mut settings = test_settings();
    settings.provider_timeout = Duration::from_secs(30);
    settings.lease = Duration::from_secs(300);
    let lease_secs = i64::try_from(settings.lease.as_secs()).expect("lease secs");
    let timeout_secs = i64::try_from(settings.provider_timeout.as_secs()).expect("timeout secs");
    let tick_secs = i64::try_from(settings.tick.as_secs()).expect("tick secs");

    let s = scenario_with_settings(pool, settings).await;
    settled_consume(&s.app).await;
    // Claim once so the row is `sending`. The next drive reclaims it with
    // lookup_first and pauses inside find_pushed_order, before push_order.
    let mut claim = ledger::claim_next_push(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(300),
        &["shopify".to_string()],
    )
    .await
    .expect("claim")
    .expect("a due push");
    assert!(!claim.lookup_first);
    assert!(
        ledger::mark_push_attempt_started(&s.app.pool, &mut claim.row, s.app.clock.now())
            .await
            .expect("start initial attempt")
    );
    assert_eq!(s.push().await.0, "sending");

    s.after(lease_secs + 1);
    let gate = s.store.open_find_gate();
    let state = s.app.state.clone();
    let retry_worker = tokio::spawn(async move { worker::drive_pushes(&state, 10).await });
    gate.entered.notified().await;

    let claimed_lease_until: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT lease_until FROM connector_order_push WHERE pubky_order_id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .fetch_one(&s.app.pool)
    .await
    .expect("claimed lease_until");
    assert!(
        claimed_lease_until.is_some(),
        "reclaimed push must hold an active lease"
    );

    // The reclaim sets lease_until = now + lease while provider_timeout is 30s.
    // Advancing (lease - provider_timeout) leaves exactly provider_timeout
    // before the lease ends, so the guard before push_order yields without
    // triggering a real Tokio timeout or release_unknown, rolls back the
    // unstarted attempt increment, and keeps state = 'sending' so the next
    // claim preserves lookup-first recovery.
    s.after(lease_secs - timeout_secs);
    let yield_now = s.app.clock.now();
    gate.release.notify_one();
    retry_worker
        .await
        .expect("join retry worker")
        .expect("retry worker yields cleanly");

    assert_eq!(s.store.find_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        s.store.pushes(),
        0,
        "process_push must yield without calling push_order when lease_until - now <= provider_timeout"
    );
    assert_eq!(s.push().await.0, "sending");
    let (attempts_after, lease_after, updated_after, last_error): (
        i32,
        Option<chrono::DateTime<chrono::Utc>>,
        chrono::DateTime<chrono::Utc>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT attempts, lease_until, updated_at, last_error FROM connector_order_push \
         WHERE pubky_order_id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .fetch_one(&s.app.pool)
    .await
    .expect("push row after yield");
    assert_eq!(
        attempts_after, 1,
        "yielding before push_order must not spend an attempt"
    );
    assert_eq!(
        last_error, None,
        "lease yield must not run release_unknown or record a timeout error"
    );
    assert_eq!(
        lease_after,
        Some(yield_now + chrono::Duration::seconds(tick_secs)),
        "lease yield defers sending push by one tick while preserving lookup_first"
    );
    assert_eq!(
        updated_after, yield_now,
        "release_unstarted_sending_push must stamp updated_at = yield_now rather than future lease_until"
    );
    assert!(
        lease_after != claimed_lease_until,
        "sending push is reclaimable after one tick rather than waiting out the full lease"
    );

    // Next tick reclaims with lookup_first = true and completes creation cleanly.
    s.after(tick_secs);
    worker::drive_pushes(&s.app.state, 10)
        .await
        .expect("reclaim after yield");
    assert_eq!(s.store.find_calls.load(Ordering::SeqCst), 2);
    assert_eq!(s.store.pushes(), 1);
    assert_eq!(s.push().await.0, "created");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn competing_replicas_fence_catalog_cursor_stale_save_and_stale_clear(pool: PgPool) {
    use chrono::{DateTime, Utc};
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};
    use uuid::Uuid;

    let s = scenario(pool).await;
    let make_product = |pid: String, vid: String, stock: i64| CatalogProduct {
        provider_product_id: pid.clone(),
        handle: None,
        title: pid,
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid,
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    // 75 pages: poll_stock pauses at page 50, continuation 1 pauses at page 60,
    // continuation 2 pauses at page 70, continuation 3 completes at page 75.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        for i in 0..75usize {
            if i == 72 {
                catalog.push(make_product("prod-1".to_string(), "var-1".to_string(), 7));
            } else {
                catalog.push(make_product(format!("p-{i}"), format!("v-{i}"), 1));
            }
        }
    }

    // 1. Competing-replica stale save starting from None (page 0):
    //    Replica 1 loads (gen, None) and pauses on page 0. Replica 2 runs
    //    poll_stock (saves "50") and continue_pending_stock_walks (advances to
    //    "60" with a rotated token). Replica 1 resumes, pauses at "50", and its
    //    stale save must be rejected without clobbering Replica 2's "60".
    let gate_fresh = s.store.open_catalog_gate(Some(0));
    let state1 = s.app.state.clone();
    let replica1 = tokio::spawn(async move { worker::poll_stock(&state1).await });
    gate_fresh.entered.notified().await;

    worker::poll_stock(&s.app.state)
        .await
        .expect("replica 2 poll_stock");
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("replica 2 continuation to page 60");

    let expected_at_60: (Option<String>, i64, Uuid, DateTime<Utc>) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token, updated_at \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("cursor at page 60");
    assert_eq!(expected_at_60.0.as_deref(), Some("60"));

    gate_fresh.release.notify_one();
    replica1
        .await
        .expect("replica 1 join")
        .expect("replica 1 yields cleanly");

    let after_stale_fresh_save: (Option<String>, i64, Uuid, DateTime<Utc>) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token, updated_at \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("cursor after stale fresh save");
    assert_eq!(
        after_stale_fresh_save, expected_at_60,
        "stale replica starting from None must not overwrite newer cursor progress"
    );

    // 2. Competing-replica stale save from an existing cursor token:
    //    Replica 1 loads (gen, tok_60) and pauses at page 60. Replica 2
    //    advances "60" to "70" (rotating walk_token to tok_70). Replica 1 then
    //    hits a transient 503 on page 61 and attempts a deferred save under
    //    stale tok_60; Replica 2's "70" row and due updated_at must survive.
    let gate_cont = s.store.open_catalog_gate(Some(60));
    let state1 = s.app.state.clone();
    let replica1 = tokio::spawn(async move { worker::continue_pending_stock_walks(&state1).await });
    gate_cont.entered.notified().await;

    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("replica 2 continuation to page 70");
    let expected_at_70: (Option<String>, i64, Uuid, DateTime<Utc>) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token, updated_at \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("cursor at page 70");
    assert_eq!(expected_at_70.0.as_deref(), Some("70"));

    *s.store.catalog_fault_at_page.lock().expect("fault lock") = Some((61, CatalogFault::Unknown));
    gate_cont.release.notify_one();
    replica1
        .await
        .expect("replica 1 cont join")
        .expect("replica 1 cont returns Ok");
    *s.store.catalog_fault_at_page.lock().expect("fault lock") = None;

    let after_stale_cont_save: (Option<String>, i64, Uuid, DateTime<Utc>) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token, updated_at \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("cursor after stale continuation save");
    assert_eq!(
        after_stale_cont_save, expected_at_70,
        "stale replica holding an older walk_token must not overwrite or defer newer cursor"
    );

    // 3. Competing-replica stale clear (both Complete and InvalidCursor):
    //    Replica 1 loads (gen, tok_70) and pauses at page 70. Replica 2 finishes
    //    pages 70..75 (clearing and advancing generation to gen + 1) and starts
    //    a fresh walk (saving cursor "50" at gen + 1). Replica 1 resumes,
    //    finishes pages 70..75, and attempts clear_catalog_poll_state under the
    //    stale (gen, tok_70); the gen + 1 cursor must survive untouched.
    let gate_complete = s.store.open_catalog_gate(Some(70));
    let state1 = s.app.state.clone();
    let replica1 = tokio::spawn(async move { worker::continue_pending_stock_walks(&state1).await });
    gate_complete.entered.notified().await;

    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("replica 2 completes walk");
    worker::poll_stock(&s.app.state)
        .await
        .expect("replica 2 starts newer walk at next generation");
    let newer_walk: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("newer walk cursor");
    assert_eq!(newer_walk.0.as_deref(), Some("50"));
    assert_eq!(newer_walk.1, expected_at_70.1 + 1);

    gate_complete.release.notify_one();
    replica1
        .await
        .expect("replica 1 complete join")
        .expect("replica 1 complete returns Ok");

    let after_stale_complete_clear: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("newer walk survives stale complete clear");
    assert_eq!(
        after_stale_complete_clear, newer_walk,
        "stale complete clear must not delete a newer walk's cursor"
    );

    // Same proof for InvalidCursor reset: stale Rejected cursor must not delete
    // the newer cursor either.
    let gate_invalid = s.store.open_catalog_gate(Some(50));
    let state1 = s.app.state.clone();
    let replica1 = tokio::spawn(async move { worker::continue_pending_stock_walks(&state1).await });
    gate_invalid.entered.notified().await;

    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("replica 2 advances newer walk to page 60");
    let newer_at_60: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("newer walk at page 60");
    assert_eq!(newer_at_60.0.as_deref(), Some("60"));

    *s.store.catalog_fault_at_page.lock().expect("fault lock") =
        Some((51, CatalogFault::Rejected("invalid_cursor")));
    gate_invalid.release.notify_one();
    replica1
        .await
        .expect("replica 1 invalid join")
        .expect("replica 1 invalid returns Ok");
    *s.store.catalog_fault_at_page.lock().expect("fault lock") = None;

    let after_stale_invalid_clear: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("newer walk survives stale invalid-cursor clear");
    assert_eq!(
        after_stale_invalid_clear, newer_at_60,
        "stale InvalidCursor reset must not delete a newer walk's cursor"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn mapping_refresh_advances_walk_generation_and_fences_stale_save_clear_and_removal(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};
    use uuid::Uuid;

    let s = scenario(pool).await;
    let make_product = |pid: String, vid: String, stock: i64| CatalogProduct {
        provider_product_id: pid.clone(),
        handle: None,
        title: pid,
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid,
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        for i in 0..55usize {
            if i == 52 {
                catalog.push(make_product("prod-1".to_string(), "var-1".to_string(), 5));
            } else {
                catalog.push(make_product(format!("p-{i}"), format!("v-{i}"), 1));
            }
        }
    }

    // Complete an initial full walk so prod-1 has a baseline product_sync
    // snapshot, then begin a second walk that pauses at page 50.
    worker::poll_stock(&s.app.state).await.expect("seed tick 1");
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("seed tick 2");
    worker::poll_stock(&s.app.state)
        .await
        .expect("walk 2 tick 1");

    let gen_before_refresh: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("generation before mapping save");

    // Replica 1 begins continuing walk 2 at page 50 and pauses before reading
    // pages 50..55.
    let gate = s.store.open_catalog_gate(Some(50));
    let state1 = s.app.state.clone();
    let stale_replica =
        tokio::spawn(async move { worker::continue_pending_stock_walks(&state1).await });
    gate.entered.notified().await;

    // While Replica 1 is in flight, drop prod-1 from the catalog (so stale
    // Replica 1 will think prod-1 is missing at walk completion) AND save
    // updated mappings (bumping catalog_walk_generation and clearing the old
    // cursor), then run refresh_requested_stock (starting a fresh walk that
    // pauses at page 50 under the new generation).
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.retain(|p| p.provider_product_id != "prod-1");
        catalog.push(make_product(
            "p-extra".to_string(),
            "v-extra".to_string(),
            1,
        ));
    }
    let (status, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [{
                "listing_id": "boots_01",
                "variant_id": "",
                "provider_product_id": "prod-1",
                "provider_variant_id": "var-1",
                "sku": "SKU-1"
            }]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "save mappings: {body}");

    let gen_after_mappings: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("generation after mapping save");
    assert_eq!(
        gen_after_mappings,
        gen_before_refresh + 1,
        "replace_mappings must increment catalog_walk_generation"
    );
    let cursor_count_after_mappings: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("cursor cleared on mapping save");
    assert_eq!(cursor_count_after_mappings, 0);

    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("refresh starts post-mapping walk");
    let post_refresh_cursor: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("post-refresh cursor row");
    assert_eq!(post_refresh_cursor.0.as_deref(), Some("50"));
    assert_eq!(
        post_refresh_cursor.1, gen_after_mappings,
        "refresh_requested_stock reuses replace_mappings generation without a redundant bump"
    );

    let fetch_calls_before = s.store.fetch_product_calls.load(Ordering::SeqCst);

    // Release stale Replica 1: it reaches the end of the catalog without seeing
    // prod-1, hits Complete, and its clear_catalog_poll_state must fail the
    // generation fence, preserving the post-refresh cursor AND skipping
    // stale fetch_product / observe_removed work.
    gate.release.notify_one();
    stale_replica
        .await
        .expect("stale replica join")
        .expect("stale replica returns Ok");

    let cursor_after_stale: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("post-refresh cursor survives stale completion");
    assert_eq!(
        cursor_after_stale, post_refresh_cursor,
        "stale pre-refresh walk must not erase post-refresh cursor"
    );
    assert_eq!(
        s.store.fetch_product_calls.load(Ordering::SeqCst),
        fetch_calls_before,
        "superseded walk must skip missing-product verification calls"
    );
    let stale_removals: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_product_changes \
         WHERE connection_id = $1 AND provider_product_id = 'prod-1' \
           AND field_group = 'status' AND state = 'pending'",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("stale removal count");
    assert_eq!(
        stale_removals, 0,
        "superseded pre-refresh walk must not record removal changes"
    );

    // Also verify a mapping refresh fences a stale PageCapPaused save:
    // Extend catalog to 65 items so continuation from page 50 hits the 10-page
    // cap (trying to save "60"), pause Replica 1 at page 50, trigger another
    // mapping save + refresh_requested_stock (saving "50" at a newer
    // generation), then release Replica 1 and assert "50" at the newer
    // generation survives untouched.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        while catalog.len() < 65 {
            let i = catalog.len();
            catalog.push(make_product(format!("p-ext-{i}"), format!("v-ext-{i}"), 1));
        }
    }
    let gate_save = s.store.open_catalog_gate(Some(50));
    let state1 = s.app.state.clone();
    let stale_save_replica =
        tokio::spawn(async move { worker::continue_pending_stock_walks(&state1).await });
    gate_save.entered.notified().await;

    let (status, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [{
                "listing_id": "boots_01",
                "variant_id": "",
                "provider_product_id": "prod-1",
                "provider_variant_id": "var-1",
                "sku": "SKU-2"
            }]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "second save mappings: {body}");
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("second refresh starts post-mapping walk");
    let second_refresh_cursor: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("second post-refresh cursor");
    assert_eq!(second_refresh_cursor.0.as_deref(), Some("50"));
    assert_eq!(second_refresh_cursor.1, post_refresh_cursor.1 + 1);

    gate_save.release.notify_one();
    stale_save_replica
        .await
        .expect("stale save replica join")
        .expect("stale save replica returns Ok");

    let cursor_after_stale_save: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("second post-refresh cursor after stale save");
    assert_eq!(
        cursor_after_stale_save, second_refresh_cursor,
        "stale pre-refresh save must not overwrite post-refresh cursor"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn overlapping_multi_replica_refresh_requested_stock_converges_without_livelock(
    pool: PgPool,
) {
    use chrono::{DateTime, Utc};
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};
    use uuid::Uuid;

    let s = scenario(pool).await;
    let make_product = |pid: String, vid: String, stock: i64| CatalogProduct {
        provider_product_id: pid.clone(),
        handle: None,
        title: pid,
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid,
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        for i in 0..65usize {
            if i == 52 {
                catalog.push(make_product("prod-1".to_string(), "var-1".to_string(), 8));
            } else {
                catalog.push(make_product(format!("p-{i}"), format!("v-{i}"), 1));
            }
        }
    }

    // 1. Multi-page store (65 pages): save mappings so replace_mappings bumps
    //    catalog_walk_generation and stamps stock_refresh_requested_at and
    //    catalog_walk_refresh_prepared_at atomically.
    let (status, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [{
                "listing_id": "boots_01",
                "variant_id": "",
                "provider_product_id": "prod-1",
                "provider_variant_id": "var-1",
                "sku": "SKU-OVL"
            }]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "save mappings: {body}");
    let gen_after_save: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen after save");

    // Replica 1 enters refresh_requested_stock and pauses on page 0.
    let gate1 = s.store.open_catalog_gate(Some(0));
    let state1 = s.app.state.clone();
    let replica1 = tokio::spawn(async move { worker::refresh_requested_stock(&state1).await });
    gate1.entered.notified().await;

    // Replica 2 overlaps on the SAME stock_refresh_requested_at and pauses on
    // page 1 (proving Replica 2 already ran prepare_catalog_walk_for_refresh
    // and loaded the exact same (gen_after_save, None) fence without bumping).
    let gate2 = s.store.open_catalog_gate(Some(1));
    let state2 = s.app.state.clone();
    let replica2 = tokio::spawn(async move { worker::refresh_requested_stock(&state2).await });
    gate2.entered.notified().await;

    let gen_during_overlap: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen during overlap");
    assert_eq!(
        gen_during_overlap, gen_after_save,
        "overlapping replica must not bump catalog_walk_generation or invalidate replica 1"
    );

    // Release Replica 1 first: it finishes pages 0..50, saves cursor "50"
    // (superseded = false), and clears stock_refresh_requested_at.
    gate1.release.notify_one();
    replica1
        .await
        .expect("replica 1 join")
        .expect("replica 1 ok");

    let (refresh_left, cursor_after_r1): (Option<DateTime<Utc>>, (Option<String>, i64, Uuid)) = (
        sqlx::query_scalar(
            "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
        )
        .bind(s.connection)
        .fetch_one(&s.app.pool)
        .await
        .expect("refresh after r1"),
        sqlx::query_as(
            "SELECT next_page, walk_generation, walk_token \
             FROM connector_catalog_poll_state WHERE connection_id = $1",
        )
        .bind(s.connection)
        .fetch_one(&s.app.pool)
        .await
        .expect("cursor after r1"),
    );
    assert!(
        refresh_left.is_none(),
        "winning replica must clear stock_refresh_requested_at on first pass"
    );
    assert_eq!(cursor_after_r1.0.as_deref(), Some("50"));
    assert_eq!(cursor_after_r1.1, gen_after_save);

    // Release Replica 2: it finishes pages 0..50, loses save CAS cleanly,
    // and leaves Replica 1's cursor "50" and cleared refresh untouched.
    gate2.release.notify_one();
    replica2
        .await
        .expect("replica 2 join")
        .expect("replica 2 ok");

    let cursor_after_r2: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("cursor after r2");
    assert_eq!(
        cursor_after_r2, cursor_after_r1,
        "losing overlapping replica must preserve winner cursor without livelocking"
    );

    // Continuation ticks finish pages 50..65 and apply prod-1 stock = 8.
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("cont 1");
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("cont 2");
    let stock: i64 =
        sqlx::query_scalar("SELECT available_quantity FROM listings WHERE listing_id = 'boots_01'")
            .fetch_one(&s.app.pool)
            .await
            .expect("stock");
    assert_eq!(stock, 8);

    // 2. Single-pass store (<= 50 pages): overlapping replicas also converge
    //    in one pass, advancing generation once and clearing stock_refresh_requested_at.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        catalog.push(make_product("p-0".to_string(), "v-0".to_string(), 1));
        catalog.push(make_product("prod-1".to_string(), "var-1".to_string(), 4));
    }
    let (status, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [{
                "listing_id": "boots_01",
                "variant_id": "",
                "provider_product_id": "prod-1",
                "provider_variant_id": "var-1",
                "sku": "SKU-OVL-2"
            }]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "save mappings 2: {body}");
    let gen_short: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen short");

    let gate_s1 = s.store.open_catalog_gate(Some(0));
    let state1 = s.app.state.clone();
    let r_short1 = tokio::spawn(async move { worker::refresh_requested_stock(&state1).await });
    gate_s1.entered.notified().await;

    let gate_s2 = s.store.open_catalog_gate(Some(1));
    let state2 = s.app.state.clone();
    let r_short2 = tokio::spawn(async move { worker::refresh_requested_stock(&state2).await });
    gate_s2.entered.notified().await;

    gate_s1.release.notify_one();
    r_short1.await.expect("short r1 join").expect("short r1 ok");
    gate_s2.release.notify_one();
    r_short2.await.expect("short r2 join").expect("short r2 ok");

    let (refresh_after_short, gen_after_short): (Option<DateTime<Utc>>, i64) = sqlx::query_as(
        "SELECT stock_refresh_requested_at, catalog_walk_generation \
         FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("short state");
    assert!(refresh_after_short.is_none());
    assert_eq!(
        gen_after_short,
        gen_short + 1,
        "exactly one replica completes and advances generation once"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn lagging_replica_refresh_requested_stock_skips_completed_refresh_and_preserves_cursor(
    pool: PgPool,
) {
    use chrono::{DateTime, Utc};
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};
    use uuid::Uuid;

    let s = scenario(pool).await;
    let make_product = |pid: String, vid: String, stock: i64| CatalogProduct {
        provider_product_id: pid.clone(),
        handle: None,
        title: pid,
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid,
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        for i in 0..65usize {
            catalog.push(make_product(format!("p-{i}"), format!("v-{i}"), 1));
        }
    }

    let (status, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [{
                "listing_id": "boots_01",
                "variant_id": "",
                "provider_product_id": "p-62",
                "provider_variant_id": "v-62",
                "sku": "SKU-LAG"
            }]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "save mappings: {body}");

    let (requested_at, gen_before): (Option<DateTime<Utc>>, i64) = sqlx::query_as(
        "SELECT stock_refresh_requested_at, catalog_walk_generation \
         FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("refresh request");
    let requested_at = requested_at.expect("refresh requested");

    // Lock connector_connections FOR UPDATE so a lagging replica reads
    // (connection, requested_at) in stock_refresh_due and blocks inside
    // prepare_catalog_walk_for_refresh before the other replica finishes.
    let mut blocker_tx = s.app.pool.begin().await.expect("blocker tx");
    let _: Uuid =
        sqlx::query_scalar("SELECT id FROM connector_connections WHERE id = $1 FOR UPDATE")
            .bind(s.connection)
            .fetch_one(&mut *blocker_tx)
            .await
            .expect("lock connection");

    let calls_before = s.store.catalog_calls.load(Ordering::SeqCst);
    let lagging_state = s.app.state.clone();
    let lagging =
        tokio::spawn(async move { worker::refresh_requested_stock(&lagging_state).await });

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND pid <> pg_backend_pid() \
               AND state = 'active' \
               AND wait_event_type = 'Lock'",
        )
        .fetch_one(&s.app.pool)
        .await
        .expect("pg_stat_activity");
        if waiting > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for lagging replica to block on connector_connections FOR UPDATE"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    // While the lagging replica is blocked after stock_refresh_due, another
    // replica finishes refresh_requested_stock, clears stock_refresh_requested_at,
    // and advances the post-refresh cursor to page "60".
    let winning_token = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO connector_catalog_poll_state \
             (connection_id, next_page, walk_started_at, seen_product_ids, updated_at, \
              walk_generation, walk_token) \
         VALUES ($1, '60', $2, ARRAY['p-0'], $2, $3, $4)",
    )
    .bind(s.connection)
    .bind(s.app.clock.now())
    .bind(gen_before)
    .bind(winning_token)
    .execute(&mut *blocker_tx)
    .await
    .expect("seed post-refresh cursor at page 60");
    sqlx::query(
        "UPDATE connector_connections \
         SET stock_refresh_requested_at = NULL, \
             catalog_walk_refresh_prepared_at = NULL \
         WHERE id = $1 AND stock_refresh_requested_at = $2",
    )
    .bind(s.connection)
    .bind(requested_at)
    .execute(&mut *blocker_tx)
    .await
    .expect("clear stock_refresh_requested_at");
    blocker_tx.commit().await.expect("commit winning refresh");

    // Unblocked lagging replica must observe stock_refresh_requested_at != requested_at,
    // skip poll_connection_stock with 0 catalog calls, and preserve generation and cursor "60".
    let applied = lagging.await.expect("lagging join").expect("lagging ok");
    assert_eq!(applied, 0);
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_before,
        "lagging replica must skip polling once stock_refresh_requested_at is already cleared"
    );
    let gen_after: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen after lagging");
    assert_eq!(
        gen_after, gen_before,
        "lagging replica must not bump catalog_walk_generation"
    );
    let cursor_after: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("cursor survives lagging replica");
    assert_eq!(
        cursor_after,
        (Some("60".to_string()), gen_before, winning_token),
        "lagging replica must preserve post-refresh cursor at page 60"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn legacy_sql_refresh_invalidates_pre_refresh_walk_once_without_clock_skew_or_livelock(
    pool: PgPool,
) {
    use chrono::{DateTime, Utc};
    use marketplace_service::clock::AdjustableClock;
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};
    use std::sync::Arc;
    use uuid::Uuid;

    let s = scenario(pool).await;
    let make_product = |pid: String, vid: String, stock: i64| CatalogProduct {
        provider_product_id: pid.clone(),
        handle: None,
        title: pid,
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid,
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        for i in 0..65usize {
            catalog.push(make_product(format!("p-{i}"), format!("v-{i}"), 1));
        }
    }

    // Start a pre-refresh walk that pauses at page 50 under gen0, then pause an
    // in-flight pre-refresh continuation worker holding (gen0, tok_old).
    worker::poll_stock(&s.app.state)
        .await
        .expect("pre-refresh poll_stock");
    let gen0: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen0");

    let gate_pre = s.store.open_catalog_gate(Some(50));
    let pre_state = s.app.state.clone();
    let stale_pre_worker =
        tokio::spawn(async move { worker::continue_pending_stock_walks(&pre_state).await });
    gate_pre.entered.notified().await;

    // Simulate a pre-0114 API replica (or direct SQL) setting
    // stock_refresh_requested_at = T0 without bumping catalog_walk_generation,
    // setting catalog_walk_refresh_prepared_at, or deleting the pre-refresh cursor.
    let t0 = s.app.clock.now();
    sqlx::query(
        "UPDATE connector_connections \
         SET stock_refresh_requested_at = $2, \
             catalog_walk_refresh_prepared_at = NULL \
         WHERE id = $1",
    )
    .bind(s.connection)
    .bind(t0)
    .execute(&s.app.pool)
    .await
    .expect("legacy SQL refresh request");

    // Replica 1 has its clock skewed 120s behind T0 (testing zero wall-clock
    // skew dependence): prepare_catalog_walk_for_refresh invalidates the
    // pre-refresh walk ONCE (gen0 -> gen0 + 1) and records prepared_at = T0.
    // Note: stock_refresh_due queries `stock_refresh_requested_at <= now`, so
    // Replica 1 enters at T0 and then we test a skewed walk_started_at < T0.
    let gate_r1 = s.store.open_catalog_gate(Some(0));
    let mut skewed_state = s.app.state.clone();
    let skewed_clock = Arc::new(AdjustableClock::new(t0));
    skewed_state.clock = skewed_clock.clone();
    let replica1 =
        tokio::spawn(async move { worker::refresh_requested_stock(&skewed_state).await });
    gate_r1.entered.notified().await;

    let (gen_after_r1_prep, prepared_after_r1, cursor_count_during_r1): (
        i64,
        Option<DateTime<Utc>>,
        i64,
    ) = (
        sqlx::query_scalar(
            "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
        )
        .bind(s.connection)
        .fetch_one(&s.app.pool)
        .await
        .expect("gen after prep"),
        sqlx::query_scalar(
            "SELECT catalog_walk_refresh_prepared_at FROM connector_connections WHERE id = $1",
        )
        .bind(s.connection)
        .fetch_one(&s.app.pool)
        .await
        .expect("prepared_at after prep"),
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
        )
        .bind(s.connection)
        .fetch_one(&s.app.pool)
        .await
        .expect("pre-refresh cursor cleared"),
    );
    assert_eq!(gen_after_r1_prep, gen0 + 1);
    assert_eq!(prepared_after_r1, Some(t0));
    assert_eq!(
        cursor_count_during_r1, 0,
        "first 0114 replica must clear the legacy pre-refresh cursor once"
    );

    // Replica 2 overlaps on the exact same legacy T0 request: its
    // prepare_catalog_walk_for_refresh must NOT bump generation again.
    let gate_r2 = s.store.open_catalog_gate(Some(1));
    let state2 = s.app.state.clone();
    let replica2 = tokio::spawn(async move { worker::refresh_requested_stock(&state2).await });
    gate_r2.entered.notified().await;

    let gen_after_r2_prep: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen after r2 prep");
    assert_eq!(
        gen_after_r2_prep,
        gen0 + 1,
        "second 0114 replica for same legacy request must not re-bump generation"
    );

    // Skew Replica 1's clock 120s behind T0 before saving, then release Replica 1.
    // Even if another replica checks prepare_catalog_walk_for_refresh while
    // a post-refresh cursor has walk_started_at < T0, prepared_at == T0 keeps
    // it from being mistaken for a pre-refresh cursor.
    skewed_clock.set(t0 - chrono::Duration::seconds(120));
    gate_r1.release.notify_one();
    replica1
        .await
        .expect("replica 1 join")
        .expect("replica 1 ok");

    let post_r1_cursor: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("post r1 cursor");
    assert_eq!(post_r1_cursor.0.as_deref(), Some("50"));
    assert_eq!(post_r1_cursor.1, gen0 + 1);

    // Verify directly that if stock_refresh_requested_at = T0 were still open
    // alongside a clock-skewed post-refresh cursor (walk_started_at < T0),
    // prepare_catalog_walk_for_refresh with prepared_at == T0 does NOT wipe it.
    sqlx::query(
        "UPDATE connector_catalog_poll_state SET walk_started_at = $2 WHERE connection_id = $1",
    )
    .bind(s.connection)
    .bind(t0 - chrono::Duration::seconds(120))
    .execute(&s.app.pool)
    .await
    .expect("skew walk_started_at behind T0");
    sqlx::query(
        "UPDATE connector_connections \
         SET stock_refresh_requested_at = $2, catalog_walk_refresh_prepared_at = $2 \
         WHERE id = $1",
    )
    .bind(s.connection)
    .bind(t0)
    .execute(&s.app.pool)
    .await
    .expect("re-arm T0 with prepared_at = T0");
    let prep_again = marketplace_service::connectors::store::prepare_catalog_walk_for_refresh(
        &s.app.pool,
        s.connection,
        t0,
    )
    .await
    .expect("prepare with skewed cursor");
    assert_eq!(prep_again, Some(gen0 + 1));
    let cursor_still_intact: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("skewed cursor survives");
    assert_eq!(
        cursor_still_intact, post_r1_cursor,
        "clock-skewed post-refresh cursor must never be mistaken for pre-refresh"
    );
    // Restore cleared state after the direct check.
    assert!(marketplace_service::connectors::store::clear_stock_refresh(
        &s.app.pool,
        s.connection,
        t0,
        gen0 + 1,
    )
    .await
    .expect("restore cleared refresh"));

    // Release Replica 2 and the stale pre-refresh worker: both are cleanly
    // fenced out and preserve post_r1_cursor and cleared stock_refresh_requested_at.
    gate_r2.release.notify_one();
    replica2
        .await
        .expect("replica 2 join")
        .expect("replica 2 ok");
    gate_pre.release.notify_one();
    stale_pre_worker
        .await
        .expect("stale pre join")
        .expect("stale pre ok");

    let final_cursor: (Option<String>, i64, Uuid) = sqlx::query_as(
        "SELECT next_page, walk_generation, walk_token \
         FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("final cursor");
    assert_eq!(final_cursor, post_r1_cursor);
    let final_refresh: Option<DateTime<Utc>> = sqlx::query_scalar(
        "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("final refresh");
    assert!(final_refresh.is_none());
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn outbound_push_cancel_and_refund_lease_yield_preserve_retry_budget_at_max_attempts_one(
    pool: PgPool,
) {
    use chrono::{DateTime, Utc};
    use marketplace_service::clock::Clock;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Arc;

    struct StepClock {
        base: DateTime<Utc>,
        jump_after_calls: usize,
        jump_secs: i64,
        calls: AtomicUsize,
    }

    impl Clock for StepClock {
        fn now(&self) -> DateTime<Utc> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if n >= self.jump_after_calls {
                self.base + chrono::Duration::seconds(self.jump_secs)
            } else {
                self.base
            }
        }
    }

    let mut settings = test_settings();
    settings.max_attempts = 1;
    settings.provider_timeout = Duration::from_secs(30);
    settings.lease = Duration::from_secs(300);
    settings.tick = Duration::from_secs(2);
    let lease_secs = i64::try_from(settings.lease.as_secs()).expect("lease secs");
    let timeout_secs = i64::try_from(settings.provider_timeout.as_secs()).expect("timeout secs");
    let tick_secs = i64::try_from(settings.tick.as_secs()).expect("tick secs");

    let s = scenario_with_settings(pool, settings).await;
    settled_consume(&s.app).await;

    // 1. Fresh push with max_attempts = 1: clock jumps past (lease - timeout)
    //    after claim & local reads, tripping the pre-push_order guard.
    //    Yield must revert state to 'pending' and attempts to 0 (NOT charging
    //    the sole attempt!), so the next tick creates the order cleanly instead
    //    of quarantining it as max_attempts_exceeded.
    let base = s.app.clock.now();
    let mut step_state = s.app.state.clone();
    step_state.clock = Arc::new(StepClock {
        base,
        jump_after_calls: 2,
        jump_secs: lease_secs - timeout_secs,
        calls: AtomicUsize::new(0),
    });
    worker::drive_pushes(&step_state, 10)
        .await
        .expect("fresh push yields before push_order");
    assert_eq!(s.store.pushes(), 0);
    let (push_state, push_attempts): (String, i32) = sqlx::query_as(
        "SELECT state, attempts FROM connector_order_push WHERE pubky_order_id = $1::uuid",
    )
    .bind(&s.order.order_id)
    .fetch_one(&s.app.pool)
    .await
    .expect("push after fresh yield");
    assert_eq!(push_state, "pending");
    assert_eq!(
        push_attempts, 0,
        "unstarted fresh push yield must not consume retry budget at max_attempts = 1"
    );

    s.after(lease_secs - timeout_secs + tick_secs);
    worker::drive_pushes(&s.app.state, 10)
        .await
        .expect("fresh push creates cleanly on next tick");
    assert_eq!(s.store.pushes(), 1);
    assert_eq!(s.push().await.0, "created");

    // 2. Refund mirror with max_attempts = 1: pause inside refunded_total,
    //    advance past (lease - timeout) so the guard before record_refund
    //    yields (ActionOutcome::LeaseExpired). Must restore state = 'pending'
    //    and attempts = 0 so the next tick mirrors the refund cleanly.
    queue_refund(&s, "rf-yield-1", 2_500).await;
    let refund_gate = s.store.open_refunded_total_gate();
    let state_bg = s.app.state.clone();
    let refund_task = tokio::spawn(async move { worker::drive_actions(&state_bg, 10).await });
    refund_gate.entered.notified().await;
    s.after(lease_secs - timeout_secs);
    refund_gate.release.notify_one();
    refund_task
        .await
        .expect("refund yield join")
        .expect("refund yield ok");
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);
    let (act_state, act_attempts): (String, i32) = sqlx::query_as(
        "SELECT state, attempts FROM connector_order_actions WHERE kind = 'refund' LIMIT 1",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("refund action after yield");
    assert_eq!(act_state, "pending");
    assert_eq!(
        act_attempts, 0,
        "refund mirror yield before record_refund must preserve retry budget"
    );

    s.after(tick_secs);
    worker::drive_actions(&s.app.state, 10)
        .await
        .expect("refund mirrors cleanly on next tick");
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 1);

    // 3. Cancel mirror with max_attempts = 1: StepClock trips process_action's
    //    pre-run_action guard. Must restore state = 'pending' and attempts = 0
    //    so the next tick cancels cleanly.
    let cancel_push_id: uuid::Uuid =
        sqlx::query_scalar("SELECT id FROM connector_order_push WHERE pubky_order_id = $1::uuid")
            .bind(&s.order.order_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("push id");
    let cancel_at = s.app.clock.now();
    sqlx::query(
        "INSERT INTO connector_order_actions \
             (id, push_id, kind, action_key, state, payload, attempts, next_attempt_at, \
              source_event_id, created_at, updated_at) \
         VALUES ($1, $2, 'cancel', 'cancel', 'pending', '{\"reason\":\"test\"}'::jsonb, \
                 0, $3, $4, $3, $3)",
    )
    .bind(uuid::Uuid::new_v4())
    .bind(cancel_push_id)
    .bind(cancel_at)
    .bind(uuid::Uuid::new_v4())
    .execute(&s.app.pool)
    .await
    .expect("seed cancel action");
    let mut step_cancel = s.app.state.clone();
    step_cancel.clock = Arc::new(StepClock {
        base: cancel_at,
        jump_after_calls: 2,
        jump_secs: lease_secs - timeout_secs,
        calls: AtomicUsize::new(0),
    });
    worker::drive_actions(&step_cancel, 10)
        .await
        .expect("cancel yield ok");
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 0);
    let (cancel_state, cancel_attempts): (String, i32) = sqlx::query_as(
        "SELECT state, attempts FROM connector_order_actions WHERE kind = 'cancel' LIMIT 1",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("cancel action after yield");
    assert_eq!(cancel_state, "pending");
    assert_eq!(
        cancel_attempts, 0,
        "cancel mirror yield before cancel_order must preserve retry budget"
    );

    s.after(lease_secs - timeout_secs + tick_secs);
    worker::drive_actions(&s.app.state, 10)
        .await
        .expect("cancel runs cleanly on next tick");
    assert_eq!(s.store.cancel_calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn periodic_poll_stock_honors_saved_retry_deadline(pool: PgPool) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    let make_product = |pid: String, vid: String| CatalogProduct {
        provider_product_id: pid.clone(),
        handle: None,
        title: pid,
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid,
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(2),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        for i in 0..55usize {
            catalog.push(make_product(format!("p-{i}"), format!("v-{i}")));
        }
    }

    // Tick 1 pauses at page 50; continuation hits 503 and saves a future
    // retry deadline (`updated_at > now`).
    worker::poll_stock(&s.app.state).await.expect("poll 1");
    *s.store.catalog_fault_at_page.lock().expect("fault lock") = Some((50, CatalogFault::Unknown));
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("continuation records retry deadline");
    *s.store.catalog_fault_at_page.lock().expect("fault lock") = None;

    // Periodic poll_stock running immediately (before the saved retry deadline)
    // MUST skip the connection with 0 provider calls instead of bypassing backoff.
    let calls_before = s.store.catalog_calls.load(Ordering::SeqCst);
    worker::poll_stock(&s.app.state)
        .await
        .expect("periodic poll honors saved retry deadline");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_before,
        "periodic poll_stock must honor saved cursor retry deadline"
    );

    // Once the retry deadline elapses, periodic poll_stock resumes and completes.
    s.after(3_600);
    worker::poll_stock(&s.app.state)
        .await
        .expect("periodic poll resumes after deadline");
    assert!(
        s.store.catalog_calls.load(Ordering::SeqCst) > calls_before,
        "periodic poll_stock resumes once saved retry deadline elapses"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn missing_product_verification_skips_item_rejected_id_and_reconciles_valid_deleted_product(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    let mut second_listing = common::register_listing_command(&s.seller.pubky, "hat_01", 5, 9091);
    second_listing["payload"]["listing_id"] = json!("hat_01");
    let (status, body) = execute(&s.app, &s.seller.token, &second_listing).await;
    assert_eq!(status, StatusCode::OK, "register hat_01: {body}");

    // "-1" sorts lexicographically before "123".
    let (status, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "-1",
                    "provider_variant_id": "var-bad",
                    "sku": "BAD"
                },
                {
                    "listing_id": "hat_01",
                    "variant_id": "",
                    "provider_product_id": "123",
                    "provider_variant_id": "var-123",
                    "sku": "GOOD"
                }
            ]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "save mappings: {body}");

    let make_product = |pid: &str, vid: &str| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(3),
            made_to_order: false,
            image_url: None,
        }],
    };
    // Seed baseline snapshots for both "-1" and "123".
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("-1", "var-bad"),
            make_product("123", "var-123"),
        ];
    }
    worker::poll_stock(&s.app.state).await.expect("seed poll");

    // Multi-page walk where neither "-1" nor deleted "123" appears.
    // Script "-1" to return item-specific ProviderError::Rejected(invalid_product_id).
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("other-1", "v-other-1"),
            make_product("other-2", "v-other-2"),
        ];
    }
    s.store
        .fetch_product_rejected_ids
        .lock()
        .expect("rejected ids lock")
        .push("-1".to_string());

    let calls_before = s.store.fetch_product_calls.load(Ordering::SeqCst);
    worker::poll_stock(&s.app.state)
        .await
        .expect("poll skips rejected -1 and reconciles 123");

    assert_eq!(
        s.store.fetch_product_calls.load(Ordering::SeqCst),
        calls_before + 2,
        "verification loop must continue past rejected '-1' to check valid '123'"
    );
    let bad_removed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_product_changes \
         WHERE connection_id = $1 AND provider_product_id = '-1' \
           AND field_group = 'status' AND state = 'pending'",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("count -1 removals");
    assert_eq!(bad_removed, 0, "rejected '-1' must not be marked removed");

    let good_removed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_product_changes \
         WHERE connection_id = $1 AND provider_product_id = '123' \
           AND field_group = 'status' AND state = 'pending'",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("count 123 removals");
    assert_eq!(
        good_removed, 1,
        "deleted valid product '123' must still be reconciled after skipping rejected '-1'"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn overlapping_unstarted_push_and_action_reclaims_preserve_budget_in_both_orderings_at_max_attempts_one(
    pool: PgPool,
) {
    let mut settings = test_settings();
    settings.max_attempts = 1;
    let lease = settings.lease;
    let lease_secs = i64::try_from(lease.as_secs()).expect("lease secs");
    let tick_secs = i64::try_from(settings.tick.as_secs()).expect("tick secs");
    let s = scenario_with_settings(pool, settings).await;
    settled_consume(&s.app).await;
    let providers = vec!["shopify".to_string()];

    // 1. Fresh push overlapping unstarted claims: Ordering A-then-B AND B-then-A.
    //    Ordering 1 (A releases after B reclaims, BEFORE B yields):
    let claim_a = ledger::claim_next_push(&s.app.pool, s.app.clock.now(), lease, &providers)
        .await
        .expect("claim a")
        .expect("push a");
    assert_eq!((claim_a.row.claim_generation, claim_a.row.attempts), (1, 1));
    s.after(lease_secs + 1);
    let claim_b = ledger::claim_next_push(&s.app.pool, s.app.clock.now(), lease, &providers)
        .await
        .expect("claim b")
        .expect("push b");
    assert_eq!((claim_b.row.claim_generation, claim_b.row.attempts), (2, 1));
    let now = s.app.clock.now();
    let retry_at = now + chrono::Duration::seconds(tick_secs);
    // Stale A yields first -> fenced out by claim_generation.
    assert!(
        !ledger::defer_push_without_attempt(&s.app.pool, &claim_a.row, retry_at, now)
            .await
            .expect("stale a defer")
    );
    // Active B yields unstarted -> refunds attempt 1 -> 0 and returns to pending.
    assert!(
        ledger::defer_push_without_attempt(&s.app.pool, &claim_b.row, retry_at, now)
            .await
            .expect("active b defer")
    );
    assert_eq!(s.push().await.3, 0);

    //    Ordering 2 (B yields unstarted FIRST, then stale A releases):
    s.after(tick_secs);
    let claim_c = ledger::claim_next_push(&s.app.pool, s.app.clock.now(), lease, &providers)
        .await
        .expect("claim c")
        .expect("push c");
    s.after(lease_secs + 1);
    let claim_d = ledger::claim_next_push(&s.app.pool, s.app.clock.now(), lease, &providers)
        .await
        .expect("claim d")
        .expect("push d");
    let now = s.app.clock.now();
    let retry_at = now + chrono::Duration::seconds(tick_secs);
    assert!(
        ledger::release_unstarted_sending_push(&s.app.pool, &claim_d.row, retry_at, now)
            .await
            .expect("active d release sending")
    );
    assert!(
        !ledger::release_unstarted_sending_push(&s.app.pool, &claim_c.row, retry_at, now)
            .await
            .expect("stale c release sending")
    );
    assert_eq!(
        s.push().await.3,
        0,
        "overlapping unstarted push releases must leave attempts == 0 at max_attempts = 1"
    );

    // Push now runs cleanly on its first real attempt (max_attempts = 1).
    s.after(tick_secs);
    worker::drive_pushes(&s.app.state, 10)
        .await
        .expect("real push succeeds with intact budget");
    assert_eq!(s.push().await.0, "created");
    assert_eq!(s.push().await.3, 1);

    // 2. Mirror action overlapping unstarted claims: BOTH orderings at max_attempts = 1.
    queue_refund(&s, "rf-overlap-1", 2_500).await;

    //    Ordering 1 (stale A yields before active B yields):
    let (act_a, _) = ledger::claim_next_action(&s.app.pool, s.app.clock.now(), lease, &providers)
        .await
        .expect("claim act a")
        .expect("act a");
    assert_eq!((act_a.claim_generation, act_a.attempts), (1, 1));
    s.after(lease_secs + 1);
    let (act_b, _) = ledger::claim_next_action(&s.app.pool, s.app.clock.now(), lease, &providers)
        .await
        .expect("claim act b")
        .expect("act b");
    assert_eq!((act_b.claim_generation, act_b.attempts), (2, 1));
    let now = s.app.clock.now();
    let retry_at = now + chrono::Duration::seconds(tick_secs);
    assert!(
        !ledger::defer_action_without_attempt(&s.app.pool, &act_a, retry_at, now)
            .await
            .expect("stale act a")
    );
    assert!(
        ledger::defer_action_without_attempt(&s.app.pool, &act_b, retry_at, now)
            .await
            .expect("active act b")
    );

    //    Ordering 2 (active D yields BEFORE stale C yields):
    s.after(tick_secs);
    let (act_c, _) = ledger::claim_next_action(&s.app.pool, s.app.clock.now(), lease, &providers)
        .await
        .expect("claim act c")
        .expect("act c");
    s.after(lease_secs + 1);
    let (act_d, _) = ledger::claim_next_action(&s.app.pool, s.app.clock.now(), lease, &providers)
        .await
        .expect("claim act d")
        .expect("act d");
    let now = s.app.clock.now();
    let retry_at = now + chrono::Duration::seconds(tick_secs);
    assert!(
        ledger::defer_action_without_attempt(&s.app.pool, &act_d, retry_at, now)
            .await
            .expect("active act d")
    );
    assert!(
        !ledger::defer_action_without_attempt(&s.app.pool, &act_c, retry_at, now)
            .await
            .expect("stale act c")
    );

    let (act_state, act_attempts): (String, i32) = sqlx::query_as(
        "SELECT state, attempts FROM connector_order_actions WHERE kind = 'refund' LIMIT 1",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("action after overlapping releases");
    assert_eq!(
        (act_state.as_str(), act_attempts),
        ("pending", 0),
        "overlapping unstarted action releases must leave attempts == 0 at max_attempts = 1"
    );

    s.after(tick_secs);
    worker::drive_actions(&s.app.state, 10)
        .await
        .expect("real refund mirror succeeds with intact budget");
    let done_state: String = sqlx::query_scalar(
        "SELECT state FROM connector_order_actions WHERE kind = 'refund' LIMIT 1",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("done action");
    assert_eq!(done_state, "done");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn mixed_version_pre_0116_claim_and_settlement_sql_are_fenced_in_both_interleavings(
    pool: PgPool,
) {
    let settings = test_settings();
    let lease = settings.lease;
    let lease_secs = i64::try_from(lease.as_secs()).expect("lease secs");
    let s = scenario_with_settings(pool, settings).await;
    settled_consume(&s.app).await;
    let providers = vec!["shopify".to_string()];

    // === 1. Order push: Pre-0116 claim -> expires -> New 0116+ reclaim -> Pre-0116 settle ===
    let now = s.app.clock.now();
    let (push_id, old_push_attempts): (Uuid, i32) = sqlx::query_as(
        "UPDATE connector_order_push \
         SET state = 'sending', attempts = attempts + 1, lease_until = $1, updated_at = $2 \
         WHERE pubky_order_id = $3::uuid \
         RETURNING id, attempts",
    )
    .bind(now + chrono::Duration::seconds(lease_secs))
    .bind(now)
    .bind(&s.order.order_id)
    .fetch_one(&s.app.pool)
    .await
    .expect("pre-0116 push claim");
    assert_eq!(old_push_attempts, 1);

    s.after(lease_secs + 1);
    let new_push = ledger::claim_next_push(&s.app.pool, s.app.clock.now(), lease, &providers)
        .await
        .expect("new push reclaim")
        .expect("reclaimed push");
    assert_eq!(
        new_push.row.attempts, 2,
        "new claim must bump attempts past pre-0116 worker's attempts = 1 fence"
    );

    // Stale pre-0116 settlement SQL (knows nothing about claim_generation).
    let old_settle = sqlx::query(
        "UPDATE connector_order_push SET state = 'created', external_id = 'ext-stale-old', \
         lease_until = NULL, updated_at = $3 \
         WHERE id = $1 AND state = 'sending' AND attempts = $2",
    )
    .bind(push_id)
    .bind(old_push_attempts)
    .bind(s.app.clock.now())
    .execute(&s.app.pool)
    .await
    .expect("old push settle")
    .rows_affected();
    assert_eq!(
        old_settle, 0,
        "stale pre-0116 worker must be fenced out of new worker's live push claim"
    );

    // Reverse interleaving: New claim -> expires -> Pre-0116 reclaim -> New settle.
    s.after(lease_secs + 1);
    let (old_reclaim_attempts,): (i32,) = sqlx::query_as(
        "UPDATE connector_order_push \
         SET state = 'sending', attempts = attempts + 1, lease_until = $1, updated_at = $2 \
         WHERE id = $3 RETURNING attempts",
    )
    .bind(s.app.clock.now() + chrono::Duration::seconds(lease_secs))
    .bind(s.app.clock.now())
    .bind(push_id)
    .fetch_one(&s.app.pool)
    .await
    .expect("pre-0116 push reclaim");
    assert_eq!(old_reclaim_attempts, 3);
    assert!(
        !ledger::mark_created(
            &s.app.pool,
            &new_push.row,
            "ext-stale-new",
            s.app.clock.now()
        )
        .await
        .expect("stale new settle"),
        "stale new worker must be fenced out after pre-0116 reclaim bumped attempts"
    );
    // Finish push cleanly under current owner (old_reclaim_attempts = 3).
    sqlx::query(
        "UPDATE connector_order_push SET state = 'created', external_id = 'ext-ok', \
         lease_until = NULL WHERE id = $1 AND state = 'sending' AND attempts = $2",
    )
    .bind(push_id)
    .bind(old_reclaim_attempts)
    .execute(&s.app.pool)
    .await
    .expect("finish push");

    // === 2. Mirror action: Both mixed-version interleavings ===
    queue_refund(&s, "rf-mixed-0116", 2_500).await;
    let now = s.app.clock.now();
    let (act_id, old_act_attempts): (Uuid, i32) = sqlx::query_as(
        "UPDATE connector_order_actions \
         SET state = 'sending', attempts = attempts + 1, lease_until = $1, updated_at = $2 \
         WHERE kind = 'refund' RETURNING id, attempts",
    )
    .bind(now + chrono::Duration::seconds(lease_secs))
    .bind(now)
    .fetch_one(&s.app.pool)
    .await
    .expect("pre-0116 action claim");
    assert_eq!(old_act_attempts, 1);

    s.after(lease_secs + 1);
    let (new_act, _) = ledger::claim_next_action(&s.app.pool, s.app.clock.now(), lease, &providers)
        .await
        .expect("new action reclaim")
        .expect("reclaimed action");
    assert_eq!(new_act.attempts, 2);

    let old_act_done = sqlx::query(
        "UPDATE connector_order_actions SET state = 'done', lease_until = NULL, updated_at = $3 \
         WHERE id = $1 AND state = 'sending' AND attempts = $2",
    )
    .bind(act_id)
    .bind(old_act_attempts)
    .bind(s.app.clock.now())
    .execute(&s.app.pool)
    .await
    .expect("stale old action settle")
    .rows_affected();
    assert_eq!(old_act_done, 0);

    s.after(lease_secs + 1);
    sqlx::query(
        "UPDATE connector_order_actions \
         SET state = 'sending', attempts = attempts + 1, lease_until = $1, updated_at = $2 \
         WHERE id = $3",
    )
    .bind(s.app.clock.now() + chrono::Duration::seconds(lease_secs))
    .bind(s.app.clock.now())
    .bind(act_id)
    .execute(&s.app.pool)
    .await
    .expect("pre-0116 action reclaim");
    assert!(
        !ledger::mark_action_done(&s.app.pool, &new_act, s.app.clock.now())
            .await
            .expect("stale new action settle")
    );

    // === 3. Inbound event: Pre-0116 claim -> expires -> New 0116+ reclaim -> Pre-0116 settle ===
    let evt_id = Uuid::new_v4();
    let now = s.app.clock.now();
    sqlx::query(
        "INSERT INTO connector_inbound_events \
         (id, connection_id, provider, provider_event_id, topic, event, state, \
          attempts, next_attempt_at, received_at) \
         VALUES ($1, $2, 'shopify', 'evt-mixed-0116', 'product.updated', $3, 'pending', \
                 1, $4, $4)",
    )
    .bind(evt_id)
    .bind(s.connection)
    .bind(json!({
        "type": "stock_level",
        "provider_product_id": "prod-1",
        "provider_variant_id": "var-1",
        "available": 3
    }))
    .bind(now - chrono::Duration::seconds(lease_secs + 5))
    .execute(&s.app.pool)
    .await
    .expect("seed pre-0116 claimed inbound event");
    sqlx::query("UPDATE connector_inbound_events SET lease_until = $2 WHERE id = $1")
        .bind(evt_id)
        .bind(now - chrono::Duration::seconds(1))
        .execute(&s.app.pool)
        .await
        .expect("expire pre-0116 inbound lease");

    // Simulate new 0116+ claim on expired pre-0116 inbound event (attempts: 1 -> 2, gen: 0 -> 1).
    let (new_evt_gen, new_evt_att): (i64, i32) = sqlx::query_as(
        "UPDATE connector_inbound_events \
         SET claim_generation = claim_generation + 1, \
             attempts = CASE \
                 WHEN lease_until IS NOT NULL AND lease_until <= $2 \
                      AND claim_generation > 0 AND unstarted_claim_attempts = attempts \
                 THEN attempts ELSE attempts + 1 END, \
             unstarted_claim_attempts = CASE \
                 WHEN lease_until IS NOT NULL AND lease_until <= $2 \
                      AND claim_generation > 0 AND unstarted_claim_attempts = attempts \
                 THEN attempts ELSE attempts + 1 END, \
             lease_until = $3 \
         WHERE id = $1 RETURNING claim_generation, attempts",
    )
    .bind(evt_id)
    .bind(now)
    .bind(now + chrono::Duration::seconds(lease_secs))
    .fetch_one(&s.app.pool)
    .await
    .expect("new inbound reclaim");
    assert_eq!((new_evt_gen, new_evt_att), (1, 2));

    let old_evt_settle = sqlx::query(
        "UPDATE connector_inbound_events SET state = 'failed', outcome = 'stale', \
         lease_until = NULL, processed_at = $3 \
         WHERE id = $1 AND state = 'pending' AND attempts = $2",
    )
    .bind(evt_id)
    .bind(1i32)
    .bind(now)
    .execute(&s.app.pool)
    .await
    .expect("old inbound settle")
    .rows_affected();
    assert_eq!(
        old_evt_settle, 0,
        "stale pre-0116 inbound worker must be fenced out of new worker's live claim"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn first_page_transient_429_5xx_and_timeout_preserve_and_defer_stock_refresh_until_completion(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let mut settings = test_settings();
    settings.provider_timeout = Duration::from_millis(150);
    settings.lease = Duration::from_secs(60);
    settings.backoff_base = Duration::from_secs(10);
    let tick_secs = i64::try_from(settings.tick.as_secs()).expect("tick secs");
    let s = scenario_with_settings(pool, settings).await;
    s.store.set_catalog(vec![CatalogProduct {
        provider_product_id: "prod-1".to_string(),
        handle: None,
        title: "Boots".to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: "var-1".to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(9),
            made_to_order: false,
            image_url: None,
        }],
    }]);

    let refresh_requested_at = |pool: &PgPool, conn: Uuid| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, Option<chrono::DateTime<chrono::Utc>>>(
                "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
            )
            .bind(conn)
            .fetch_one(&pool)
            .await
            .expect("stock_refresh_requested_at")
        }
    };

    for (label, fault, wait_secs) in [
        (
            "429_retry_after_zero_clamped_to_tick",
            CatalogFault::RateLimited(Some(Duration::ZERO)),
            tick_secs,
        ),
        (
            "429_retry_after",
            CatalogFault::RateLimited(Some(Duration::from_secs(30))),
            30i64,
        ),
        ("5xx_unknown", CatalogFault::Unknown, 10i64),
        ("timeout_hang", CatalogFault::Hang, 10i64),
    ] {
        // Request a fresh mapping-save stock refresh.
        map_listing(
            &s.app,
            &s.seller,
            s.connection,
            "boots_01",
            "prod-1",
            "var-1",
        )
        .await;
        let requested_before = refresh_requested_at(&s.app.pool, s.connection)
            .await
            .expect("refresh requested");
        *s.store.catalog_fault_at_page.lock().expect("fault lock") = Some((0, fault));

        let calls_before = s.store.catalog_calls.load(Ordering::SeqCst);
        let applied = worker::refresh_requested_stock(&s.app.state)
            .await
            .expect("refresh handles first-page transient error");
        assert_eq!(applied, 0);
        assert_eq!(
            s.store.catalog_calls.load(Ordering::SeqCst),
            calls_before + 1
        );

        // Request MUST be preserved and deferred into the future (not cleared!).
        let deferred = refresh_requested_at(&s.app.pool, s.connection)
            .await
            .unwrap_or_else(|| {
                panic!(
                    "{label}: first-page transient error must NOT clear stock_refresh_requested_at"
                )
            });
        assert!(
            deferred >= requested_before + chrono::Duration::seconds(wait_secs),
            "{label}: refresh must be deferred by at least {wait_secs}s (got {deferred} vs {requested_before})"
        );

        // Immediate tick before backoff elapses makes ZERO provider calls (no tight loop!).
        let calls_mid = s.store.catalog_calls.load(Ordering::SeqCst);
        worker::refresh_requested_stock(&s.app.state)
            .await
            .expect("mid-backoff tick");
        assert_eq!(
            s.store.catalog_calls.load(Ordering::SeqCst),
            calls_mid,
            "{label}: refresh must not tight-loop before backoff elapses"
        );

        // Clear fault, advance past backoff -> refresh completes and ONLY THEN clears request!
        *s.store.catalog_fault_at_page.lock().expect("fault lock") = None;
        s.after(wait_secs + 1);
        worker::refresh_requested_stock(&s.app.state)
            .await
            .expect("retry after backoff succeeds");
        assert_eq!(
            refresh_requested_at(&s.app.pool, s.connection).await,
            None,
            "{label}: stock_refresh_requested_at must clear once walk completes"
        );
    }
    let avail: i64 = sqlx::query_scalar(
        "SELECT available_quantity FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("boots_01 available");
    assert_eq!(avail, 9);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn non_transient_refresh_failures_clear_stock_refresh_without_hot_looping(pool: PgPool) {
    let s = scenario(pool).await;
    let refresh_requested_at = |pool: &PgPool, conn: Uuid| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, Option<chrono::DateTime<chrono::Utc>>>(
                "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
            )
            .bind(conn)
            .fetch_one(&pool)
            .await
            .expect("stock_refresh_requested_at")
        }
    };

    // 1. InvalidCursor (ProviderError::Rejected on page 0) must clear
    //    `stock_refresh_requested_at` so subsequent 2s ticks do not storm the provider.
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_01",
        "prod-1",
        "var-1",
    )
    .await;
    assert!(refresh_requested_at(&s.app.pool, s.connection)
        .await
        .is_some());
    *s.store.catalog_fault_at_page.lock().expect("fault lock") =
        Some((0, CatalogFault::Rejected("missing_scope")));
    let calls_before = s.store.catalog_calls.load(Ordering::SeqCst);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("invalid cursor handled");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_before + 1
    );
    assert_eq!(
        refresh_requested_at(&s.app.pool, s.connection).await,
        None,
        "InvalidCursor must clear stock_refresh_requested_at to prevent a 2s hot loop"
    );
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("second tick is a no-op");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_before + 1
    );

    // 2. Unauthorized clears `stock_refresh_requested_at` (alongside marking status='error').
    *s.store.catalog_fault_at_page.lock().expect("fault lock") =
        Some((0, CatalogFault::Unauthorized));
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_01",
        "prod-1",
        "var-1",
    )
    .await;
    assert!(refresh_requested_at(&s.app.pool, s.connection)
        .await
        .is_some());
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("unauthorized handled");
    assert_eq!(
        refresh_requested_at(&s.app.pool, s.connection).await,
        None,
        "Unauthorized must clear stock_refresh_requested_at"
    );

    // 3. `open_for_call` failure (missing/unreadable credential) clears
    //    `stock_refresh_requested_at` instead of hot-looping every 2 seconds.
    sqlx::query("UPDATE connector_connections SET status = 'connected' WHERE id = $1")
        .bind(s.connection)
        .execute(&s.app.pool)
        .await
        .expect("restore connected status");
    *s.store.catalog_fault_at_page.lock().expect("fault lock") = None;
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_01",
        "prod-1",
        "var-1",
    )
    .await;
    sqlx::query("DELETE FROM connector_credentials WHERE connection_id = $1")
        .bind(s.connection)
        .execute(&s.app.pool)
        .await
        .expect("remove credential to trigger open_for_call error");
    assert!(refresh_requested_at(&s.app.pool, s.connection)
        .await
        .is_some());
    let calls_before_open_err = s.store.catalog_calls.load(Ordering::SeqCst);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("open_for_call error handled");
    assert_eq!(
        refresh_requested_at(&s.app.pool, s.connection).await,
        None,
        "open_for_call failure must clear stock_refresh_requested_at instead of hot-looping"
    );
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_before_open_err
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn catalog_stock_revision_conflict_preserves_cursor_and_refresh_and_retries_on_next_tick(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };

    // Register and map a second listing whose provider product is absent from
    // the catalog so we can assert `observe_removed` does NOT run while a page
    // hits `StockOutcome::Retry("revision_conflict")`.
    let mut second_listing =
        common::register_listing_command(&s.seller.pubky, "missing_01", 2, 9099);
    second_listing["payload"]["listing_id"] = json!("missing_01");
    let (reg_st, reg_bd) = execute(&s.app, &s.seller.token, &second_listing).await;
    assert_eq!(reg_st, StatusCode::OK, "register missing_01: {reg_bd}");
    let (map_st, map_bd) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "prod-1",
                    "provider_variant_id": "var-1"
                },
                {
                    "listing_id": "missing_01",
                    "variant_id": "",
                    "provider_product_id": "prod-missing",
                    "provider_variant_id": "var-missing"
                }
            ]
        }),
    )
    .await;
    assert_eq!(
        map_st,
        StatusCode::OK,
        "map boots_01 + missing_01: {map_bd}"
    );
    // Seed a real baseline snapshot for both `prod-1` and `prod-missing` by
    // completing one initial refresh walk, then remove `prod-missing` so any
    // subsequent completed walk invokes `observe_removed` and emits a pending
    // `status` removal change in `connector_product_changes`.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        catalog.push(make_product("prod-1", "var-1", 10));
        catalog.push(make_product("prod-missing", "var-missing", 2));
    }
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("seed baseline walk");
    // Request a fresh stock refresh for Part A (`refresh_requested_stock`).
    sqlx::query("UPDATE connector_connections SET stock_refresh_requested_at = $2 WHERE id = $1")
        .bind(s.connection)
        .bind(s.app.clock.now())
        .execute(&s.app.pool)
        .await
        .expect("request stock refresh for Part A");

    let avail_boots = |pool: &PgPool, seller: &str| {
        let pool = pool.clone();
        let seller = seller.to_string();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT available_quantity FROM listings \
                 WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
            )
            .bind(seller)
            .fetch_one(&pool)
            .await
            .expect("boots_01 available")
        }
    };
    let refresh_at = |pool: &PgPool, conn: Uuid| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, Option<chrono::DateTime<chrono::Utc>>>(
                "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
            )
            .bind(conn)
            .fetch_one(&pool)
            .await
            .expect("refresh_at")
        }
    };
    let removed_changes = |pool: &PgPool, conn: Uuid| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM connector_product_changes \
                 WHERE connection_id = $1 AND provider_product_id = 'prod-missing' \
                   AND field_group = 'status' AND state = 'pending'",
            )
            .bind(conn)
            .fetch_one(&pool)
            .await
            .expect("removed_changes")
        }
    };

    // Part A: single-page `refresh_requested_stock` hits a concurrent
    // `listings.server_revision` bump between pre-read fence snapshot and write.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        catalog.push(make_product("prod-1", "var-1", 17));
    }
    let avail_before_a = avail_boots(&s.app.pool, &s.seller.pubky).await;
    assert_ne!(avail_before_a, 17);
    let gate_a = s.store.open_catalog_gate(Some(0));
    let state_a = s.app.state.clone();
    let task_a = tokio::spawn(async move { worker::refresh_requested_stock(&state_a).await });
    gate_a.entered.notified().await;

    // Simulate a concurrent listing revision change (e.g., seller/buyer action)
    // after `snapshot_connection_stock_fences` captured `server_revision`.
    sqlx::query(
        "UPDATE listings SET server_revision = server_revision + 1 \
         WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .execute(&s.app.pool)
    .await
    .expect("bump server_revision concurrently");
    gate_a.release.notify_one();
    task_a.await.expect("join refresh A").expect("refresh A Ok");

    assert_eq!(
        avail_boots(&s.app.pool, &s.seller.pubky).await,
        avail_before_a,
        "stale-revision catalog write must not apply"
    );
    assert!(
        refresh_at(&s.app.pool, s.connection)
            .await
            .is_some_and(|at| at > s.app.clock.now()),
        "single-page StockRetry must defer stock_refresh_requested_at instead of clearing it"
    );
    assert_eq!(
        removed_changes(&s.app.pool, s.connection).await,
        0,
        "observe_removed must NOT run when the walk stopped with StockRetry"
    );

    // Next tick re-snapshots `server_revision`, applies stock = 17, clears
    // `stock_refresh_requested_at`, and completes `observe_removed`.
    s.after(10);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("retry refresh A succeeds");
    assert_eq!(avail_boots(&s.app.pool, &s.seller.pubky).await, 17);
    assert_eq!(refresh_at(&s.app.pool, s.connection).await, None);
    assert_eq!(removed_changes(&s.app.pool, s.connection).await, 1);

    // Part B: multi-page walk where the FINAL page (`page 50`) hits a concurrent
    // `server_revision` conflict preserves the cursor AT page `"50"`, does NOT
    // mark complete or run `observe_removed`, and retries cleanly on the next tick.
    sqlx::query(
        "DELETE FROM connector_product_changes \
         WHERE connection_id = $1 AND provider_product_id = 'prod-missing'",
    )
    .bind(s.connection)
    .execute(&s.app.pool)
    .await
    .expect("reset missing changes");
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        for i in 0..50usize {
            catalog.push(make_product(&format!("p-{i}"), &format!("v-{i}"), 1));
        }
        // Place `prod-1/var-1` on the final page (index 50, cursor `"50"`).
        catalog.push(make_product("prod-1", "var-1", 23));
    }
    worker::poll_stock(&s.app.state).await.expect("page 1 walk");
    let cursor_after_p1: Option<Option<String>> = sqlx::query_scalar(
        "SELECT next_page FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_optional(&s.app.pool)
    .await
    .expect("cursor after p1");
    assert_eq!(cursor_after_p1.flatten().as_deref(), Some("50"));

    let gate_b = s.store.open_catalog_gate(Some(50));
    let state_b = s.app.state.clone();
    let task_b = tokio::spawn(async move { worker::continue_pending_stock_walks(&state_b).await });
    gate_b.entered.notified().await;
    sqlx::query(
        "UPDATE listings SET server_revision = server_revision + 1 \
         WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .execute(&s.app.pool)
    .await
    .expect("bump server_revision on page 2");
    gate_b.release.notify_one();
    task_b
        .await
        .expect("join continuation B")
        .expect("continuation B Ok");

    assert_eq!(
        avail_boots(&s.app.pool, &s.seller.pubky).await,
        17,
        "page-2 revision_conflict must leave stock untouched until retry"
    );
    let cursor_row_after_conflict: Option<(Option<String>, chrono::DateTime<chrono::Utc>)> =
        sqlx::query_as(
            "SELECT next_page, updated_at FROM connector_catalog_poll_state \
             WHERE connection_id = $1",
        )
        .bind(s.connection)
        .fetch_optional(&s.app.pool)
        .await
        .expect("cursor after conflict");
    let (saved_cursor, saved_updated_at) = cursor_row_after_conflict
        .expect("page-2 StockRetry must preserve cursor at page 50 instead of clearing it");
    assert_eq!(saved_cursor.as_deref(), Some("50"));
    assert!(
        saved_updated_at > s.app.clock.now(),
        "cursor updated_at must be set in the future to back off before retry"
    );
    assert_eq!(
        removed_changes(&s.app.pool, s.connection).await,
        0,
        "observe_removed must NOT run when page 2 stops with StockRetry"
    );

    // Advance past retry backoff: continuation retries page 2, applies stock = 23,
    // deletes the cursor, and runs `observe_removed`.
    s.after(10);
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("page 2 retry succeeds");
    assert_eq!(avail_boots(&s.app.pool, &s.seller.pubky).await, 23);
    let cursor_after_retry: Option<Option<String>> = sqlx::query_scalar(
        "SELECT next_page FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_optional(&s.app.pool)
    .await
    .expect("cursor after retry");
    assert_eq!(cursor_after_retry, None);
    assert_eq!(removed_changes(&s.app.pool, s.connection).await, 1);

    // Part C: periodic single-page `poll_stock` hitting `revision_conflict`
    // schedules `stock_refresh_requested_at` so the next tick retries promptly
    // rather than waiting a full 15m-24h periodic poll interval.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        catalog.push(make_product("prod-1", "var-1", 31));
    }
    let gate_c = s.store.open_catalog_gate(Some(0));
    let state_c = s.app.state.clone();
    let task_c = tokio::spawn(async move { worker::poll_stock(&state_c).await });
    gate_c.entered.notified().await;
    sqlx::query(
        "UPDATE listings SET server_revision = server_revision + 1 \
         WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .execute(&s.app.pool)
    .await
    .expect("bump server_revision during periodic poll_stock");
    gate_c.release.notify_one();
    task_c
        .await
        .expect("join periodic poll C")
        .expect("periodic poll C Ok");

    assert_eq!(avail_boots(&s.app.pool, &s.seller.pubky).await, 23);
    assert!(
        refresh_at(&s.app.pool, s.connection)
            .await
            .is_some_and(|at| at > s.app.clock.now()),
        "periodic single-page StockRetry must schedule stock_refresh_requested_at for prompt retry"
    );
    s.after(10);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("prompt retry after periodic poll conflict succeeds");
    assert_eq!(avail_boots(&s.app.pool, &s.seller.pubky).await, 31);
    assert_eq!(refresh_at(&s.app.pool, s.connection).await, None);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn verify_missing_fetch_product_stock_retry_during_refresh_requested_stock_reschedules_refresh_instead_of_clearing(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };

    // Register a second listing (`shifted_01`) mapped to `prod-shifted/var-shifted`
    // alongside `boots_01` (`prod-1/var-1`).
    let mut second_listing =
        common::register_listing_command(&s.seller.pubky, "shifted_01", 3, 9101);
    second_listing["payload"]["listing_id"] = json!("shifted_01");
    let (reg_st, reg_bd) = execute(&s.app, &s.seller.token, &second_listing).await;
    assert_eq!(reg_st, StatusCode::OK, "register shifted_01: {reg_bd}");
    let (map_st, map_bd) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "prod-1",
                    "provider_variant_id": "var-1"
                },
                {
                    "listing_id": "shifted_01",
                    "variant_id": "",
                    "provider_product_id": "prod-shifted",
                    "provider_variant_id": "var-shifted"
                }
            ]
        }),
    )
    .await;
    assert_eq!(
        map_st,
        StatusCode::OK,
        "map boots_01 + shifted_01: {map_bd}"
    );

    let avail_shifted = |pool: &PgPool, seller: &str| {
        let pool = pool.clone();
        let seller = seller.to_string();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT available_quantity FROM listings \
                 WHERE seller_pubky = $1 AND listing_id = 'shifted_01'",
            )
            .bind(seller)
            .fetch_one(&pool)
            .await
            .expect("shifted_01 available")
        }
    };
    let refresh_at = |pool: &PgPool, conn: Uuid| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, Option<chrono::DateTime<chrono::Utc>>>(
                "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
            )
            .bind(conn)
            .fetch_one(&pool)
            .await
            .expect("refresh_at")
        }
    };

    // Multi-page catalog (2 pages -> `pages_fetched == 2 > 1` so `verify_missing = true`):
    // Page 0 = `prod-1`, Page 1 = `prod-shifted` (stock = 19).
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        catalog.push(make_product("prod-1", "var-1", 11));
        catalog.push(make_product("prod-shifted", "var-shifted", 19));
    }

    let initial_requested_at = refresh_at(&s.app.pool, s.connection)
        .await
        .expect("replace_mappings requested stock refresh");
    let avail_before = avail_shifted(&s.app.pool, &s.seller.pubky).await;
    assert_ne!(avail_before, 19);

    // Pause page 1 of `refresh_requested_stock`, shift `prod-shifted` back to
    // index 0 (so page 1 returns `p-other` and `prod-shifted` enters
    // `verify_missing` -> `fetch_product`), and pause inside `fetch_product`
    // right after `snapshot_connection_stock_fences` to inject `revision_conflict`!
    let gate_p1 = s.store.open_catalog_gate(Some(1));
    let gate_fetch = s.store.open_fetch_product_gate();
    let state_run = s.app.state.clone();
    let task = tokio::spawn(async move { worker::refresh_requested_stock(&state_run).await });

    gate_p1.entered.notified().await;
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        catalog.push(make_product("prod-shifted", "var-shifted", 19));
        catalog.push(make_product("p-other", "v-other", 1));
    }
    gate_p1.release.notify_one();

    // `verify_missing` now calls `fetch_product("prod-shifted")` AFTER
    // `snapshot_connection_stock_fences`. Bump `shifted_01.server_revision` so
    // `apply_catalog_product` hits `StockOutcome::Retry("revision_conflict")`.
    gate_fetch.entered.notified().await;
    sqlx::query(
        "UPDATE listings SET server_revision = server_revision + 1 \
         WHERE seller_pubky = $1 AND listing_id = 'shifted_01'",
    )
    .bind(&s.seller.pubky)
    .execute(&s.app.pool)
    .await
    .expect("bump shifted_01 server_revision during fetch_product");
    gate_fetch.release.notify_one();

    task.await
        .expect("join refresh_requested_stock")
        .expect("refresh_requested_stock Ok");

    assert_eq!(
        avail_shifted(&s.app.pool, &s.seller.pubky).await,
        avail_before,
        "conflicted verify_missing write must not apply stale revision"
    );
    let rescheduled = refresh_at(&s.app.pool, s.connection)
        .await
        .expect("verify_missing StockRetry must reschedule stock_refresh_requested_at instead of clearing to NULL");
    assert!(
        rescheduled > initial_requested_at && rescheduled > s.app.clock.now(),
        "rescheduled retry timestamp ({rescheduled}) must replace completed request ({initial_requested_at}) in the future"
    );

    // Next tick re-runs `refresh_requested_stock`, sees `prod-shifted` with a
    // fresh revision snapshot, applies stock = 19, and clears the refresh request!
    s.after(10);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("retry refresh succeeds");
    assert_eq!(avail_shifted(&s.app.pool, &s.seller.pubky).await, 19);
    assert_eq!(refresh_at(&s.app.pool, s.connection).await, None);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn terminal_catalog_open_failure_on_due_cursor_retires_cursor_without_hot_looping(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};
    use marketplace_service::connectors::store;

    let s = scenario(pool).await;
    let make_product = |i: usize| CatalogProduct {
        provider_product_id: format!("p-{i}"),
        handle: None,
        title: format!("Product {i}"),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: format!("v-{i}"),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(5),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.clear();
        for i in 0..60 {
            catalog.push(make_product(i));
        }
    }

    // 1. Seed a due multi-page catalog cursor (`next_page = "50"`), then
    //    remove the stored credential while keeping `status = 'connected'` so
    //    `open_for_call` fails terminally on the continuation pass.
    worker::poll_stock(&s.app.state)
        .await
        .expect("seed due catalog cursor");
    let cursor_before: Option<String> = sqlx::query_scalar(
        "SELECT next_page FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_optional(&s.app.pool)
    .await
    .expect("read seeded cursor");
    assert_eq!(cursor_before.as_deref(), Some("50"));
    let gen_before: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen before");

    sqlx::query("DELETE FROM connector_credentials WHERE connection_id = $1")
        .bind(s.connection)
        .execute(&s.app.pool)
        .await
        .expect("delete credential to force open_for_call failure");

    // Continuation pass hits `open_for_call` terminal failure and MUST clear
    // the due cursor and advance `catalog_walk_generation` so subsequent ticks
    // do not hot-loop selecting it every 2 seconds!
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("continuation handles open_for_call failure");

    let cursor_after: Option<Option<String>> = sqlx::query_scalar(
        "SELECT next_page FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_optional(&s.app.pool)
    .await
    .expect("read cursor after open failure");
    assert_eq!(
        cursor_after, None,
        "terminal open_for_call failure must clear due catalog cursor"
    );
    let gen_after: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen after");
    assert!(gen_after > gen_before);
    let due_next = store::connections_with_due_catalog_cursor(&s.app.pool, s.app.clock.now(), 24)
        .await
        .expect("due cursors after terminal stop");
    assert!(
        due_next.is_empty(),
        "subsequent continuation tick must NOT re-select retired cursor"
    );

    // 2. Also verify the missing-provider branch clears a due cursor cleanly!
    sqlx::query(
        "INSERT INTO connector_catalog_poll_state \
         (connection_id, next_page, walk_started_at, seen_product_ids, updated_at, \
          walk_generation, walk_token) \
         VALUES ($1, '50', $2, ARRAY[]::text[], $2, $3, $4)",
    )
    .bind(s.connection)
    .bind(s.app.clock.now())
    .bind(gen_after)
    .bind(Uuid::new_v4())
    .execute(&s.app.pool)
    .await
    .expect("seed second due cursor");
    // Switch provider column to `'woocommerce'` while TestApp only registers `'shopify'`.
    sqlx::query("UPDATE connector_connections SET provider = 'woocommerce' WHERE id = $1")
        .bind(s.connection)
        .execute(&s.app.pool)
        .await
        .expect("switch to unregistered provider");

    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("continuation handles missing provider");
    let due_after_missing =
        store::connections_with_due_catalog_cursor(&s.app.pool, s.app.clock.now(), 24)
            .await
            .expect("due cursors after missing provider");
    assert!(
        due_after_missing.is_empty(),
        "missing provider terminal_stop must retire due cursor so ticks do not hot-loop"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn retry_push_preserves_monotonic_attempts_and_blocks_mixed_version_aba_for_pushes_and_actions(
    pool: PgPool,
) {
    let mut settings = test_settings();
    settings.max_attempts = 2;
    let s = scenario_with_settings(pool, settings).await;
    settled_consume(&s.app).await;
    let order_uuid: Uuid = s.order.order_id.parse().expect("order id");

    // 1. Simulate a pre-0116 worker claiming the push (`attempts = 1`) and
    //    stalling past its lease.
    let t0 = s.app.clock.now();
    let push_id: Uuid = sqlx::query_scalar(
        "UPDATE connector_order_push \
         SET state = 'sending', attempts = attempts + 1, lease_until = $2, updated_at = $3 \
         WHERE pubky_order_id = $1 RETURNING id",
    )
    .bind(order_uuid)
    .bind(t0 + chrono::Duration::seconds(30))
    .bind(t0)
    .fetch_one(&s.app.pool)
    .await
    .expect("legacy worker claims push with attempts=1");

    // 2. Lease expires; a new 0116+ worker reclaims (`attempts = 2`) and
    //    quarantines the push on repeated transient errors. Also seed a parked
    //    cancel action whose earlier attempt was `attempts = 1` before quarantine.
    s.app.clock.advance_seconds(60);
    s.store.script(PushScript::UnknownWithoutCreate);
    worker::drive_pushes(&s.app.state, 5)
        .await
        .expect("new worker reclaims and quarantines push");
    assert_eq!(s.push().await.0, "quarantined");
    let (pre_retry_attempts, pre_retry_floor): (i32, i32) =
        sqlx::query_as("SELECT attempts, attempt_floor FROM connector_order_push WHERE id = $1")
            .bind(push_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("pre-retry push attempts");
    assert_eq!(pre_retry_attempts, 2);
    assert_eq!(pre_retry_floor, 0);

    let action_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO connector_order_actions \
             (id, push_id, kind, action_key, state, quarantine_reason, payload, \
              attempts, attempt_floor, claim_generation, next_attempt_at, \
              created_at, updated_at) \
         VALUES ($1, $2, 'cancel', 'cancel', 'quarantined', 'push_quarantined', '{}'::jsonb, \
                 1, 0, 1, $3, $3, $3)",
    )
    .bind(action_id)
    .bind(push_id)
    .bind(s.app.clock.now())
    .execute(&s.app.pool)
    .await
    .expect("seed parked cancel action at attempts=1");

    // 3. Seller triggers `retry_push`: API view reports `attempts == 0` (fresh
    //    retry cycle), while DB keeps `attempts` strictly monotonic (`3`, floor `3`
    //    on push; `2`, floor `2` on action) so `attempts = 1` or `2` is NEVER reused!
    let retried = ledger::retry_push(&s.app.pool, s.connection, order_uuid, s.app.clock.now())
        .await
        .expect("retry_push");
    let ledger::RetryOutcome::Queued(view) = retried else {
        panic!("expected Queued, got {retried:?}");
    };
    assert_eq!(
        view.attempts, 0,
        "seller view resets effective attempts to 0"
    );
    assert_eq!(view.actions[0].attempts, 0);

    let (post_retry_attempts, post_retry_floor): (i32, i32) =
        sqlx::query_as("SELECT attempts, attempt_floor FROM connector_order_push WHERE id = $1")
            .bind(push_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("post-retry push attempts");
    assert_eq!(post_retry_attempts, 3);
    assert_eq!(post_retry_floor, 3);

    // 4. New worker claims the retried push (`attempts = 4`, effective = 1).
    let providers = vec!["shopify".to_string()];
    let claimed = ledger::claim_due_pushes(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(60),
        &providers,
        5,
    )
    .await
    .expect("claim retried push");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].row.attempts, 4);
    assert_eq!(claimed[0].row.effective_attempts(), 1);

    // 5. Stalled pre-0116 worker from Step 1 wakes up and runs its exact legacy
    //    completion SQL (`WHERE id = $1 AND state = 'sending' AND attempts = 1`,
    //    and likewise for `attempts = 2`): MUST match 0 rows!
    for stale_attempts in [1_i32, 2_i32] {
        let legacy_rows = sqlx::query(
            "UPDATE connector_order_push SET state = 'created', external_id = 'ext-stale-dup', \
             lease_until = NULL, last_error = NULL, updated_at = $3 \
             WHERE id = $1 AND state = 'sending' AND attempts = $2",
        )
        .bind(push_id)
        .bind(stale_attempts)
        .bind(s.app.clock.now())
        .execute(&s.app.pool)
        .await
        .expect("execute legacy push completion SQL")
        .rows_affected();
        assert_eq!(
            legacy_rows, 0,
            "stalled pre-0116 push completion (attempts={stale_attempts}) MUST NOT match retried claim"
        );
    }

    // 6. New worker completes the push cleanly (`ext-real-1`), then claims the
    //    cancel action (`attempts = 3`, effective = 1): stalled pre-0116 action
    //    completion (`WHERE state = 'sending' AND attempts = 1`) MUST ALSO match 0 rows!
    assert!(ledger::mark_created(
        &s.app.pool,
        &claimed[0].row,
        "ext-real-1",
        s.app.clock.now()
    )
    .await
    .expect("new worker marks created"));
    let claimed_actions = ledger::claim_due_actions(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(60),
        &providers,
        5,
    )
    .await
    .expect("claim retried cancel action");
    assert_eq!(claimed_actions.len(), 1);
    assert_eq!(claimed_actions[0].0.attempts, 3);
    assert_eq!(claimed_actions[0].0.effective_attempts(), 1);

    let legacy_action_rows = sqlx::query(
        "UPDATE connector_order_actions SET state = 'done', lease_until = NULL, \
         last_error = NULL, updated_at = $2 \
         WHERE id = $1 AND state = 'sending' AND attempts = 1",
    )
    .bind(action_id)
    .bind(s.app.clock.now())
    .execute(&s.app.pool)
    .await
    .expect("execute legacy action completion SQL")
    .rows_affected();
    assert_eq!(
        legacy_action_rows, 0,
        "stalled pre-0116 action completion (attempts=1) MUST NOT match retried action claim"
    );
    assert!(
        ledger::mark_action_done(&s.app.pool, &claimed_actions[0].0, s.app.clock.now())
            .await
            .expect("new worker completes action")
    );
    assert_eq!(s.push().await.1.as_deref(), Some("ext-real-1"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn no_cursor_periodic_poll_and_refresh_honor_stored_retry_deadline_on_same_tick(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let mut settings = test_settings();
    settings.backoff_base = Duration::from_secs(10);
    let s = scenario_with_settings(pool, settings).await;
    s.store.set_catalog(vec![CatalogProduct {
        provider_product_id: "prod-1".to_string(),
        handle: None,
        title: "Boots".to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: "var-1".to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(7),
            made_to_order: false,
            image_url: None,
        }],
    }]);

    // Case A: requested refresh gets 429 Retry-After: 30s on page 1 (no saved
    // cursor); periodic poll on the SAME tick (without advancing clock) MUST
    // NOT issue a second catalog request before the deadline elapses.
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_01",
        "prod-1",
        "var-1",
    )
    .await;
    *s.store.catalog_fault_at_page.lock().expect("fault lock") =
        Some((0, CatalogFault::RateLimited(Some(Duration::from_secs(30)))));

    let calls_start = s.store.catalog_calls.load(Ordering::SeqCst);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("refresh records page-1 429 deadline");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_start + 1,
        "refresh issues exactly 1 request before hitting 429"
    );

    // Same tick, clock unchanged: periodic poll AND refresh MUST make 0 calls.
    worker::poll_stock(&s.app.state)
        .await
        .expect("same-tick periodic poll skips active retry deadline");
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("same-tick refresh skips active retry deadline");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_start + 1,
        "periodic poll on the same tick must honor no-cursor retry deadline"
    );

    // 1 second before deadline: still 0 extra requests.
    s.after(29);
    worker::poll_stock(&s.app.state)
        .await
        .expect("pre-deadline periodic poll skips");
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("pre-deadline refresh skips");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_start + 1,
        "provider must not be called before retry deadline elapses"
    );

    // Once the deadline elapses, retry succeeds and clears retry state.
    *s.store.catalog_fault_at_page.lock().expect("fault lock") = None;
    s.after(1);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("refresh succeeds after deadline");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_start + 2
    );

    // Case B: periodic poll hits page-1 429 while a mapping-save refresh is
    // already due; neither refresh nor periodic poll may issue a second call
    // until the deadline elapses.
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_01",
        "prod-1",
        "var-1",
    )
    .await;
    *s.store.catalog_fault_at_page.lock().expect("fault lock") =
        Some((0, CatalogFault::RateLimited(Some(Duration::from_secs(45)))));
    let calls_b = s.store.catalog_calls.load(Ordering::SeqCst);
    worker::poll_stock(&s.app.state)
        .await
        .expect("periodic poll records page-1 429 deadline");
    assert_eq!(s.store.catalog_calls.load(Ordering::SeqCst), calls_b + 1);

    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("same-tick refresh honors periodic 429 deadline");
    worker::poll_stock(&s.app.state)
        .await
        .expect("same-tick second periodic poll honors deadline");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        calls_b + 1,
        "refresh_requested_stock and poll_stock must honor connection catalog_retry_after"
    );

    *s.store.catalog_fault_at_page.lock().expect("fault lock") = None;
    s.after(45);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("refresh completes once deadline passes");
    assert_eq!(s.store.catalog_calls.load(Ordering::SeqCst), calls_b + 2);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn missing_product_verification_uses_product_scoped_stock_fences(pool: PgPool) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};
    use marketplace_service::connectors::store as connector_store;

    let s = scenario(pool).await;
    for (listing_id, seq) in [("hat_01", 9121_u64), ("scarf_01", 9122_u64)] {
        let mut cmd = common::register_listing_command(&s.seller.pubky, listing_id, 5, seq);
        cmd["payload"]["listing_id"] = json!(listing_id);
        let (st, body) = execute(&s.app, &s.seller.token, &cmd).await;
        assert_eq!(st, StatusCode::OK, "register {listing_id}: {body}");
    }
    let (st, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "prod-1",
                    "provider_variant_id": "var-1"
                },
                {
                    "listing_id": "hat_01",
                    "variant_id": "",
                    "provider_product_id": "prod-2",
                    "provider_variant_id": "var-2"
                },
                {
                    "listing_id": "scarf_01",
                    "variant_id": "",
                    "provider_product_id": "prod-3",
                    "provider_variant_id": "var-3"
                }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "save 3 mappings: {body}");

    // 1. Direct verification of `snapshot_product_stock_fences`: returns ONLY
    //    the requested product's mapping(s) and listing revision, while still
    //    returning the authoritative `walk_generation` even for unmapped IDs.
    let conn_gen: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("walk generation");

    let scoped = connector_store::snapshot_product_stock_fences(
        &s.app.pool,
        s.connection,
        &s.seller.pubky,
        "prod-2",
    )
    .await
    .expect("product-scoped fences");
    assert_eq!(scoped.walk_generation, Some(conn_gen));
    assert_eq!(
        scoped.mappings.len(),
        1,
        "product-scoped snapshot must load ONLY the target product's mappings"
    );
    assert!(scoped
        .mappings
        .contains_key(&("prod-2".to_string(), "var-2".to_string())));
    assert!(!scoped
        .mappings
        .contains_key(&("prod-1".to_string(), "var-1".to_string())));
    assert!(!scoped
        .mappings
        .contains_key(&("prod-3".to_string(), "var-3".to_string())));
    assert_eq!(scoped.listing_revisions.len(), 1);
    assert!(scoped.listing_revisions.contains_key("hat_01"));

    let unmapped = connector_store::snapshot_product_stock_fences(
        &s.app.pool,
        s.connection,
        &s.seller.pubky,
        "prod-not-mapped",
    )
    .await
    .expect("unmapped product-scoped fences");
    assert_eq!(unmapped.walk_generation, Some(conn_gen));
    assert!(unmapped.mappings.is_empty());
    assert!(unmapped.listing_revisions.is_empty());

    // 2. End-to-end check: during missing-product verification, walk
    //    supersession (`catalog_walk_generation` bump) yields immediately.
    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-1", "var-1", 10),
            make_product("prod-2", "var-2", 22),
            make_product("prod-3", "var-3", 30),
        ];
    }
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("seed baseline");

    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-1", "var-1", 10),
            make_product("prod-3", "var-3", 30),
        ];
    }
    let gate_p1 = s.store.open_catalog_gate(Some(1));
    let state_run = s.app.state.clone();
    let task = tokio::spawn(async move { worker::poll_stock(&state_run).await });
    gate_p1.entered.notified().await;
    sqlx::query(
        "UPDATE connector_connections \
         SET catalog_walk_generation = catalog_walk_generation + 1 WHERE id = $1",
    )
    .bind(s.connection)
    .execute(&s.app.pool)
    .await
    .expect("bump walk generation");
    let fetch_before = s.store.fetch_product_calls.load(Ordering::SeqCst);
    gate_p1.release.notify_one();
    task.await.expect("join").expect("poll yields cleanly");
    assert_eq!(
        s.store.fetch_product_calls.load(Ordering::SeqCst),
        fetch_before,
        "product-scoped snapshot detects walk supersession before calling fetch_product"
    );

    // 3. Quantitative runtime proof inside `worker::poll_stock`: with 40
    //    mapped products and 20 missing products verified via `fetch_product`,
    //    product-scoped snapshots read O(missing) tuples from
    //    `connector_variant_map` (~20-80), NOT O(mapped * missing) (~800+).
    let mut bulk_mappings = Vec::with_capacity(40);
    let mut bulk_catalog = Vec::with_capacity(40);
    for idx in 0..40usize {
        let lid = format!("bulk_{idx:02}");
        let pid = format!("bulk-prod-{idx:02}");
        let vid = format!("bulk-var-{idx:02}");
        let mut cmd = common::register_listing_command(&s.seller.pubky, &lid, 5, 9300 + idx as u64);
        cmd["payload"]["listing_id"] = json!(lid);
        let (reg_st, reg_body) = execute(&s.app, &s.seller.token, &cmd).await;
        assert_eq!(reg_st, StatusCode::OK, "register {lid}: {reg_body}");
        bulk_mappings.push(json!({
            "listing_id": lid,
            "variant_id": "",
            "provider_product_id": pid,
            "provider_variant_id": vid
        }));
        bulk_catalog.push(make_product(&pid, &vid, 5));
    }
    let (map_st, map_body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({ "mappings": bulk_mappings }),
    )
    .await;
    assert_eq!(map_st, StatusCode::OK, "map 40 bulk products: {map_body}");
    let bulk_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*s.app.pool.connect_options()).clone())
        .await
        .expect("connect dedicated 1-conn pool");
    sqlx::query("SET enable_seqscan = off")
        .execute(&bulk_pool)
        .await
        .expect("force production index plan on measurement conn");
    let mut bulk_state = s.app.state.clone();
    bulk_state.pool = bulk_pool.clone();

    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = bulk_catalog;
    }
    worker::refresh_requested_stock(&bulk_state)
        .await
        .expect("seed 40 baseline snapshots");
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(&bulk_pool)
        .await
        .expect("schedule pre-stats flush");
    sqlx::query("SELECT 1")
        .execute(&bulk_pool)
        .await
        .expect("complete pre-stats flush");

    // 2-page catalog with 2 unrelated products so all 40 mapped products enter
    // missing-product verification.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("other-1", "v-other-1", 1),
            make_product("other-2", "v-other-2", 1),
        ];
    }

    sqlx::raw_sql(
        "ANALYZE connector_connections; ANALYZE connector_variant_map; ANALYZE listings;",
    )
    .execute(&bulk_pool)
    .await
    .expect("analyze tables for production index plan");
    sqlx::query("SELECT pg_stat_clear_snapshot()")
        .execute(&bulk_pool)
        .await
        .expect("clear stat snapshot");
    let fetches_before: i64 = sqlx::query_scalar(
        "SELECT COALESCE(idx_tup_fetch, 0) \
         FROM pg_stat_user_tables WHERE relname = 'connector_variant_map'",
    )
    .fetch_one(&bulk_pool)
    .await
    .expect("fetches before");

    worker::poll_stock(&bulk_state).await.expect("bulk poll ok");
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(&bulk_pool)
        .await
        .expect("schedule stats flush");
    sqlx::query("SELECT 1")
        .execute(&bulk_pool)
        .await
        .expect("complete stats flush");
    sqlx::query("SELECT pg_stat_clear_snapshot()")
        .execute(&bulk_pool)
        .await
        .expect("clear stat snapshot");
    let fetches_after: i64 = sqlx::query_scalar(
        "SELECT COALESCE(idx_tup_fetch, 0) \
         FROM pg_stat_user_tables WHERE relname = 'connector_variant_map'",
    )
    .fetch_one(&bulk_pool)
    .await
    .expect("fetches after");
    drop(bulk_state);
    bulk_pool.close().await;
    let delta = fetches_after - fetches_before;
    assert!(
        delta > 0 && delta < 500,
        "40 product-scoped verifications on a 40-mapping shop should index-fetch O(missing) tuples (<500), got {delta}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn claim_next_action_skips_locked_action_and_claims_other_store_without_blocking(
    pool: PgPool,
) {
    let s = scenario(pool).await;
    s.pass().await;
    assert_eq!(s.push().await.0, "created");

    let seller_b = new_actor(&s.app).await;
    let buyer_b = new_actor(&s.app).await;
    let conn_b = connect_shop(&s.app, &seller_b, "store-b.test-store.example").await;
    let order_b = create_paid_order(&s.app, &seller_b, &buyer_b).await;
    map_listing(&s.app, &seller_b, conn_b, "boots_01", "prod-b", "var-b").await;
    s.pass().await;
    assert_eq!(
        push_state(&s.app.pool, &order_b.order_id).await.0,
        "created"
    );

    let push_a: Uuid =
        sqlx::query_scalar("SELECT id FROM connector_order_push WHERE connection_id = $1 LIMIT 1")
            .bind(s.connection)
            .fetch_one(&s.app.pool)
            .await
            .expect("push A");
    let push_b: Uuid =
        sqlx::query_scalar("SELECT id FROM connector_order_push WHERE connection_id = $1 LIMIT 1")
            .bind(conn_b)
            .fetch_one(&s.app.pool)
            .await
            .expect("push B");

    let now = s.app.clock.now();
    let action_a = Uuid::new_v4();
    let action_b = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO connector_order_actions \
         (id, push_id, kind, action_key, state, payload, attempts, next_attempt_at, created_at, updated_at) \
         VALUES \
           ($1, $2, 'refund', 'ref-a', 'pending', '{}'::jsonb, 0, $5, $5, $5), \
           ($3, $4, 'refund', 'ref-b', 'pending', '{}'::jsonb, 0, $6, $6, $6)",
    )
    .bind(action_a)
    .bind(push_a)
    .bind(action_b)
    .bind(push_b)
    .bind(now - chrono::Duration::seconds(30))
    .bind(now - chrono::Duration::seconds(5))
    .execute(&s.app.pool)
    .await
    .expect("insert pending actions on both stores");

    // Hold ONLY Store A's pending action in a concurrent transaction
    // (simulating `on_refund_reversed` locking the pending action while Store
    // A's parent push row remains unlocked).
    let mut reversal_tx = s.app.pool.begin().await.expect("begin reversal tx");
    sqlx::query("SELECT id FROM connector_order_actions WHERE id = $1 FOR UPDATE")
        .bind(action_a)
        .fetch_one(&mut *reversal_tx)
        .await
        .expect("lock Store A action only");

    // Install a test-only AFTER UPDATE trigger on Store B's action that waits
    // on an advisory lock held by `pause_tx`. That pauses `claim_next_action`'s
    // transaction AFTER skipping Store A (and rolling back its savepoint) and
    // AFTER updating Store B, but BEFORE `tx.commit()`, so we can check with
    // `NOWAIT` whether `push_a`'s row lock was genuinely released before commit.
    const PAUSE_LOCK_CLASS: i32 = 7237;
    let pause_lock_obj: i32 =
        sqlx::query_scalar("SELECT (hashtext(current_database()) & 2147483647)")
            .fetch_one(&s.app.pool)
            .await
            .expect("database-scoped advisory lock id");
    let trigger_sql = format!(
        "CREATE OR REPLACE FUNCTION test_pause_claim_action_b() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
             IF NEW.id = '{action_b}'::uuid THEN \
                 PERFORM pg_advisory_xact_lock({PAUSE_LOCK_CLASS}, {pause_lock_obj}); \
             END IF; \
             RETURN NEW; \
         END; $$; \
         DROP TRIGGER IF EXISTS test_pause_claim_action_b_trg ON connector_order_actions; \
         CREATE TRIGGER test_pause_claim_action_b_trg \
         AFTER UPDATE ON connector_order_actions \
         FOR EACH ROW EXECUTE FUNCTION test_pause_claim_action_b();"
    );
    sqlx::raw_sql(&trigger_sql)
        .execute(&s.app.pool)
        .await
        .expect("install pre-commit pause trigger");

    let mut pause_tx = s.app.pool.begin().await.expect("begin pause tx");
    sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
        .bind(PAUSE_LOCK_CLASS)
        .bind(pause_lock_obj)
        .execute(&mut *pause_tx)
        .await
        .expect("hold advisory lock to pause claiming tx before commit");

    // `claim_next_action` MUST skip locked action A immediately (without
    // waiting), roll back its savepoint on push A, and move on to claim
    // Store B's ready action B where our trigger pauses it before commit.
    let providers = vec!["shopify".to_string()];
    let lease = Duration::from_secs(60);
    let claim_pool = s.app.pool.clone();
    let claim_providers = providers.clone();
    let claim_task = tokio::spawn(async move {
        ledger::claim_next_action(&claim_pool, now, lease, &claim_providers).await
    });

    // Wait deterministically until `claim_next_action`'s transaction is paused
    // on the advisory lock inside the trigger (still uncommitted).
    let paused = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_locks \
                     WHERE locktype = 'advisory' \
                       AND classid = $1::oid \
                       AND objid = $2::oid \
                       AND NOT granted \
                 )",
            )
            .bind(PAUSE_LOCK_CLASS)
            .bind(pause_lock_obj)
            .fetch_one(&s.app.pool)
            .await
            .expect("query pg_locks");
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        paused.is_ok(),
        "claim_next_action must skip locked action A and reach action B without blocking"
    );

    // Sanity check: `claim_next_action`'s transaction is genuinely still open
    // and uncommitted because `push_b` cannot be locked with `NOWAIT` (55P03).
    let mut probe_tx = s.app.pool.begin().await.expect("begin probe tx");
    let push_b_err =
        sqlx::query("SELECT id FROM connector_order_push WHERE id = $1 FOR NO KEY UPDATE NOWAIT")
            .bind(push_b)
            .fetch_one(&mut *probe_tx)
            .await
            .expect_err("push_b must still be locked by the uncommitted claiming tx");
    assert_eq!(
        push_b_err
            .as_database_error()
            .and_then(|err| err.code())
            .as_deref(),
        Some("55P03"),
        "expected lock_not_available (55P03) on push_b while claiming tx is uncommitted, got {push_b_err:?}"
    );
    probe_tx.rollback().await.expect("rollback probe tx");

    // Pre-commit deadlock-safety proof: while `claim_next_action`'s transaction
    // is STILL UNCOMMITTED and `reversal_tx` holds `action_a`, locking `push_a`
    // with `FOR NO KEY UPDATE NOWAIT` from `reversal_tx` succeeds immediately
    // ONLY because `ROLLBACK TO SAVEPOINT claim_action_try` released `push_a`
    // before commit (deleting the savepoint rollback fails here with 55P03).
    sqlx::query("SELECT id FROM connector_order_push WHERE id = $1 FOR NO KEY UPDATE NOWAIT")
        .bind(push_a)
        .fetch_one(&mut *reversal_tx)
        .await
        .expect("push_a lock must already be released by savepoint rollback before commit");

    // Release the pre-commit pause so `claim_next_action` commits cleanly.
    pause_tx.commit().await.expect("release pause lock");
    let claimed = tokio::time::timeout(Duration::from_secs(2), claim_task)
        .await
        .expect("claim_next_action finishes after pause release")
        .expect("claim task joined")
        .expect("claim_next_action query ok")
        .expect("Store B's ready action must be claimed");
    assert_eq!(claimed.0.id, action_b);
    assert_eq!(claimed.1.id, push_b);

    // Calling `claim_due_actions` while action_a + push_a are locked returns
    // empty immediately without blocking.
    let none_claimed = tokio::time::timeout(
        Duration::from_secs(2),
        ledger::claim_due_actions(&s.app.pool, now, lease, &providers, 4),
    )
    .await
    .expect("claim_due_actions does not block when only locked action remains")
    .expect("claim_due_actions ok");
    assert!(none_claimed.is_empty());

    // Release reversal_tx: now Store A's action A becomes claimable cleanly.
    reversal_tx.commit().await.expect("commit reversal tx");
    sqlx::raw_sql(
        "DROP TRIGGER IF EXISTS test_pause_claim_action_b_trg ON connector_order_actions; \
         DROP FUNCTION IF EXISTS test_pause_claim_action_b();",
    )
    .execute(&s.app.pool)
    .await
    .expect("drop pre-commit pause trigger");
    let claimed_a = ledger::claim_next_action(&s.app.pool, now, lease, &providers)
        .await
        .expect("claim A ok")
        .expect("action A claimed after release");
    assert_eq!(claimed_a.0.id, action_a);
    assert_eq!(claimed_a.1.id, push_a);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn missing_product_verification_persists_and_resumes_remaining_ids_after_rate_limit(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    for (listing_id, seq) in [
        ("item_b", 9201_u64),
        ("item_c", 9202_u64),
        ("item_d", 9203_u64),
    ] {
        let mut cmd = common::register_listing_command(&s.seller.pubky, listing_id, 5, seq);
        cmd["payload"]["listing_id"] = json!(listing_id);
        let (st, body) = execute(&s.app, &s.seller.token, &cmd).await;
        assert_eq!(st, StatusCode::OK, "register {listing_id}: {body}");
    }
    let (st, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "prod-a",
                    "provider_variant_id": "var-a"
                },
                {
                    "listing_id": "item_b",
                    "variant_id": "",
                    "provider_product_id": "prod-b",
                    "provider_variant_id": "var-b"
                },
                {
                    "listing_id": "item_c",
                    "variant_id": "",
                    "provider_product_id": "prod-c",
                    "provider_variant_id": "var-c"
                },
                {
                    "listing_id": "item_d",
                    "variant_id": "",
                    "provider_product_id": "prod-d",
                    "provider_variant_id": "var-d"
                }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "save 4 mappings: {body}");

    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-a", "var-a", 4),
            make_product("prod-b", "var-b", 4),
            make_product("prod-c", "var-c", 4),
            make_product("prod-d", "var-d", 4),
        ];
    }
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("seed baseline walk");

    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("other-1", "v-other-1", 1),
            make_product("other-2", "v-other-2", 1),
        ];
    }
    sqlx::query("UPDATE connector_connections SET stock_refresh_requested_at = $2 WHERE id = $1")
        .bind(s.connection)
        .bind(s.app.clock.now())
        .execute(&s.app.pool)
        .await
        .expect("request stock refresh");
    s.store
        .fetch_product_called_ids
        .lock()
        .expect("called ids lock")
        .clear();
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map lock")
        .insert("prod-b".to_string(), FetchProductFault::RateLimited);

    let catalog_calls_before_p1 = s.store.catalog_calls.load(Ordering::SeqCst);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("pass 1 verifies prod-a then hits 429 on prod-b");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        catalog_calls_before_p1 + 2,
        "initial multi-page walk fetched 2 catalog pages"
    );
    assert_eq!(
        *s.store
            .fetch_product_called_ids
            .lock()
            .expect("called ids lock"),
        vec!["prod-a".to_string(), "prod-b".to_string()],
        "pass 1 checked prod-a then stopped on prod-b 429"
    );

    let pending_ids: Vec<String> = sqlx::query_scalar(
        "SELECT pending_missing_product_ids FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("persisted pending_missing_product_ids");
    assert_eq!(
        pending_ids,
        vec![
            "prod-b".to_string(),
            "prod-c".to_string(),
            "prod-d".to_string()
        ],
        "already-verified prod-a must not be retained; remaining IDs must be persisted in order"
    );
    let refresh_after_p1: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("refresh after pass 1");
    assert!(
        refresh_after_p1.is_some_and(|at| at >= s.app.clock.now() + chrono::Duration::seconds(30)),
        "requested refresh must be retained and deferred past Retry-After, got {refresh_after_p1:?}"
    );

    // Before the 30s Retry-After deadline elapses, ALL entry points must make
    // ZERO provider calls (no catalog restart, no early fetch_product retry).
    let cat_mid = s.store.catalog_calls.load(Ordering::SeqCst);
    let fetch_mid = s.store.fetch_product_calls.load(Ordering::SeqCst);
    s.after(29);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("pre-deadline refresh");
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("pre-deadline continue");
    worker::poll_stock(&s.app.state)
        .await
        .expect("pre-deadline poll");
    assert_eq!(s.store.catalog_calls.load(Ordering::SeqCst), cat_mid);
    assert_eq!(
        s.store.fetch_product_calls.load(Ordering::SeqCst),
        fetch_mid
    );

    // Pass 2 after +30s: `prod-b` is confirmed removed, `prod-c` is actually
    // live (shifted across page boundaries, stock = 17), and `prod-d` hits a
    // second 429. Must NOT restart catalog pages and must NOT re-check `prod-a`.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        catalog.push(make_product("prod-c", "var-c", 17));
    }
    {
        let mut faults = s
            .store
            .fetch_product_fault_for_id
            .lock()
            .expect("fault map lock");
        faults.remove("prod-b");
        faults.insert("prod-d".to_string(), FetchProductFault::RateLimited);
    }
    s.store
        .fetch_product_called_ids
        .lock()
        .expect("called ids lock")
        .clear();
    s.after(1);
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("pass 2 resumes remaining IDs from prod-b");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        cat_mid,
        "resuming verification must make ZERO list_catalog calls (no restart from page 1)"
    );
    assert_eq!(
        *s.store
            .fetch_product_called_ids
            .lock()
            .expect("called ids lock"),
        vec![
            "prod-b".to_string(),
            "prod-c".to_string(),
            "prod-d".to_string()
        ],
        "pass 2 must skip already-verified prod-a and stop on prod-d 429"
    );
    let pending_after_p2: Vec<String> = sqlx::query_scalar(
        "SELECT pending_missing_product_ids FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("remaining after pass 2");
    assert_eq!(pending_after_p2, vec!["prod-d".to_string()]);
    let item_c_avail: i64 = sqlx::query_scalar(
        "SELECT available_quantity FROM listings WHERE seller_pubky = $1 AND listing_id = 'item_c'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("item_c stock");
    assert_eq!(item_c_avail, 17, "live shifted prod-c applied on resume");

    // Pass 3 after second +30s deadline: finishes ONLY `prod-d`, clears poll
    // state and deferred refresh cleanly.
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map lock")
        .clear();
    s.store
        .fetch_product_called_ids
        .lock()
        .expect("called ids lock")
        .clear();
    s.after(30);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("pass 3 finishes prod-d");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        cat_mid,
        "pass 3 still makes ZERO list_catalog calls"
    );
    assert_eq!(
        *s.store
            .fetch_product_called_ids
            .lock()
            .expect("called ids lock"),
        vec!["prod-d".to_string()],
        "pass 3 verifies ONLY prod-d"
    );

    let poll_rows_left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("poll rows left");
    assert_eq!(poll_rows_left, 0, "poll state cleared on completion");
    let (refresh_left, retry_after_left): (
        Option<chrono::DateTime<chrono::Utc>>,
        Option<chrono::DateTime<chrono::Utc>>,
    ) = sqlx::query_as(
        "SELECT stock_refresh_requested_at, catalog_retry_after \
             FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("connection refresh/retry cleared");
    assert_eq!(refresh_left, None);
    assert_eq!(retry_after_left, None);

    let removed_ids: Vec<String> = sqlx::query_scalar(
        "SELECT provider_product_id FROM connector_product_changes \
         WHERE connection_id = $1 AND field_group = 'status' AND state = 'pending' \
         ORDER BY provider_product_id",
    )
    .bind(s.connection)
    .fetch_all(&s.app.pool)
    .await
    .expect("removed product ids");
    assert_eq!(
        removed_ids,
        vec![
            "prod-a".to_string(),
            "prod-b".to_string(),
            "prod-d".to_string()
        ],
        "all three genuinely removed products discovered across rate-limited passes"
    );

    // Walk supersession check: if a new mapping save arrives while pending
    // missing verification exists, the stale pending verification state is
    // wiped and walk generation advances cleanly.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("other-1", "v-other-1", 1),
            make_product("other-2", "v-other-2", 1),
        ];
    }
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map lock")
        .insert("prod-a".to_string(), FetchProductFault::RateLimited);
    worker::poll_stock(&s.app.state)
        .await
        .expect("seed pending missing state");
    let gen_before: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen before replace_mappings");
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_01",
        "prod-a",
        "var-a",
    )
    .await;
    let gen_after: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen after replace_mappings");
    assert_eq!(gen_after, gen_before + 1);
    let rows_after_replace: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("rows after replace_mappings");
    assert_eq!(
        rows_after_replace, 0,
        "new mapping save supersedes and clears stale pending missing-product state"
    );
}

async fn two_missing_products(pool: PgPool) -> Scenario {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    let mut cmd_q = common::register_listing_command(&s.seller.pubky, "item_q", 5, 9401);
    cmd_q["payload"]["listing_id"] = json!("item_q");
    let (st, body) = execute(&s.app, &s.seller.token, &cmd_q).await;
    assert_eq!(st, StatusCode::OK, "register item_q: {body}");
    let (st, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "prod-p",
                    "provider_variant_id": "var-p"
                },
                {
                    "listing_id": "item_q",
                    "variant_id": "",
                    "provider_product_id": "prod-q",
                    "provider_variant_id": "var-q"
                }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "save [prod-p, prod-q] mappings: {body}");

    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-p", "var-p", 5),
            make_product("prod-q", "var-q", 5),
        ];
    }
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("seed baseline");

    // Neither mapped product appears on the two catalog pages.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("other-1", "v-other-1", 1),
            make_product("other-2", "v-other-2", 1),
        ];
    }
    s
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn missing_product_verification_retries_a_failing_product_after_the_unchecked_tail(
    pool: PgPool,
) {
    let s = two_missing_products(pool).await;
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map")
        .insert("prod-p".into(), FetchProductFault::Unknown);
    worker::poll_stock(&s.app.state).await.expect("first poll");
    s.after(31);
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("retry verification");

    let calls = s
        .store
        .fetch_product_called_ids
        .lock()
        .expect("called ids")
        .clone();
    assert_eq!(calls, ["prod-p", "prod-q", "prod-p"]);
    let removed: Vec<String> = sqlx::query_scalar(
        "SELECT provider_product_id FROM connector_product_changes \
         WHERE connection_id = $1 AND field_group = 'status' AND state = 'pending'",
    )
    .bind(s.connection)
    .fetch_all(&s.app.pool)
    .await
    .expect("pending removals");
    assert_eq!(removed, ["prod-q"]);
    let pending: Vec<String> = sqlx::query_scalar(
        "SELECT pending_missing_product_ids FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("remaining checks");
    assert_eq!(pending, ["prod-p"]);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn missing_product_verification_skips_invalid_product_without_livelock_and_verifies_tail(
    pool: PgPool,
) {
    let s = two_missing_products(pool).await;
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map lock")
        .insert("prod-p".to_string(), FetchProductFault::Invalid);
    s.store
        .fetch_product_called_ids
        .lock()
        .expect("called ids lock")
        .clear();

    worker::poll_stock(&s.app.state)
        .await
        .expect("poll skips Invalid prod-p and verifies prod-q");

    assert_eq!(
        *s.store
            .fetch_product_called_ids
            .lock()
            .expect("called ids lock"),
        vec!["prod-p".to_string(), "prod-q".to_string()],
        "verification must continue past permanent Invalid prod-p to verify prod-q"
    );
    let removed_ids: Vec<String> = sqlx::query_scalar(
        "SELECT provider_product_id FROM connector_product_changes \
         WHERE connection_id = $1 AND field_group = 'status' AND state = 'pending' \
         ORDER BY provider_product_id",
    )
    .bind(s.connection)
    .fetch_all(&s.app.pool)
    .await
    .expect("removed product ids");
    assert_eq!(
        removed_ids,
        vec!["prod-q".to_string()],
        "prod-p must NOT be removed on Invalid, while genuinely absent prod-q MUST be removed"
    );
    let poll_rows_left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("poll rows left");
    assert_eq!(
        poll_rows_left, 0,
        "connector_catalog_poll_state must be cleared so subsequent fresh walks are not livelocked"
    );

    // A fresh catalog walk starts cleanly on the next poll (not wedged in verification).
    let catalog_calls_before = s.store.catalog_calls.load(Ordering::SeqCst);
    worker::poll_stock(&s.app.state)
        .await
        .expect("fresh catalog walk starts cleanly");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        catalog_calls_before + 2,
        "fresh catalog walk must fetch pages from page 1 cleanly"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn missing_product_verification_rotates_conflicted_product_behind_unprocessed_tail(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    for (listing_id, seq) in [("item_b", 9411_u64), ("item_c", 9412_u64)] {
        let mut cmd = common::register_listing_command(&s.seller.pubky, listing_id, 5, seq);
        cmd["payload"]["listing_id"] = json!(listing_id);
        let (st, body) = execute(&s.app, &s.seller.token, &cmd).await;
        assert_eq!(st, StatusCode::OK, "register {listing_id}: {body}");
    }
    let (st, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "prod-a",
                    "provider_variant_id": "var-a"
                },
                {
                    "listing_id": "item_b",
                    "variant_id": "",
                    "provider_product_id": "prod-b",
                    "provider_variant_id": "var-b"
                },
                {
                    "listing_id": "item_c",
                    "variant_id": "",
                    "provider_product_id": "prod-c",
                    "provider_variant_id": "var-c"
                }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "save [prod-a, prod-b, prod-c]: {body}");

    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-a", "var-a", 4),
            make_product("prod-b", "var-b", 4),
            make_product("prod-c", "var-c", 4),
        ];
    }
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("seed baseline");

    // 2-page walk: pages show [other-1, other-2], so missing = [prod-a, prod-b, prod-c].
    // During page 1 pause, put live `prod-a` (stock 18) back into catalog so
    // `fetch_product("prod-a")` finds it live; pause inside `fetch_product("prod-a")`
    // to bump `boots_01.server_revision` -> `revision_conflict` on `prod-a`;
    // script `RateLimited` on `prod-b`.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("other-1", "v-other-1", 1),
            make_product("other-2", "v-other-2", 1),
        ];
    }
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map lock")
        .insert("prod-b".to_string(), FetchProductFault::RateLimited);
    let gate_p1 = s.store.open_catalog_gate(Some(1));
    let gate_fetch = s.store.open_fetch_product_gate();
    let state_run = s.app.state.clone();
    let task = tokio::spawn(async move { worker::poll_stock(&state_run).await });

    gate_p1.entered.notified().await;
    // Page 1 returns `other-2`; add `prod-a` at index 0 so `fetch_product("prod-a")` returns live.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-a", "var-a", 18),
            make_product("other-2", "v-other-2", 1),
        ];
    }
    gate_p1.release.notify_one();

    // Pause inside `fetch_product("prod-a")` after `snapshot_product_stock_fences`
    // and bump `boots_01.server_revision` so `prod-a` hits `revision_conflict`.
    gate_fetch.entered.notified().await;
    sqlx::query(
        "UPDATE listings SET server_revision = server_revision + 1 \
         WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .execute(&s.app.pool)
    .await
    .expect("bump boots_01 server_revision");
    gate_fetch.release.notify_one();

    task.await.expect("join poll").expect("poll ok");

    let persisted: Vec<String> = sqlx::query_scalar(
        "SELECT pending_missing_product_ids FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("persisted pending_missing_product_ids");
    assert_eq!(
        persisted,
        vec![
            "prod-b".to_string(),
            "prod-c".to_string(),
            "prod-a".to_string(),
        ],
        "conflicted prod-a must rotate behind unprocessed tail [prod-b, prod-c]"
    );

    // Resume after +30s: prod-b and prod-c are verified FIRST before retrying prod-a.
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map lock")
        .clear();
    s.store
        .fetch_product_called_ids
        .lock()
        .expect("called ids lock")
        .clear();
    s.after(30);
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("resume verifies tail first then retries prod-a");
    assert_eq!(
        *s.store
            .fetch_product_called_ids
            .lock()
            .expect("called ids lock"),
        vec![
            "prod-b".to_string(),
            "prod-c".to_string(),
            "prod-a".to_string(),
        ],
        "resume must verify unprocessed tail [prod-b, prod-c] before retrying prod-a"
    );
    let boots_avail: i64 = sqlx::query_scalar(
        "SELECT available_quantity FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("boots_01 available");
    assert_eq!(boots_avail, 18, "rotated prod-a stock applied on retry");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn periodic_poll_preserves_a_remap_while_reading_its_catalog_inputs(pool: PgPool) {
    struct PollClock {
        time: chrono::DateTime<chrono::Utc>,
        reads: std::sync::atomic::AtomicUsize,
        entered: tokio::sync::Notify,
        resume: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }
    impl Clock for PollClock {
        fn now(&self) -> chrono::DateTime<chrono::Utc> {
            // The first read starts periodic cleanup. The second starts the connection walk.
            if self.reads.fetch_add(1, Ordering::SeqCst) == 1 {
                self.entered.notify_one();
                self.resume
                    .lock()
                    .expect("clock gate")
                    .recv_timeout(Duration::from_secs(15))
                    .expect("resume poll");
            }
            self.time
        }
    }
    let s = scenario(pool).await;
    s.store.set_catalog(vec![]);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("finish original refresh");
    s.after(1);
    let (resume, wait) = std::sync::mpsc::channel();
    let clock = Arc::new(PollClock {
        time: s.app.clock.now(),
        reads: 0.into(),
        entered: Default::default(),
        resume: wait.into(),
    });
    let mut state = s.app.state.clone();
    state.clock = clock.clone();
    let poll = tokio::task::spawn_blocking(move || {
        tokio::runtime::Handle::current().block_on(worker::poll_stock(&state))
    });
    tokio::time::timeout(Duration::from_secs(10), clock.entered.notified())
        .await
        .expect("poll started");
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_01",
        "prod-new",
        "var-new",
    )
    .await;
    resume.send(()).expect("resume poll");
    poll.await.expect("poll task").expect("poll result");

    let (pending, observed): (bool, bool) = sqlx::query_as(
        "SELECT c.stock_refresh_requested_at IS NOT NULL, s.status IS NOT NULL \
         FROM connector_connections c JOIN connector_product_snapshots s ON s.connection_id = c.id \
         WHERE c.id = $1 AND s.provider_product_id = 'prod-new'",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("remapped product state");
    assert!(
        pending || observed,
        "a completed refresh must have observed the newly mapped product"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn clear_stock_refresh_fenced_by_walk_generation_preserves_same_timestamp_refresh(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};
    use marketplace_service::connectors::store as connector_store;

    let s = scenario(pool).await;
    // 1. Direct ABA proof: R1 is stamped at (T, G); replace_mappings installs
    //    R2 at the EXACT same clock timestamp T with generation G + 1.
    //    R1's `clear_stock_refresh(T, G)` MUST return false and leave R2 intact.
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_01",
        "prod-1",
        "var-1",
    )
    .await;
    let (t_same, gen1): (chrono::DateTime<chrono::Utc>, i64) = sqlx::query_as(
        "SELECT stock_refresh_requested_at, catalog_walk_generation \
         FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("R1 state");

    // Without advancing the test clock, save mappings again -> R2 at (t_same, gen1 + 1).
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_01",
        "prod-1",
        "var-1",
    )
    .await;
    let (t_r2, gen2): (Option<chrono::DateTime<chrono::Utc>>, i64) = sqlx::query_as(
        "SELECT stock_refresh_requested_at, catalog_walk_generation \
         FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("R2 state");
    assert_eq!(t_r2, Some(t_same));
    assert_eq!(gen2, gen1 + 1);

    let stale_cleared =
        connector_store::clear_stock_refresh(&s.app.pool, s.connection, t_same, gen1)
            .await
            .expect("stale clear_stock_refresh call");
    assert!(
        !stale_cleared,
        "stale clear_stock_refresh(T, G) must NOT clear newer R2 at (T, G+1)"
    );
    let after_stale: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("R2 survives stale clear");
    assert_eq!(
        after_stale,
        Some(t_same),
        "R2 stock_refresh_requested_at must survive stale R1 clear at same timestamp"
    );

    // 2. End-to-end concurrent proof: R1 runs `refresh_requested_stock` on a
    //    single-page catalog, completes at G2 (gen2), and right before R1
    //    reaches its post-poll `clear_stock_refresh` (or during its page read),
    //    `replace_mappings` installs R3 at the exact same timestamp T (gen2 + 1).
    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![make_product("prod-1", "var-1", 12)];
    }
    let gate_p0 = s.store.open_catalog_gate(Some(0));
    let state_r1 = s.app.state.clone();
    let r1_task = tokio::spawn(async move { worker::refresh_requested_stock(&state_r1).await });
    gate_p0.entered.notified().await;
    // Same clock timestamp `t_same`: new mapping save advances generation to gen2 + 1.
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_01",
        "prod-1",
        "var-1",
    )
    .await;
    gate_p0.release.notify_one();
    r1_task.await.expect("join R1").expect("R1 returns Ok");

    let r3_refresh: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("R3 refresh preserved");
    assert_eq!(
        r3_refresh,
        Some(t_same),
        "R3 installed at identical timestamp T must remain pending after stale R1 exits"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn post_fetch_product_supersession_prevents_stale_observe_removed_on_still_linked_product(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    let mut cmd_other = common::register_listing_command(&s.seller.pubky, "item_keep", 5, 9431);
    cmd_other["payload"]["listing_id"] = json!("item_keep");
    let (st, body) = execute(&s.app, &s.seller.token, &cmd_other).await;
    assert_eq!(st, StatusCode::OK, "register item_keep: {body}");

    let save_both_mappings = || async {
        let (st, body) = api(
            &s.app,
            "PUT",
            &format!("/v1/connectors/{}/mappings", s.connection),
            Some(&s.seller.token),
            &json!({
                "mappings": [
                    {
                        "listing_id": "boots_01",
                        "variant_id": "",
                        "provider_product_id": "prod-p",
                        "provider_variant_id": "var-p"
                    },
                    {
                        "listing_id": "item_keep",
                        "variant_id": "",
                        "provider_product_id": "prod-keep",
                        "provider_variant_id": "var-keep"
                    }
                ]
            }),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::OK,
            "save mappings keeping prod-p linked: {body}"
        );
    };
    save_both_mappings().await;

    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    // Seed baseline snapshots for both linked products.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-p", "var-p", 5),
            make_product("prod-keep", "var-keep", 5),
        ];
    }
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("seed baseline");

    // 2-page walk where `prod-p` is absent from pages so it enters `fetch_product("prod-p")`.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-keep", "var-keep", 5),
            make_product("other-page-2", "v-other", 1),
        ];
    }
    let gen_before: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen before walk");

    let gate_fetch = s.store.open_fetch_product_gate();
    let state_run = s.app.state.clone();
    let walk_task = tokio::spawn(async move { worker::poll_stock(&state_run).await });

    // `fetch_product("prod-p")` is now in flight (after pre-call snapshot passed at gen_before).
    // Run `replace_mappings` KEEPING `prod-p` linked before and after, advancing
    // generation `gen_before -> gen_before + 1` with NO `unlinked_at` fence on `prod-p`.
    gate_fetch.entered.notified().await;
    save_both_mappings().await;
    let gen_during: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen after concurrent replace_mappings");
    assert_eq!(gen_during, gen_before + 1);

    // Release `fetch_product("prod-p")` -> returns `Ok(None)`.
    // `observe_removed_fenced` MUST see `catalog_walk_generation != gen_before`
    // atomically inside its transaction, skip the removal, and yield cleanly.
    gate_fetch.release.notify_one();
    walk_task
        .await
        .expect("join walk")
        .expect("walk yields cleanly");

    let stale_removals: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_product_changes \
         WHERE connection_id = $1 AND provider_product_id = 'prod-p' \
           AND field_group = 'status' AND state = 'pending'",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("count stale removals");
    assert_eq!(
        stale_removals, 0,
        "superseded fetch_product returning None must NOT commit a stale removal"
    );
    let gen_after: i64 = sqlx::query_scalar(
        "SELECT catalog_walk_generation FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("gen after superseded walk");
    assert_eq!(
        gen_after,
        gen_before + 1,
        "superseded walk must not advance generation beyond replace_mappings"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn process_push_renews_lease_across_mark_attempt_started_row_lock_wait_preventing_duplicate_create(
    pool: PgPool,
) {
    let mut settings = test_settings();
    settings.lease = Duration::from_secs(61);
    settings.provider_timeout = Duration::from_secs(30);
    let s = scenario_with_settings(pool, settings).await;
    settled_consume(&s.app).await;

    // Seed an initial crashed `sending` claim so Worker 1 reclaims with
    // `lookup_first = true` and `lease_until = t0 + 61s`.
    let mut initial = ledger::claim_next_push(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(61),
        &["shopify".to_string()],
    )
    .await
    .expect("initial claim")
    .expect("a due push");
    assert!(
        ledger::mark_push_attempt_started(&s.app.pool, &mut initial.row, s.app.clock.now())
            .await
            .expect("start initial attempt")
    );
    s.after(62);

    let find_gate = s.store.open_find_gate();
    let push_gate = s.store.open_gate();
    let state_w1 = s.app.state.clone();
    let worker_1 = tokio::spawn(async move { worker::drive_pushes(&state_w1, 10).await });
    find_gate.entered.notified().await;

    // 29 s lookup leaves 32 s (> 30 s provider_timeout), so the pre-write
    // lease check passes.
    s.after(29);

    // Hold a row lock on the push row while Worker 1 proceeds from
    // `find_pushed_order` into `mark_push_attempt_started_with_lease`.
    let mut lock_tx = s.app.pool.begin().await.expect("begin row lock tx");
    sqlx::query("SELECT id FROM connector_order_push WHERE id = $1 FOR UPDATE")
        .bind(initial.row.id)
        .fetch_one(&mut *lock_tx)
        .await
        .expect("hold row lock on connector_order_push");
    find_gate.release.notify_one();

    // Wait deterministically until Worker 1's UPDATE is blocked on the row lock.
    let blocked = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE datname = current_database() \
                       AND wait_event_type = 'Lock' \
                       AND query LIKE '%unstarted_claim_attempts = NULL%' \
                 )",
            )
            .fetch_one(&s.app.pool)
            .await
            .expect("poll pg_stat_activity");
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        blocked.is_ok(),
        "Worker 1 must block on row lock inside mark_push_attempt_started_with_lease"
    );

    // 12 s row-lock wait brings elapsed time to 41 s (only 20 s would have
    // remained on the original 61 s lease).
    s.after(12);
    lock_tx.commit().await.expect("release row lock");

    // Worker 1 renews its lease to t0 + 90 s (49 s remaining > 30 s timeout)
    // and enters `provider.push_order`.
    push_gate.entered.notified().await;

    // Advance +20 s to t0 + 61 s (when the original 61 s lease would have
    // expired while Worker 1's create is still in flight) and run Worker 2.
    s.after(20);
    assert_eq!(
        worker::drive_pushes(&s.app.state, 10)
            .await
            .expect("worker 2 drive"),
        0,
        "Worker 2 must NOT reclaim while Worker 1's renewed lease covers the in-flight create"
    );

    push_gate.release.notify_one();
    assert_eq!(
        worker_1.await.expect("join worker 1").expect("worker 1 ok"),
        1
    );
    let (state, external, _, _) = s.push().await;
    assert_eq!(state, "created");
    assert_eq!(external.as_deref(), Some("ext-1"));
    assert_eq!(s.store.pushes(), 1, "only one remote create must occur");
    assert_eq!(
        s.store.remote_orders().len(),
        1,
        "must never create duplicate remote orders (ext-1 and ext-2)"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn process_push_yields_without_push_order_when_row_lock_wait_exhausts_renewed_lease(
    pool: PgPool,
) {
    let mut settings = test_settings();
    settings.lease = Duration::from_secs(61);
    settings.provider_timeout = Duration::from_secs(30);
    let tick_secs = i64::try_from(settings.tick.as_secs()).expect("tick secs");
    let s = scenario_with_settings(pool, settings).await;
    settled_consume(&s.app).await;

    let mut initial = ledger::claim_next_push(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(61),
        &["shopify".to_string()],
    )
    .await
    .expect("initial claim")
    .expect("a due push");
    assert!(
        ledger::mark_push_attempt_started(&s.app.pool, &mut initial.row, s.app.clock.now())
            .await
            .expect("start initial attempt")
    );
    s.after(62);

    let find_gate = s.store.open_find_gate();
    let state_w1 = s.app.state.clone();
    let worker_1 = tokio::spawn(async move { worker::drive_pushes(&state_w1, 10).await });
    find_gate.entered.notified().await;

    // 29 s lookup -> pre-check passes; renewed lease target is t0 + 90 s.
    s.after(29);
    let mut lock_tx = s.app.pool.begin().await.expect("begin row lock tx");
    sqlx::query("SELECT id FROM connector_order_push WHERE id = $1 FOR UPDATE")
        .bind(initial.row.id)
        .fetch_one(&mut *lock_tx)
        .await
        .expect("hold row lock");
    find_gate.release.notify_one();

    let blocked = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE datname = current_database() \
                       AND wait_event_type = 'Lock' \
                       AND query LIKE '%unstarted_claim_attempts = NULL%' \
                 )",
            )
            .fetch_one(&s.app.pool)
            .await
            .expect("poll pg_stat_activity");
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(blocked.is_ok(), "Worker 1 must block on row lock");

    // 32 s row-lock wait brings time to t0 + 61 s: even the renewed t0 + 90 s
    // lease has only 29 s (< 30 s provider_timeout) remaining after the await.
    s.after(32);
    let yield_now = s.app.clock.now();
    lock_tx.commit().await.expect("release row lock");

    assert_eq!(
        worker_1
            .await
            .expect("join worker 1")
            .expect("worker 1 yields cleanly"),
        1
    );
    assert_eq!(
        s.store.pushes(),
        0,
        "post-await lease recheck must yield without calling provider.push_order"
    );
    assert_eq!(s.store.remote_orders().len(), 0);
    assert_eq!(s.push().await.0, "sending");
    let lease_after: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT lease_until FROM connector_order_push WHERE id = $1")
            .bind(initial.row.id)
            .fetch_one(&s.app.pool)
            .await
            .expect("lease_until after post-await yield");
    assert_eq!(
        lease_after,
        Some(yield_now + chrono::Duration::seconds(tick_secs)),
        "yielded sending push must become reclaimable after one tick while preserving lookup_first"
    );

    // Next tick reclaims with a fresh lease and creates exactly one order.
    s.after(tick_secs);
    worker::drive_pushes(&s.app.state, 10)
        .await
        .expect("reclaim after post-await yield");
    let (state, external, _, _) = s.push().await;
    assert_eq!(state, "created");
    assert_eq!(external.as_deref(), Some("ext-1"));
    assert_eq!(s.store.pushes(), 1);
    assert_eq!(s.store.remote_orders().len(), 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn periodic_poll_stock_updates_live_listings_when_one_missing_product_keeps_failing(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;
    let mut cmd_bad = common::register_listing_command(&s.seller.pubky, "item_bad", 5, 9501);
    cmd_bad["payload"]["listing_id"] = json!("item_bad");
    let (st, body) = execute(&s.app, &s.seller.token, &cmd_bad).await;
    assert_eq!(st, StatusCode::OK, "register item_bad: {body}");

    let (st, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "prod-good",
                    "provider_variant_id": "var-good"
                },
                {
                    "listing_id": "item_bad",
                    "variant_id": "",
                    "provider_product_id": "prod-bad",
                    "provider_variant_id": "var-bad"
                }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "save mappings: {body}");

    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-good", "var-good", 5),
            make_product("prod-bad", "var-bad", 5),
        ];
    }
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("baseline walk");

    // `prod-bad` disappears from the 2-page catalog and persistently fails
    // single-product verification (`Unknown` / 503).
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-good", "var-good", 5),
            make_product("other-2", "v-other-2", 1),
        ];
    }
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map")
        .insert("prod-bad".to_string(), FetchProductFault::Unknown);

    worker::poll_stock(&s.app.state)
        .await
        .expect("initial poll persists failing prod-bad retry");
    let pending: Vec<String> = sqlx::query_scalar(
        "SELECT pending_missing_product_ids FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("pending after poll 1");
    assert_eq!(pending, vec!["prod-bad".to_string()]);

    // Store stock for `prod-good` drops from 5 to 0.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-good", "var-good", 0),
            make_product("other-2", "v-other-2", 1),
        ];
    }

    // Provider backoff (10 s from `test_settings().backoff_base`) must still be
    // respected before it elapses.
    let cat_before_backoff = s.store.catalog_calls.load(Ordering::SeqCst);
    let fetch_before_backoff = s.store.fetch_product_calls.load(Ordering::SeqCst);
    s.after(5);
    worker::poll_stock(&s.app.state)
        .await
        .expect("poll during provider backoff");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        cat_before_backoff,
        "periodic poll must respect active provider backoff"
    );
    assert_eq!(
        s.store.fetch_product_calls.load(Ordering::SeqCst),
        fetch_before_backoff,
        "no fetch_product retry while provider backoff is active"
    );

    // Across four 15-minute periodic polls while `prod-bad` keeps failing,
    // fresh catalog scans MUST run every time and apply live stock changes on
    // `prod-good` while retaining `prod-bad` for retries.
    for expected_stock in [0_i64, 3, 1, 7] {
        {
            let mut catalog = s.store.catalog.lock().expect("catalog lock");
            *catalog = vec![
                make_product("prod-good", "var-good", expected_stock),
                make_product("other-2", "v-other-2", 1),
            ];
        }
        let cat_before = s.store.catalog_calls.load(Ordering::SeqCst);
        let fetch_before = s.store.fetch_product_calls.load(Ordering::SeqCst);
        s.after(900);
        worker::poll_stock(&s.app.state)
            .await
            .expect("15-minute periodic poll makes catalog progress");
        assert_eq!(
            s.store.catalog_calls.load(Ordering::SeqCst),
            cat_before + 2,
            "periodic poll must scan catalog pages rather than starving behind prod-bad"
        );
        assert_eq!(
            s.store.fetch_product_calls.load(Ordering::SeqCst),
            fetch_before + 1,
            "prod-bad must still be retried after the fresh catalog scan"
        );
        let avail: i64 = sqlx::query_scalar(
            "SELECT available_quantity FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
        )
        .bind(&s.seller.pubky)
        .fetch_one(&s.app.pool)
        .await
        .expect("boots_01 available_quantity");
        assert_eq!(
            avail, expected_stock,
            "boots_01 stock must reflect store update despite failing prod-bad"
        );
        let pending_now: Vec<String> = sqlx::query_scalar(
            "SELECT pending_missing_product_ids FROM connector_catalog_poll_state WHERE connection_id = $1",
        )
        .bind(s.connection)
        .fetch_one(&s.app.pool)
        .await
        .expect("pending_missing_product_ids retained");
        assert_eq!(pending_now, vec!["prod-bad".to_string()]);
    }

    // Once `prod-bad` stops failing and confirms removal, poll state clears cleanly.
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map")
        .clear();
    s.after(900);
    worker::poll_stock(&s.app.state)
        .await
        .expect("final poll clears resolved prod-bad");
    let poll_rows_left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("poll rows cleared");
    assert_eq!(poll_rows_left, 0);
    let removed: Vec<String> = sqlx::query_scalar(
        "SELECT provider_product_id FROM connector_product_changes \
         WHERE connection_id = $1 AND field_group = 'status' AND state = 'pending'",
    )
    .bind(s.connection)
    .fetch_all(&s.app.pool)
    .await
    .expect("removed products");
    assert_eq!(removed, vec!["prod-bad".to_string()]);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn deferred_missing_product_removal_records_after_rate_limit_and_intervening_live_observation(
    pool: PgPool,
) {
    use marketplace_service::connectors::product_sync;
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = two_missing_products(pool).await;
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map")
        .insert("prod-p".to_string(), FetchProductFault::RateLimited);

    // Poll 1 at t0: hits 429 on `prod-p`, saving `walk_started_at = t0` and
    // deferring `prod-p` (and `prod-q`) for 30 s.
    let walk_started = s.app.clock.now();
    worker::poll_stock(&s.app.state)
        .await
        .expect("poll 1 defers on 429");

    // At t0 + 10 s (while verification waits for Retry-After), a live
    // observation (e.g. delayed webhook) updates `connector_product_snapshots.checked_at`
    // past `walk_started_at`.
    s.after(10);
    let intervening_at = s.app.clock.now();
    assert!(intervening_at > walk_started);
    let live_p = CatalogProduct {
        provider_product_id: "prod-p".to_string(),
        handle: None,
        title: "prod-p".to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: "var-p".to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(5),
            made_to_order: false,
            image_url: None,
        }],
    };
    product_sync::observe(&s.app.pool, intervening_at, s.connection, &live_p)
        .await
        .expect("intervening live observation");
    let checked_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT checked_at FROM connector_product_snapshots \
         WHERE connection_id = $1 AND provider_product_id = 'prod-p'",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("snapshot checked_at");
    assert_eq!(checked_at, intervening_at);

    // Clear 429 and advance past Retry-After to t0 + 31 s (`read_at > checked_at > walk_started`).
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map")
        .clear();
    s.after(21);
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("retry verification returns None and records removal at read_at");

    let removed_ids: Vec<String> = sqlx::query_scalar(
        "SELECT provider_product_id FROM connector_product_changes \
         WHERE connection_id = $1 AND field_group = 'status' AND state = 'pending' \
         ORDER BY provider_product_id",
    )
    .bind(s.connection)
    .fetch_all(&s.app.pool)
    .await
    .expect("recorded removals");
    assert_eq!(
        removed_ids,
        vec!["prod-p".to_string(), "prod-q".to_string()],
        "deferred removal timestamped at read_at must NOT be dropped as stale behind intervening checked_at"
    );
    let poll_rows_left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("poll rows cleared");
    assert_eq!(poll_rows_left, 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn missing_product_verification_bounds_work_per_pass_and_persists_untouched_tail_with_retries(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};
    use marketplace_service::connectors::MAX_MISSING_PRODUCT_CHECKS_PER_PASS;

    let total_missing = MAX_MISSING_PRODUCT_CHECKS_PER_PASS + 5;
    let s = scenario(pool).await;
    let mut mappings = Vec::with_capacity(total_missing);
    mappings.push(json!({
        "listing_id": "boots_01",
        "variant_id": "",
        "provider_product_id": "prod-00",
        "provider_variant_id": "var-00"
    }));
    for i in 1..total_missing {
        let listing_id = format!("item_{i:02}");
        let mut cmd =
            common::register_listing_command(&s.seller.pubky, &listing_id, 5, 9600 + i as u64);
        cmd["payload"]["listing_id"] = json!(listing_id);
        let (st, body) = execute(&s.app, &s.seller.token, &cmd).await;
        assert_eq!(st, StatusCode::OK, "register {listing_id}: {body}");
        mappings.push(json!({
            "listing_id": listing_id,
            "variant_id": "",
            "provider_product_id": format!("prod-{i:02}"),
            "provider_variant_id": format!("var-{i:02}")
        }));
    }
    let (st, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({ "mappings": mappings }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "save {total_missing} mappings: {body}");

    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = (0..total_missing)
            .map(|i| make_product(&format!("prod-{i:02}"), &format!("var-{i:02}"), 4))
            .collect();
    }
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("baseline walk");

    // 2-page catalog shows none of `prod-00..prod-24`. While page 1 is paused,
    // place live `prod-00` (stock 19) at index 0 so `fetch_product("prod-00")`
    // sees it live and hits a stock `revision_conflict` -> queued for retry.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("other-1", "v-other-1", 1),
            make_product("other-2", "v-other-2", 1),
        ];
    }
    s.store
        .fetch_product_called_ids
        .lock()
        .expect("called ids")
        .clear();

    let gate_p1 = s.store.open_catalog_gate(Some(1));
    let gate_fetch = s.store.open_fetch_product_gate();
    let state_run = s.app.state.clone();
    let task = tokio::spawn(async move { worker::poll_stock(&state_run).await });

    gate_p1.entered.notified().await;
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-00", "var-00", 19),
            make_product("other-2", "v-other-2", 1),
        ];
    }
    gate_p1.release.notify_one();

    gate_fetch.entered.notified().await;
    sqlx::query(
        "UPDATE listings SET server_revision = server_revision + 1 \
         WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .execute(&s.app.pool)
    .await
    .expect("bump boots_01 server_revision to trigger retry on prod-00");
    gate_fetch.release.notify_one();

    task.await.expect("join poll").expect("poll ok");

    // Pass 1 MUST cap work at `MAX_MISSING_PRODUCT_CHECKS_PER_PASS` calls.
    let pass1_calls = s
        .store
        .fetch_product_called_ids
        .lock()
        .expect("called ids")
        .clone();
    let expected_pass1: Vec<String> = (0..MAX_MISSING_PRODUCT_CHECKS_PER_PASS)
        .map(|i| format!("prod-{i:02}"))
        .collect();
    assert_eq!(
        pass1_calls, expected_pass1,
        "pass 1 must bound verification to MAX_MISSING_PRODUCT_CHECKS_PER_PASS"
    );

    // Persisted queue MUST hold the untouched tail FIRST, followed by retry `prod-00`,
    // with NO provider backoff (`catalog_retry_after IS NULL`).
    let pending: Vec<String> = sqlx::query_scalar(
        "SELECT pending_missing_product_ids FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("persisted pending_missing_product_ids");
    let mut expected_pending: Vec<String> = (MAX_MISSING_PRODUCT_CHECKS_PER_PASS..total_missing)
        .map(|i| format!("prod-{i:02}"))
        .collect();
    expected_pending.push("prod-00".to_string());
    assert_eq!(
        pending, expected_pending,
        "untouched tail must be persisted ahead of conflicted retry prod-00"
    );
    let retry_after: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT catalog_retry_after FROM connector_connections WHERE id = $1")
            .bind(s.connection)
            .fetch_one(&s.app.pool)
            .await
            .expect("catalog_retry_after");
    assert_eq!(
        retry_after, None,
        "budget-capped verification pause must not impose provider backoff"
    );

    // Pass 2 (`continue_pending_stock_walks`, immediately due without clock advance)
    // runs ZERO list_catalog calls, finishes the untouched tail + retry `prod-00`,
    // applies `prod-00`'s stock = 19, records removals for all 24 absent products,
    // and clears poll state.
    let cat_before_p2 = s.store.catalog_calls.load(Ordering::SeqCst);
    s.store
        .fetch_product_called_ids
        .lock()
        .expect("called ids")
        .clear();
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("continuation completes remaining tail and retry");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        cat_before_p2,
        "continuation pass must make ZERO list_catalog calls"
    );
    assert_eq!(
        *s.store.fetch_product_called_ids.lock().expect("called ids"),
        expected_pending,
        "continuation must verify untouched tail first then retry prod-00"
    );
    let poll_rows_left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("poll rows cleared");
    assert_eq!(poll_rows_left, 0);

    let boots_avail: i64 = sqlx::query_scalar(
        "SELECT available_quantity FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("boots_01 stock after retry");
    assert_eq!(boots_avail, 19);

    let removed_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_product_changes \
         WHERE connection_id = $1 AND field_group = 'status' AND state = 'pending'",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("removed count");
    assert_eq!(
        removed_count,
        (total_missing - 1) as i64,
        "all 24 genuinely absent products must have pending removal changes"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn action_mark_attempt_started_never_resurrects_expired_lease_or_over_refunds_siblings(
    pool: PgPool,
) {
    // Finding 1 regression:
    // 1. Direct SQL invariants: `mark_action_attempt_started_with_lease` must
    //    refuse to extend an already-lapsed lease (`lease_until <= now`) and
    //    must refuse to run when a sibling action on the same `push_id` has an
    //    active `sending` lease.
    // 2. Full worker race: Worker 1 pauses inside `mark_action_attempt_started_with_lease`
    //    on refund A1 ($10) past A1's original lease deadline while sibling
    //    refund A2 ($20 cumulative) runs on the same `push_id`. Total mirrored
    //    refund on the store must be exactly $20 (2_000 minor), never $30.
    let mut settings = test_settings();
    settings.lease = Duration::from_secs(65);
    settings.provider_timeout = Duration::from_secs(30);
    let tick_secs = i64::try_from(settings.tick.as_secs()).expect("tick secs");
    let s = scenario_with_settings(pool, settings).await;
    settled_consume(&s.app).await;
    worker::drive_pushes(&s.app.state, 10)
        .await
        .expect("create external order");
    assert_eq!(s.push().await.0, "created");

    // Part A: direct SQL invariants on expired lease and active sibling.
    // Queue A1 first and claim it, then queue sibling A2 with an earlier
    // `next_attempt_at` (matching an A1 that already went through a retry
    // backoff) so `claim_next_action` deterministically picks sibling A2 once
    // A1's lease expires.
    queue_refund(&s, "rf-sql-a1", 1_000).await;
    let (mut a1, _push) = ledger::claim_next_action(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(65),
        &["shopify".to_string()],
    )
    .await
    .expect("claim a1")
    .expect("a1 claimed");
    sqlx::query("UPDATE connector_order_actions SET next_attempt_at = $2 WHERE id = $1")
        .bind(a1.id)
        .bind(s.app.clock.now() + chrono::Duration::seconds(5))
        .execute(&s.app.pool)
        .await
        .expect("set a1 next_attempt_at after a2");
    queue_refund(&s, "rf-sql-a2", 2_000).await;
    let a1_orig_lease = a1.lease_until.expect("a1 lease_until");

    // Expired lease (`now == a1_orig_lease`) MUST be rejected without extension.
    let expired_started = ledger::mark_action_attempt_started_with_lease(
        &s.app.pool,
        &mut a1,
        a1_orig_lease + chrono::Duration::seconds(65),
        a1_orig_lease,
    )
    .await
    .expect("expired lease check");
    assert!(
        !expired_started,
        "mark_action_attempt_started_with_lease must reject an already-expired lease"
    );
    let a1_db_lease: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT lease_until FROM connector_order_actions WHERE id = $1")
            .bind(a1.id)
            .fetch_one(&s.app.pool)
            .await
            .expect("a1 lease after rejected renewal");
    assert_eq!(
        a1_db_lease,
        Some(a1_orig_lease),
        "rejected expired renewal must not extend lease_until"
    );

    // Advance past a1's lease so sibling a2 claims the same push_id (`sending`).
    // Even with a stale `start_now` sampled before expiry, a1 MUST be rejected
    // because sibling a2 has an active `sending` lease on the same push_id.
    let stale_start_now = a1_orig_lease - chrono::Duration::seconds(31);
    s.after(66);
    let (a2, _) = ledger::claim_next_action(
        &s.app.pool,
        s.app.clock.now(),
        Duration::from_secs(65),
        &["shopify".to_string()],
    )
    .await
    .expect("claim sibling a2")
    .expect("a2 claimed while a1 expired");
    assert_ne!(a1.id, a2.id);
    assert_eq!(a1.push_id, a2.push_id);

    let sibling_started = ledger::mark_action_attempt_started_with_lease(
        &s.app.pool,
        &mut a1,
        stale_start_now + chrono::Duration::seconds(65),
        stale_start_now,
    )
    .await
    .expect("sibling guard check");
    assert!(
        !sibling_started,
        "mark_action_attempt_started_with_lease must reject while a sibling action is sending"
    );
    // Clean up Part A actions before running Part B end-to-end worker test.
    sqlx::query("DELETE FROM connector_order_actions WHERE push_id = $1")
        .bind(a1.push_id)
        .execute(&s.app.pool)
        .await
        .expect("clean part A actions");

    // Part B: lock on action row `a1` inside `mark_action_attempt_started_with_lease`
    // (matching the exact sibling-claim race): Worker 1 holds `connector_order_push`
    // `FOR NO KEY UPDATE`, so Worker 2 cannot concurrently claim sibling A2 while
    // Worker 1's renewal is in flight; once the lock releases past A1's prior lease,
    // Worker 1 yields cleanly without calling `record_refund`.
    queue_refund(&s, "rf-race-1", 1_000).await;
    s.after(1);
    queue_refund(&s, "rf-race-2", 2_000).await;
    let a1_id: uuid::Uuid =
        sqlx::query_scalar("SELECT id FROM connector_order_actions WHERE action_key = 'rf-race-1'")
            .fetch_one(&s.app.pool)
            .await
            .expect("a1 id");

    // Worker 1 claims A1 (lease = t0 + 65s) and reads refunded_total = 0.
    let rt_gate = s.store.open_refunded_total_gate();
    let state_w1 = s.app.state.clone();
    let w1 = tokio::spawn(async move { worker::drive_actions(&state_w1, 1).await });
    rt_gate.entered.notified().await;

    // 34 s elapsed leaves 31 s (> 30 s provider_timeout), so the pre-write
    // guard passes and Worker 1 enters `mark_action_attempt_started_with_lease`.
    s.after(34);

    // Hold a row lock on action row `a1` while Worker 1 proceeds from
    // `refunded_total` into `mark_action_attempt_started_with_lease`.
    let mut lock_tx = s.app.pool.begin().await.expect("begin a1 lock tx");
    sqlx::query("SELECT id FROM connector_order_actions WHERE id = $1 FOR UPDATE")
        .bind(a1_id)
        .fetch_one(&mut *lock_tx)
        .await
        .expect("lock a1 row");
    rt_gate.release.notify_one();

    let blocked = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE datname = current_database() \
                       AND wait_event_type = 'Lock' \
                       AND query LIKE '%UPDATE connector_order_actions%' \
                       AND query LIKE '%unstarted_claim_attempts = NULL%' \
                 )",
            )
            .fetch_one(&s.app.pool)
            .await
            .expect("poll pg_stat_activity");
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        blocked.is_ok(),
        "Worker 1 must block on a1 row lock inside mark_action_attempt_started_with_lease"
    );

    // Advance +32 s (t0 + 66 s > t0 + 65 s original lease): Worker 2 MUST NOT
    // be able to claim sibling A2 while Worker 1's renewal transaction holds
    // the parent push lock (`FOR NO KEY UPDATE`).
    s.after(32);
    assert_eq!(
        worker::drive_actions(&s.app.state, 10)
            .await
            .expect("worker 2 skipped locked push"),
        0,
        "Worker 2 must not claim sibling A2 while Worker 1 holds parent push lock"
    );

    // Release a1 lock: Worker 1's post-await `post_now >= previous_lease` check
    // MUST yield without calling `record_refund` using stale `refunded_total = 0`.
    lock_tx.commit().await.expect("release a1 lock");
    w1.await.expect("join w1").expect("w1 yields cleanly");

    assert_eq!(
        s.store.refund_calls.load(Ordering::SeqCst),
        0,
        "Worker 1 must NOT call record_refund after its prior lease elapsed during SQL wait"
    );
    let (a1_state, a1_lease_after): (String, Option<chrono::DateTime<chrono::Utc>>) =
        sqlx::query_as("SELECT state, lease_until FROM connector_order_actions WHERE id = $1")
            .bind(a1_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("a1 row after yield");
    assert_eq!(a1_state, "pending");
    assert_eq!(
        a1_lease_after, None,
        "yielded action must clear lease_until so siblings are unblocked"
    );

    // Worker 2 immediately runs sibling A2 ($20) to completion (A1 is delayed
    // by one tick), then after one tick A1 re-reads `refunded_total = 2_000`
    // and marks itself done with zero additional refund.
    worker::drive_actions(&s.app.state, 10)
        .await
        .expect("worker 2 mirrors A2 ($20)");
    assert_eq!(s.store.remote_orders()[0].refunded_minor, 2_000);

    s.after(tick_secs);
    worker::drive_actions(&s.app.state, 10)
        .await
        .expect("A1 reconciles against updated refunded_total");
    assert_eq!(
        s.store.remote_orders()[0].refunded_minor,
        2_000,
        "total refunded amount must be exactly $20 (2_000 minor), never $30"
    );
    let pending_left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_order_actions WHERE push_id = $1 AND state <> 'done'",
    )
    .bind(a1.push_id)
    .fetch_one(&s.app.pool)
    .await
    .expect("remaining unfinished actions");
    assert_eq!(pending_left, 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn periodic_poll_page_1_stock_retry_with_carried_missing_retries_full_catalog_instead_of_dropping_pages(
    pool: PgPool,
) {
    // Finding 2 regression: when a Periodic poll starts with `carried_missing`
    // and page 1 hits `StockOutcome::Retry` (`revision_conflict`), it must
    // schedule a full-scan retry (`stock_refresh_requested_at`) rather than
    // setting `cursor_saved = true` and dropping page 1 and pages 2..N to a
    // missing-ID-only continuation.
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = scenario(pool).await;

    for (listing_id, seq) in [("item_p2", 9701), ("item_bad", 9702)] {
        let mut cmd = common::register_listing_command(&s.seller.pubky, listing_id, 5, seq);
        cmd["payload"]["listing_id"] = json!(listing_id);
        let (st, body) = execute(&s.app, &s.seller.token, &cmd).await;
        assert_eq!(st, StatusCode::OK, "register {listing_id}: {body}");
    }
    let (st, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "prod-p1",
                    "provider_variant_id": "var-p1"
                },
                {
                    "listing_id": "item_p2",
                    "variant_id": "",
                    "provider_product_id": "prod-p2",
                    "provider_variant_id": "var-p2"
                },
                {
                    "listing_id": "item_bad",
                    "variant_id": "",
                    "provider_product_id": "prod-bad",
                    "provider_variant_id": "var-bad"
                }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "save 3 mappings: {body}");

    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };

    // Baseline walk sets all 3 listings to stock 5.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-p1", "var-p1", 5),
            make_product("prod-p2", "var-p2", 5),
            make_product("prod-bad", "var-bad", 5),
        ];
    }
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("baseline walk");

    // `prod-bad` disappears and fails `fetch_product` -> persisted in
    // `pending_missing_product_ids`.
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-p1", "var-p1", 5),
            make_product("prod-p2", "var-p2", 5),
        ];
    }
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map")
        .insert("prod-bad".to_string(), FetchProductFault::Unknown);
    worker::poll_stock(&s.app.state)
        .await
        .expect("initial poll persists prod-bad");

    let orig_walk_started: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT walk_started_at FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("orig walk_started_at");

    // Advance past backoff; live stock changes on BOTH page 1 (5 -> 0) and
    // page 2 (5 -> 2), and `prod-bad` transient fault clears.
    s.after(60);
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-p1", "var-p1", 0),
            make_product("prod-p2", "var-p2", 2),
        ];
    }
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map")
        .clear();

    // Periodic poll starts with `carried_missing = ["prod-bad"]` and hits a
    // `revision_conflict` on page 1 (`boots_01`).
    let gate_p1 = s.store.open_catalog_gate(Some(0));
    let state_poll = s.app.state.clone();
    let poll_task = tokio::spawn(async move { worker::poll_stock(&state_poll).await });
    gate_p1.entered.notified().await;
    sqlx::query(
        "UPDATE listings SET server_revision = server_revision + 1 \
         WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .execute(&s.app.pool)
    .await
    .expect("bump boots_01 server_revision during page-1 poll");
    gate_p1.release.notify_one();
    poll_task
        .await
        .expect("join periodic poll")
        .expect("periodic poll handles page-1 StockRetry");

    // Must schedule a full-scan retry (`stock_refresh_requested_at`) AND
    // preserve `orig_walk_started` + `prod-bad` in poll state.
    let refresh_req: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("stock_refresh_requested_at");
    assert!(
        refresh_req.is_some_and(|at| at > s.app.clock.now()),
        "page-1 StockRetry with carried_missing must schedule stock_refresh_requested_at"
    );
    let saved_walk_started: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT walk_started_at FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("preserved walk_started_at");
    assert_eq!(
        saved_walk_started, orig_walk_started,
        "failed page-1 scan must not advance walk_started_at"
    );

    // Next tick runs `continue_pending_stock_walks` and `refresh_requested_stock`
    // (mirroring `run_forever`). BOTH page 1 (`boots_01 = 0`) and page 2
    // (`item_p2 = 2`) MUST be updated, and poll state must clear cleanly.
    s.after(10);
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("continuation tick");
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("refresh retry scans page 1..N");

    let boots_avail: i64 = sqlx::query_scalar(
        "SELECT available_quantity FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("boots_01 stock");
    let p2_avail: i64 = sqlx::query_scalar(
        "SELECT available_quantity FROM listings WHERE seller_pubky = $1 AND listing_id = 'item_p2'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("item_p2 stock");
    assert_eq!(
        boots_avail, 0,
        "page-1 listing stock must be updated on retry"
    );
    assert_eq!(p2_avail, 2, "page-2 listing stock must NOT be dropped");

    let poll_rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_catalog_poll_state WHERE connection_id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("poll rows cleared");
    assert_eq!(poll_rows, 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn run_forever_interleaved_continuations_do_not_starve_periodic_catalog_polls(pool: PgPool) {
    // Finding 3 regression: under production `run_forever` cadence
    // (`tick = 2s, backoff_base = 30s, stock_poll_interval = 900s`), fast-tick
    // `continue_pending_stock_walks` retrying a single persistently failing
    // missing product (`prod-bad`) every ~30s keeps `catalog_retry_after > now`
    // when 15-minute `poll_stock` fires. Provider backoff must still be honored
    // on both `poll_stock` and `continue_pending_stock_walks`, mid-interval
    // continuations (< 900s) must stay retry-only (0 `list_catalog` calls),
    // and as soon as backoff expires after `stock_poll_interval` has elapsed,
    // `continue_pending_stock_walks` must promote to a fresh catalog scan so
    // live listings stay up to date across every interval.
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let mut settings = test_settings();
    settings.tick = Duration::from_secs(2);
    settings.backoff_base = Duration::from_secs(30);
    settings.stock_poll_interval = Duration::from_secs(900);
    let s = scenario_with_settings(pool, settings).await;

    let mut cmd_bad = common::register_listing_command(&s.seller.pubky, "item_bad", 5, 9801);
    cmd_bad["payload"]["listing_id"] = json!("item_bad");
    let (st, body) = execute(&s.app, &s.seller.token, &cmd_bad).await;
    assert_eq!(st, StatusCode::OK, "register item_bad: {body}");

    let (st, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "boots_01",
                    "variant_id": "",
                    "provider_product_id": "prod-good",
                    "provider_variant_id": "var-good"
                },
                {
                    "listing_id": "item_bad",
                    "variant_id": "",
                    "provider_product_id": "prod-bad",
                    "provider_variant_id": "var-bad"
                }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "save mappings: {body}");

    let make_product = |pid: &str, vid: &str, stock: i64| CatalogProduct {
        provider_product_id: pid.to_string(),
        handle: None,
        title: pid.to_string(),
        description: None,
        url: None,
        options: Vec::new(),
        image_urls: Vec::new(),
        categories: Vec::new(),
        attributes: Vec::new(),
        variants: vec![CatalogVariant {
            provider_variant_id: vid.to_string(),
            sku: None,
            title: Some("Default".to_string()),
            option_values: Vec::new(),
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(stock),
            made_to_order: false,
            image_url: None,
        }],
    };
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-good", "var-good", 5),
            make_product("prod-bad", "var-bad", 5),
        ];
    }
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("baseline walk");

    // `prod-bad` disappears and permanently fails with `Unknown` (503).
    {
        let mut catalog = s.store.catalog.lock().expect("catalog lock");
        *catalog = vec![
            make_product("prod-good", "var-good", 5),
            make_product("other-2", "v-other-2", 1),
        ];
    }
    s.store
        .fetch_product_fault_for_id
        .lock()
        .expect("fault map")
        .insert("prod-bad".to_string(), FetchProductFault::Unknown);

    worker::poll_stock(&s.app.state)
        .await
        .expect("initial poll persists prod-bad");

    // Mid-interval (< 900s): continuation stays strictly retry-only (0 catalog
    // calls) and honors active provider backoff.
    s.after(30);
    let cat_mid = s.store.catalog_calls.load(Ordering::SeqCst);
    worker::continue_pending_stock_walks(&s.app.state)
        .await
        .expect("mid-interval continuation at +30s");
    assert_eq!(
        s.store.catalog_calls.load(Ordering::SeqCst),
        cat_mid,
        "mid-interval continuation before stock_poll_interval must make 0 list_catalog calls"
    );

    // Simulate 4 consecutive 15-minute intervals where a continuation fires 5s
    // before `poll_stock` (stamping `catalog_retry_after = T + 25s`), causing
    // `poll_stock` at T to back off. Once the 30s backoff expires at T + 25s,
    // the next `continue_pending_stock_walks` tick MUST promote to a fresh
    // catalog scan and apply the live stock change on every interval.
    for (idx, expected_stock) in [0_i64, 3, 1, 7].into_iter().enumerate() {
        {
            let mut catalog = s.store.catalog.lock().expect("catalog lock");
            *catalog = vec![
                make_product("prod-good", "var-good", expected_stock),
                make_product("other-2", "v-other-2", 1),
            ];
        }

        // Advance to T - 5s (< 900s since last walk_started_at): continuation
        // retries `prod-bad` (0 catalog calls) and sets `catalog_retry_after = T + 25s`.
        let step_to_pre_poll = if idx == 0 { 865 } else { 895 };
        s.after(step_to_pre_poll);
        let cat_pre = s.store.catalog_calls.load(Ordering::SeqCst);
        worker::continue_pending_stock_walks(&s.app.state)
            .await
            .expect("pre-poll continuation");
        assert_eq!(
            s.store.catalog_calls.load(Ordering::SeqCst),
            cat_pre,
            "interval {idx}: pre-poll continuation before 900s must stay retry-only"
        );

        // At T: `poll_stock` honors `catalog_retry_after = T + 25s`.
        s.after(5);
        worker::poll_stock(&s.app.state)
            .await
            .expect("periodic poll honors active provider backoff");
        assert_eq!(
            s.store.catalog_calls.load(Ordering::SeqCst),
            cat_pre,
            "interval {idx}: poll_stock must still honor active catalog_retry_after"
        );

        // At T + 10s: continuation STILL honors `catalog_retry_after = T + 25s`.
        s.after(10);
        worker::continue_pending_stock_walks(&s.app.state)
            .await
            .expect("mid-backoff continuation");
        assert_eq!(
            s.store.catalog_calls.load(Ordering::SeqCst),
            cat_pre,
            "interval {idx}: continuation must still honor active catalog_retry_after"
        );

        // At T + 25s: provider backoff expires and `walk_started_at + 900s <= now`,
        // so `continue_pending_stock_walks` promotes to a fresh catalog scan.
        s.after(15);
        worker::continue_pending_stock_walks(&s.app.state)
            .await
            .expect("post-backoff overdue continuation promotes to fresh catalog scan");
        assert!(
            s.store.catalog_calls.load(Ordering::SeqCst) > cat_pre,
            "interval {idx}: overdue continuation must scan catalog once backoff expires"
        );

        let boots_avail: i64 = sqlx::query_scalar(
            "SELECT available_quantity FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
        )
        .bind(&s.seller.pubky)
        .fetch_one(&s.app.pool)
        .await
        .expect("boots_01 stock");
        assert_eq!(
            boots_avail, expected_stock,
            "interval {idx}: live listing stock must not starve across interleaved run_forever ticks"
        );

        let pending: Vec<String> = sqlx::query_scalar(
            "SELECT pending_missing_product_ids FROM connector_catalog_poll_state WHERE connection_id = $1",
        )
        .bind(s.connection)
        .fetch_one(&s.app.pool)
        .await
        .expect("pending missing retained");
        assert_eq!(
            pending,
            vec!["prod-bad".to_string()],
            "interval {idx}: prod-bad must stay queued for retry"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn post_await_lease_yield_preserves_retry_budget_at_max_attempts_one(pool: PgPool) {
    // Finding 4 regression: with `CONNECTOR_MAX_ATTEMPTS = 1`, yielding after
    // `mark_*_attempt_started_with_lease` (before invoking any provider write)
    // must NOT permanently consume the sole attempt or quarantine the row as
    // `max_attempts_exceeded` with 0 remote calls — for fresh pushes
    // (`lookup_first = false`), `lookup_first = true` pushes, and mirror actions.
    let mut settings = test_settings();
    settings.max_attempts = 1;
    settings.lease = Duration::from_secs(61);
    settings.provider_timeout = Duration::from_secs(30);
    let tick_secs = i64::try_from(settings.tick.as_secs()).expect("tick secs");
    let s = scenario_with_settings(pool, settings).await;
    settled_consume(&s.app).await;

    let push_id: uuid::Uuid =
        sqlx::query_scalar("SELECT id FROM connector_order_push WHERE pubky_order_id = $1::uuid")
            .bind(&s.order.order_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("push id");

    // Part A: fresh push (`lookup_first = false`) stalls inside
    // `mark_push_attempt_started_with_lease` past the renewed-lease margin via
    // an advisory-locked BEFORE UPDATE trigger that fires only when clearing
    // `unstarted_claim_attempts` (not during `claim_due_pushes`).
    let lock_key: i64 = 73_237_004;
    sqlx::query(&format!(
        "CREATE FUNCTION pause_push_mark_started() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
             IF OLD.unstarted_claim_attempts IS NOT NULL \
                AND NEW.unstarted_claim_attempts IS NULL THEN \
                 PERFORM pg_advisory_xact_lock({lock_key}); \
             END IF; \
             RETURN NEW; \
         END; \
         $$"
    ))
    .execute(&s.app.pool)
    .await
    .expect("create pause_push_mark_started function");
    sqlx::query(
        "CREATE TRIGGER pause_push_mark_started_trg \
         BEFORE UPDATE OF unstarted_claim_attempts ON connector_order_push \
         FOR EACH ROW EXECUTE FUNCTION pause_push_mark_started()",
    )
    .execute(&s.app.pool)
    .await
    .expect("attach pause_push_mark_started_trg");

    let mut hold_tx = s.app.pool.begin().await.expect("begin advisory lock tx");
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(lock_key)
        .execute(&mut *hold_tx)
        .await
        .expect("acquire advisory lock");

    let state_a = s.app.state.clone();
    let task_a = tokio::spawn(async move { worker::drive_pushes(&state_a, 10).await });

    let blocked_a = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_locks \
                     WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
                       AND locktype = 'advisory' \
                       AND NOT granted \
                 )",
            )
            .fetch_one(&s.app.pool)
            .await
            .expect("poll pg_locks for fresh push");
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        blocked_a.is_ok(),
        "fresh push must block inside mark_push_attempt_started_with_lease"
    );

    // Advance +32 s: renewed lease (t0 + 61s) now has 29s (< 30s timeout).
    s.after(32);
    hold_tx.commit().await.expect("release advisory lock");
    task_a
        .await
        .expect("join fresh push yield")
        .expect("fresh push yields cleanly");

    // Drop the one-shot test trigger now that Part A's wait completed.
    sqlx::query("DROP TRIGGER pause_push_mark_started_trg ON connector_order_push")
        .execute(&s.app.pool)
        .await
        .expect("drop trigger");
    sqlx::query("DROP FUNCTION pause_push_mark_started()")
        .execute(&s.app.pool)
        .await
        .expect("drop function");

    assert_eq!(
        s.store.pushes(),
        0,
        "fresh push must yield without calling push_order"
    );
    let (state_a, attempts_a, floor_a, reason_a): (String, i32, i32, Option<String>) =
        sqlx::query_as(
            "SELECT state, attempts, attempt_floor, quarantine_reason \
             FROM connector_order_push WHERE id = $1",
        )
        .bind(push_id)
        .fetch_one(&s.app.pool)
        .await
        .expect("fresh push row after post-await yield");
    assert_eq!(state_a, "pending");
    assert_eq!(
        attempts_a, 0,
        "post-await yield on fresh push must refund its unstarted attempt"
    );
    assert_eq!(
        floor_a, 0,
        "valid unstarted refund must not bump attempt_floor"
    );
    assert_eq!(reason_a, None);

    // Part B: `lookup_first = true` push at `max_attempts = 1` (simulating a
    // reclaimed unstarted sending claim at attempts = 1) stalls inside
    // `mark_push_attempt_started_with_lease`, yields, and MUST still succeed
    // on the next tick rather than quarantining as `max_attempts_exceeded`.
    let mut claim_b = ledger::claim_next_push(
        &s.app.pool,
        s.app.clock.now() + chrono::Duration::seconds(tick_secs),
        Duration::from_secs(61),
        &["shopify".to_string()],
    )
    .await
    .expect("seed unstarted sending claim")
    .expect("push claimed");
    assert_eq!(claim_b.row.attempts, 1);

    // Direct SQL guard: `mark_push_attempt_started_with_lease` MUST reject an
    // already-lapsed lease (`now >= lease_until`) without extending it.
    let orig_push_lease = claim_b.row.lease_until.expect("push lease_until");
    let expired_push_started = ledger::mark_push_attempt_started_with_lease(
        &s.app.pool,
        &mut claim_b.row,
        orig_push_lease + chrono::Duration::seconds(61),
        orig_push_lease,
    )
    .await
    .expect("expired push lease check");
    assert!(
        !expired_push_started,
        "mark_push_attempt_started_with_lease must reject an already-expired lease"
    );
    let db_push_lease: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT lease_until FROM connector_order_push WHERE id = $1")
            .bind(push_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("push lease after rejected renewal");
    assert_eq!(
        db_push_lease,
        Some(orig_push_lease),
        "rejected expired push renewal must not extend lease_until"
    );

    // Expire its unstarted sending lease so Worker B reclaims with `lookup_first = true`
    // and reuses `attempts = 1`.
    s.after(tick_secs + 62);

    let find_gate = s.store.open_find_gate();
    let state_b = s.app.state.clone();
    let task_b = tokio::spawn(async move { worker::drive_pushes(&state_b, 10).await });
    find_gate.entered.notified().await;
    s.after(29);
    let mut lock_b = s.app.pool.begin().await.expect("begin lock_b");
    sqlx::query("SELECT id FROM connector_order_push WHERE id = $1 FOR UPDATE")
        .bind(push_id)
        .fetch_one(&mut *lock_b)
        .await
        .expect("lock push row for Part B");
    find_gate.release.notify_one();

    let blocked_b = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE datname = current_database() \
                       AND wait_event_type = 'Lock' \
                       AND query LIKE '%unstarted_claim_attempts = NULL%' \
                 )",
            )
            .fetch_one(&s.app.pool)
            .await
            .expect("poll pg_stat_activity Part B");
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(blocked_b.is_ok(), "Part B must block on push row lock");

    s.after(32);
    lock_b.commit().await.expect("release lock_b");
    task_b
        .await
        .expect("join Part B")
        .expect("Part B yields cleanly");

    assert_eq!(s.store.pushes(), 0);
    let (state_b, attempts_b, unstarted_b): (String, i32, Option<i32>) = sqlx::query_as(
        "SELECT state, attempts, unstarted_claim_attempts \
         FROM connector_order_push WHERE id = $1",
    )
    .bind(push_id)
    .fetch_one(&s.app.pool)
    .await
    .expect("push row after lookup_first yield");
    assert_eq!(state_b, "sending");
    assert_eq!(attempts_b, 1);
    assert_eq!(
        unstarted_b,
        Some(1),
        "lookup_first yield must restore unstarted_claim_attempts = attempts"
    );

    // Next tick reclaims with `attempts = 1` (<= max_attempts = 1) and creates
    // the remote order instead of quarantining as `max_attempts_exceeded`.
    s.after(tick_secs);
    worker::drive_pushes(&s.app.state, 10)
        .await
        .expect("next tick creates remote order at max_attempts = 1");
    let (final_push_state, final_ext, final_reason, final_attempts) = s.push().await;
    assert_eq!(final_push_state, "created");
    assert_eq!(final_ext.as_deref(), Some("ext-1"));
    assert_eq!(final_reason, None);
    assert_eq!(final_attempts, 1);
    assert_eq!(s.store.pushes(), 1);

    // Part C: refund mirror action at `max_attempts = 1` stalls inside
    // `mark_action_attempt_started_with_lease`, yields, refunds its attempt,
    // and mirrors cleanly on the next tick.
    queue_refund(&s, "rf-max1-yield", 1_500).await;
    let action_id: uuid::Uuid = sqlx::query_scalar(
        "SELECT id FROM connector_order_actions WHERE action_key = 'rf-max1-yield'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("refund action id");

    let rt_gate = s.store.open_refunded_total_gate();
    let state_c = s.app.state.clone();
    let task_c = tokio::spawn(async move { worker::drive_actions(&state_c, 10).await });
    rt_gate.entered.notified().await;
    s.after(29);

    let mut lock_c = s.app.pool.begin().await.expect("begin lock_c");
    sqlx::query("SELECT id FROM connector_order_push WHERE id = $1 FOR UPDATE")
        .bind(push_id)
        .fetch_one(&mut *lock_c)
        .await
        .expect("lock push row for Part C");
    rt_gate.release.notify_one();

    let blocked_c = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE datname = current_database() \
                       AND wait_event_type = 'Lock' \
                       AND query LIKE '%FROM connector_order_push%' \
                       AND query LIKE '%FOR NO KEY UPDATE%' \
                 )",
            )
            .fetch_one(&s.app.pool)
            .await
            .expect("poll pg_stat_activity Part C");
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(blocked_c.is_ok(), "Part C must block on parent push lock");

    s.after(32);
    lock_c.commit().await.expect("release lock_c");
    task_c
        .await
        .expect("join Part C")
        .expect("Part C yields cleanly");

    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 0);
    let (act_state, act_attempts, act_floor, act_lease): (
        String,
        i32,
        i32,
        Option<chrono::DateTime<chrono::Utc>>,
    ) = sqlx::query_as(
        "SELECT state, attempts, attempt_floor, lease_until \
         FROM connector_order_actions WHERE id = $1",
    )
    .bind(action_id)
    .fetch_one(&s.app.pool)
    .await
    .expect("action row after post-await yield");
    assert_eq!(act_state, "pending");
    assert_eq!(
        act_attempts, 0,
        "post-await action yield must refund its unstarted attempt"
    );
    assert_eq!(act_floor, 0);
    assert_eq!(act_lease, None);

    s.after(tick_secs);
    worker::drive_actions(&s.app.state, 10)
        .await
        .expect("next tick mirrors refund cleanly at max_attempts = 1");
    assert_eq!(s.store.refund_calls.load(Ordering::SeqCst), 1);
    let final_act_state: String =
        sqlx::query_scalar("SELECT state FROM connector_order_actions WHERE id = $1")
            .bind(action_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("final action state");
    assert_eq!(final_act_state, "done");
}
