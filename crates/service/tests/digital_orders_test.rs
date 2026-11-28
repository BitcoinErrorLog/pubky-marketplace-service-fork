//! Digital delivery, service Wave 1 slice 2 (digital-delivery-design.md
//! §3.4–§3.6, §4.2, §6 rows B3, B4, C4, C5, D1, D3–D11, E1–E4, E6, E9, G1):
//! digital checkout, the confirm-time pin on every confirming rail, the
//! buyer's download read, and the physical edges a digital order refuses.
//! Payments are confirmed through the real sandbox command, the Paykit
//! worker poll against the Paykit double, and verified PayPal IPN fixtures.

mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::paykit_review::{poll_now, status_confirmed};
use common::*;
use marketplace_domain::commands::DigitalDeliveryKind;
use marketplace_service::clock::Clock;
use marketplace_service::config::Config;
use marketplace_service::digital::{version_aad, DigitalKeys};
use marketplace_service::handlers::digital_orders::{
    purge_idle_read_buckets, READ_RATE_LIMIT_IDLE,
};
use marketplace_service::http::build_router;
use marketplace_service::payments::attempt_reference;
use marketplace_service::workers::{
    assume_due_deliveries, complete_due_delivered_orders, drain_outbox, expire_due_payment_windows,
    run_once,
};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::sync::atomic::{AtomicU64, Ordering};
use tower::util::ServiceExt;
use uuid::Uuid;

const TEXT_V1: &str = "LICENCE-V1-SENTINEL";
const TEXT_V2: &str = "LICENCE-V2-SENTINEL";
const DELIVERABLE_ID: &str = "4f1c0e7a2b6d4c85a9e3f1027b5d6c38";
const FILE_KEY: &str = "b7c1d2e3f4a5968778695a4b3c2d1e0ff0e1d2c3b4a5968778695a4b3c2d1e0f";
const FILE_IV: &str = "0a1b2c3d4e5f60718293a4b5";
const PLAINTEXT_BLAKE3: &str = "1111111111111111111111111111111111111111111111111111111111111111";
/// The gross of `tests/fixtures/paypal_ipn/completed.ipn`.
const PAYPAL_TOTAL_MINOR: i64 = 13_700;

static NUMBER: AtomicU64 = AtomicU64::new(1);

fn next() -> u64 {
    NUMBER.fetch_add(1, Ordering::Relaxed)
}

fn with_digital(app: TestApp) -> TestApp {
    let state = app.state.clone().with_digital(Some(test_digital_keys()));
    TestApp {
        router: build_router(state.clone()),
        pool: app.pool,
        clock: app.clock,
        state,
    }
}

fn aggregate(seller: &str, listing_id: &str) -> String {
    format!("listing:{seller}_{listing_id}")
}

/// Registers `listing_id` for `seller` with the given methods and price.
async fn register(
    app: &TestApp,
    seller: &TestActor,
    listing_id: &str,
    methods: Value,
    unit_price: Value,
    quantity: i64,
) {
    let mut command = register_command(&seller.pubky, quantity);
    command["command_id"] = json!(indexed_command_id(0xd400, next()));
    command["aggregate_id"] = json!(aggregate(&seller.pubky, listing_id));
    command["payload"]["listing_id"] = json!(listing_id);
    command["payload"]["fulfillment_methods"] = methods;
    command["payload"]["unit_price"] = unit_price;
    let (status, body) = execute(app, &seller.token, &command).await;
    assert_eq!(status, StatusCode::OK, "register failed: {body}");
}

fn usd(amount_minor: i64) -> Value {
    json!({ "amount_minor": amount_minor, "currency": "USD", "exponent": 2 })
}

fn sat(amount_minor: i64) -> Value {
    json!({ "amount_minor": amount_minor, "currency": "SAT", "exponent": 0 })
}

async fn set_delivery(
    app: &TestApp,
    seller: &TestActor,
    listing_id: &str,
    expected_version: i64,
    delivery: Value,
) -> (StatusCode, Value) {
    execute(
        app,
        &seller.token,
        &json!({
            "version": 1,
            "command_id": indexed_command_id(0xd500, next()),
            "aggregate_id": aggregate(&seller.pubky, listing_id),
            "expected_revision": 0,
            "issued_at": "2026-08-19T22:00:00.000Z",
            "kind": "digital_delivery.set",
            "payload": { "expected_version": expected_version, "delivery": delivery },
        }),
    )
    .await
}

async fn set_text(app: &TestApp, seller: &TestActor, listing_id: &str, version: i64, text: &str) {
    let (status, body) = set_delivery(
        app,
        seller,
        listing_id,
        version,
        json!({ "kind": "text", "text": text }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "set failed: {body}");
}

async fn listing_revision(app: &TestApp, seller: &str, listing_id: &str) -> i64 {
    sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
        .bind(aggregate(seller, listing_id))
        .fetch_one(&app.pool)
        .await
        .expect("listing row")
}

async fn checkout(
    app: &TestApp,
    buyer: &TestActor,
    lines: Vec<(String, String, Option<&str>)>,
    with_address: bool,
) -> (StatusCode, Value) {
    let command_id = indexed_command_id(0xd600, next());
    let mut resolved = Vec::new();
    for (seller, listing_id, fulfillment) in lines {
        let mut line = json!({
            "listing_aggregate_id": aggregate(&seller, &listing_id),
            "expected_revision": listing_revision(app, &seller, &listing_id).await,
            "quantity": 1,
        });
        if let Some(fulfillment) = fulfillment {
            line["fulfillment"] = json!(fulfillment);
        }
        resolved.push(line);
    }
    let mut payload = json!({ "lines": resolved, "guarantee_policy_version": 1 });
    if with_address {
        payload["delivery_address"] = json!({
            "name": "Alice Buyer", "line1": "1 Market Street", "line2": "",
            "city": "New York", "region": "NY", "postal_code": "10001", "country_code": "US",
        });
    }
    execute(
        app,
        &buyer.token,
        &json!({
            "version": 1,
            "command_id": command_id,
            "aggregate_id": format!("checkout:{command_id}"),
            "expected_revision": 0,
            "issued_at": "2026-08-19T22:00:00.000Z",
            "kind": "checkout.create",
            "payload": payload,
        }),
    )
    .await
}

struct DigitalOrder {
    order_id: String,
    payment_id: String,
}

async fn digital_checkout(
    app: &TestApp,
    seller: &TestActor,
    buyer: &TestActor,
    listing_id: &str,
) -> DigitalOrder {
    let (status, body) = checkout(
        app,
        buyer,
        vec![(
            seller.pubky.clone(),
            listing_id.to_string(),
            Some("digital"),
        )],
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "digital checkout failed: {body}");
    DigitalOrder {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string(),
    }
}

async fn sandbox_confirm(app: &TestApp, buyer: &TestActor, order: &DigitalOrder) -> Value {
    let (status, body) = execute(
        app,
        &buyer.token,
        &payment_command(&order.payment_id, 1, "confirmed", 1, next()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "sandbox confirm failed: {body}");
    body
}

async fn order_facts(app: &TestApp, order_id: &str) -> (String, bool, String, Option<String>) {
    sqlx::query_as(
        "SELECT o.state, o.receipt_id IS NOT NULL, p.state, p.review_reason \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
    )
    .bind(order_id)
    .fetch_one(&app.pool)
    .await
    .expect("order facts")
}

async fn read_delivery(app: &TestApp, token: &str, order_id: &str) -> (StatusCode, String, Value) {
    let (status, headers, body) = read_delivery_response(app, token, order_id).await;
    let cache = headers
        .get("cache-control")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    (status, cache, body)
}

async fn read_delivery_response(
    app: &TestApp,
    token: &str,
    order_id: &str,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let response = app
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/v1/orders/{order_id}/digital-delivery/0"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .expect("request builds"),
        )
        .await
        .expect("request executes");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = http_body_util::BodyExt::collect(response.into_body())
        .await
        .expect("body")
        .to_bytes();
    (
        status,
        headers,
        serde_json::from_slice(&bytes).expect("json body"),
    )
}

/// `Retry-After` is present, a positive integer, and the bucket's wait.
fn assert_retry_after(headers: &axum::http::HeaderMap, expected: i64) {
    assert_retry_after_value(
        headers
            .get(axum::http::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        expected,
    );
}

fn assert_retry_after_value(raw: Option<&str>, expected: i64) {
    let raw = raw.expect("Retry-After header is missing");
    let seconds: i64 = raw
        .parse()
        .unwrap_or_else(|_| panic!("Retry-After {raw:?} is not an integer"));
    assert!(
        seconds > 0,
        "Retry-After must be a positive integer, got {seconds}"
    );
    assert_eq!(seconds, expected);
}

async fn insert_read_bucket(
    pool: &PgPool,
    bucket: &str,
    tokens: f64,
    updated_at: chrono::DateTime<chrono::Utc>,
) {
    sqlx::query(
        "INSERT INTO digital_read_rate_limits (bucket, tokens, updated_at) VALUES ($1, $2, $3)",
    )
    .bind(bucket)
    .bind(tokens)
    .bind(updated_at)
    .execute(pool)
    .await
    .expect("insert read bucket");
}

async fn read_bucket_exists(pool: &PgPool, bucket: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM digital_read_rate_limits WHERE bucket = $1)")
        .bind(bucket)
        .fetch_one(pool)
        .await
        .expect("bucket lookup")
}

async fn access_rows(app: &TestApp, order_id: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM order_digital_access WHERE order_id = $1::uuid")
        .bind(order_id)
        .fetch_one(&app.pool)
        .await
        .expect("access rows")
}

async fn order_revision(app: &TestApp, order_id: &str) -> i64 {
    sqlx::query_scalar("SELECT revision FROM orders WHERE id = $1::uuid")
        .bind(order_id)
        .fetch_one(&app.pool)
        .await
        .expect("order revision")
}

async fn order_action(
    app: &TestApp,
    token: &str,
    kind: &str,
    order_id: &str,
    payload: Value,
) -> (StatusCode, Value) {
    let revision = order_revision(app, order_id).await;
    execute(
        app,
        token,
        &order_command(kind, order_id, revision, payload, next()),
    )
    .await
}

async fn stock(app: &TestApp, seller: &str, listing_id: &str) -> (i64, i64, i64) {
    sqlx::query_as(
        "SELECT available_quantity, reserved_quantity, sold_quantity FROM listings \
         WHERE aggregate_id = $1",
    )
    .bind(aggregate(seller, listing_id))
    .fetch_one(&app.pool)
    .await
    .expect("stock")
}

/// A text listing, a paid-by-sandbox all-instant order on it.
async fn delivered_text_order(
    app: &TestApp,
    seller: &TestActor,
    buyer: &TestActor,
) -> DigitalOrder {
    register(app, seller, "guide_01", json!(["digital"]), usd(900), 5).await;
    set_text(app, seller, "guide_01", 0, TEXT_V1).await;
    let order = digital_checkout(app, seller, buyer, "guide_01").await;
    sandbox_confirm(app, buyer, &order).await;
    order
}

async fn keyed_app(pool: PgPool) -> (TestApp, DeliverableServer) {
    test_app_with_digital(pool, Some(test_digital_keys()), Config::for_tests()).await
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn mixed_cart_splits_digital_into_own_order(pool: PgPool) {
    let (app, _server) = keyed_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    register(&app, &seller, "guide_01", json!(["digital"]), usd(900), 5).await;
    set_text(&app, &seller, "guide_01", 0, TEXT_V1).await;
    register(
        &app,
        &seller,
        "boots_02",
        json!(["shipping"]),
        usd(4_000),
        5,
    )
    .await;

    // Without an address the shipped group refuses the whole checkout.
    let lines = || {
        vec![
            (
                seller.pubky.clone(),
                "guide_01".to_string(),
                Some("digital"),
            ),
            (seller.pubky.clone(), "boots_02".to_string(), None),
        ]
    };
    let (status, body) = checkout(&app, &buyer, lines(), false).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    let (status, body) = checkout(&app, &buyer, lines(), true).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let orders = body["result"]["orders"].as_array().expect("orders");
    assert_eq!(orders.len(), 2, "one order per (seller, method)");
    let digital = orders
        .iter()
        .find(|order| order["fulfillment"] == json!("digital"))
        .expect("digital order");
    let shipped = orders
        .iter()
        .find(|order| order["fulfillment"] == json!("shipping"))
        .expect("shipped order");
    assert_eq!(digital["lines"][0]["digital_kind"], json!("text"));
    assert!(shipped["lines"][0].get("digital_kind").is_none());
    let rows: Vec<(String, bool, i64)> = sqlx::query_as(
        "SELECT fulfillment, delivery_address IS NULL, shipping_minor FROM orders \
         ORDER BY fulfillment",
    )
    .fetch_all(&app.pool)
    .await
    .expect("orders");
    assert_eq!(
        rows,
        vec![
            ("digital".to_string(), true, 0),
            ("shipping".to_string(), false, 1_200)
        ],
        "only the shipped order carries the address and the shipping charge"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn checkout_refused_when_deliverable_missing(pool: PgPool) {
    let (app, _server) = keyed_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    register(&app, &seller, "guide_01", json!(["digital"]), usd(900), 5).await;
    let lines = vec![(
        seller.pubky.clone(),
        "guide_01".to_string(),
        Some("digital"),
    )];
    let (status, body) = checkout(&app, &buyer, lines.clone(), false).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("digital_delivery_not_ready"));
    set_text(&app, &seller, "guide_01", 0, TEXT_V1).await;
    let (status, body) = checkout(&app, &buyer, lines, false).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn clear_refused_while_pending_or_live(pool: PgPool) {
    let (app, _server) = keyed_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    register(&app, &seller, "guide_01", json!(["digital"]), usd(900), 5).await;
    set_text(&app, &seller, "guide_01", 0, TEXT_V1).await;
    let clear = |version: i64| {
        json!({
            "version": 1,
            "command_id": indexed_command_id(0xd700, next()),
            "aggregate_id": aggregate(&seller.pubky, "guide_01"),
            "expected_revision": 0,
            "issued_at": "2026-08-19T22:00:00.000Z",
            "kind": "digital_delivery.clear",
            "payload": { "expected_version": version },
        })
    };
    let order = digital_checkout(&app, &seller, &buyer, "guide_01").await;
    // Pending payment.
    let (status, body) = execute(&app, &seller.token, &clear(1)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("digital_delivery_in_use"));
    // Paid and still downloading.
    sandbox_confirm(&app, &buyer, &order).await;
    let (status, body) = execute(&app, &seller.token, &clear(1)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("digital_delivery_in_use"));
    // Ended: the refund is recorded, and the listing can be cleared.
    let (status, body) = order_action(
        &app,
        &seller.token,
        "refund.record_external",
        &order.order_id,
        json!({ "amount_minor": 900, "transaction_id": "manual-refund-1" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = execute(&app, &seller.token, &clear(1)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn kind_change_refused_while_pending_or_live(pool: PgPool) {
    let (app, _server) = keyed_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    register(&app, &seller, "guide_01", json!(["digital"]), usd(900), 5).await;
    set_text(&app, &seller, "guide_01", 0, TEXT_V1).await;
    let order = digital_checkout(&app, &seller, &buyer, "guide_01").await;
    let link = json!({ "kind": "link", "url": "https://example.com/course" });
    let (status, body) = set_delivery(&app, &seller, "guide_01", 1, link.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("digital_delivery_in_use"));
    sandbox_confirm(&app, &buyer, &order).await;
    let (status, body) = set_delivery(&app, &seller, "guide_01", 1, link.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    // A same-kind new version is always allowed.
    set_text(&app, &seller, "guide_01", 1, TEXT_V2).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn new_version_keeps_existing_pins(pool: PgPool) {
    let (app, _server) = keyed_app(pool).await;
    let seller = new_actor(&app).await;
    let early = new_actor(&app).await;
    let late = new_actor(&app).await;
    register(&app, &seller, "guide_01", json!(["digital"]), usd(900), 5).await;
    set_text(&app, &seller, "guide_01", 0, TEXT_V1).await;
    let paid_v1 = digital_checkout(&app, &seller, &early, "guide_01").await;
    sandbox_confirm(&app, &early, &paid_v1).await;
    let pending = digital_checkout(&app, &seller, &late, "guide_01").await;
    set_text(&app, &seller, "guide_01", 1, TEXT_V2).await;
    sandbox_confirm(&app, &late, &pending).await;

    let pin = |order_id: String| {
        let pool = app.pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT version FROM order_digital_pins WHERE order_id = $1::uuid",
            )
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .expect("pin")
        }
    };
    assert_eq!(
        pin(paid_v1.order_id.clone()).await,
        1,
        "live orders keep their pin"
    );
    assert_eq!(
        pin(pending.order_id.clone()).await,
        2,
        "pending orders pin the current version"
    );
    let versions: Vec<i64> = sqlx::query_scalar(
        "SELECT version FROM listing_digital_versions WHERE listing_aggregate_id = $1 ORDER BY version",
    )
    .bind(aggregate(&seller.pubky, "guide_01"))
    .fetch_all(&app.pool)
    .await
    .expect("versions");
    assert_eq!(versions, vec![1, 2], "a pinned version is never deleted");
    let (_, owner) = {
        let (status, body) = send(
            app.router.clone(),
            "GET",
            &format!(
                "/v1/listings/{}/digital-delivery",
                aggregate(&seller.pubky, "guide_01")
            ),
            Some(&seller.token),
            &Value::Null,
        )
        .await;
        (status, body)
    };
    assert_eq!(
        owner["pinned_versions"],
        json!([{ "version": 1, "live_orders": 1 }, { "version": 2, "live_orders": 1 }])
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn instant_confirm_delivers_on_every_path(pool: PgPool) {
    let (app, paykit, _ipn) = test_app_with_payments_and_ipn(pool.clone()).await;
    let app = with_digital(app);

    // Sandbox.
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = delivered_text_order(&app, &seller, &buyer).await;
    let (state, receipt, payment, _) = order_facts(&app, &order.order_id).await;
    assert_eq!(
        (state.as_str(), receipt, payment.as_str()),
        ("delivered", true, "confirmed")
    );
    assert_eq!(
        stock(&app, &seller.pubky, "guide_01").await,
        (4, 0, 1),
        "one stock conversion"
    );

    // Paykit (Bitcoin).
    let btc_seller = new_actor(&app).await;
    let btc_buyer = new_actor(&app).await;
    let (order_id, _reference) =
        bitcoin_digital_order(&app, &paykit, &btc_seller, &btc_buyer).await;
    let reference = attempt_reference(Uuid::parse_str(&order_id).expect("order uuid"), 1);
    paykit.set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&app, app.clock.now()).await >= 1);
    let (state, receipt, payment, _) = order_facts(&app, &order_id).await;
    assert_eq!(
        (state.as_str(), receipt, payment.as_str()),
        ("delivered", true, "confirmed")
    );
    assert_eq!(stock(&app, &btc_seller.pubky, "guide_01").await, (4, 0, 1));

    // PayPal IPN.
    let pp_seller = new_actor(&app).await;
    let pp_buyer = new_actor(&app).await;
    let pp_order = paypal_digital_order(&app, &pp_seller, &pp_buyer).await;
    assert_eq!(
        post_completed_ipn(&app, &pp_order.order_id).await,
        StatusCode::OK
    );
    let (state, receipt, _, _) = order_facts(&app, &pp_order.order_id).await;
    assert_eq!((state.as_str(), receipt), ("delivered", true));

    for (buyer, order_id) in [
        (&buyer, order.order_id.as_str()),
        (&btc_buyer, order_id.as_str()),
        (&pp_buyer, pp_order.order_id.as_str()),
    ] {
        let delivered: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM outbox WHERE kind = 'notification.order_delivered' \
             AND payload->>'aggregate_id' = 'order:' || $1 AND payload->>'recipient_pubky' = $2",
        )
        .bind(order_id)
        .bind(&buyer.pubky)
        .fetch_one(&app.pool)
        .await
        .expect("notification");
        assert_eq!(delivered, 1, "the buyer is told once for {order_id}");
    }
}

async fn bitcoin_digital_order(
    app: &TestApp,
    paykit: &FakePaykit,
    seller: &TestActor,
    buyer: &TestActor,
) -> (String, String) {
    bitcoin_order_with(
        app,
        paykit,
        seller,
        buyer,
        json!({ "kind": "text", "text": TEXT_V1 }),
    )
    .await
}

/// A SAT digital listing with `delivery`, checked out and bound to Bitcoin.
async fn bitcoin_order_with(
    app: &TestApp,
    paykit: &FakePaykit,
    seller: &TestActor,
    buyer: &TestActor,
    delivery: Value,
) -> (String, String) {
    paykit.set_allocation_mode("exclusive");
    common::paykit_review::enable_bitcoin(app, paykit, seller).await;
    register(app, seller, "guide_01", json!(["digital"]), sat(50_000), 5).await;
    let (status, body) = set_delivery(app, seller, "guide_01", 0, delivery).await;
    assert_eq!(status, StatusCode::OK, "set failed: {body}");
    let order = digital_checkout(app, seller, buyer, "guide_01").await;
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{}/payment-method", order.order_id),
        Some(&buyer.token),
        &json!({ "method": "bitcoin" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&app.pool, client, app.clock.now(), 30)
        .await
        .expect("activation delivers");
    (order.order_id, order.payment_id)
}

async fn paypal_digital_order(
    app: &TestApp,
    seller: &TestActor,
    buyer: &TestActor,
) -> DigitalOrder {
    let (status, body) = send(
        app.router.clone(),
        "PUT",
        "/v0/sellers/me/payment-config",
        Some(&seller.token),
        &json!({ "bitcoin_enabled": false, "paypal_merchant_email": "merchant@example.com" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "config put failed: {body}");
    register(
        app,
        seller,
        "guide_01",
        json!(["digital"]),
        usd(PAYPAL_TOTAL_MINOR),
        5,
    )
    .await;
    set_text(app, seller, "guide_01", 0, TEXT_V1).await;
    let order = digital_checkout(app, seller, buyer, "guide_01").await;
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{}/payment-method", order.order_id),
        Some(&buyer.token),
        &json!({ "method": "paypal" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    order
}

/// Posts the `tests/fixtures/paypal_ipn/{name}` IPN for `order_id`, with the
/// given fields replaced.
async fn post_ipn_fixture(
    app: &TestApp,
    name: &str,
    order_id: &str,
    overrides: &[(&str, &str)],
) -> StatusCode {
    let path = format!(
        "{}/tests/fixtures/paypal_ipn/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (field, value) in url::form_urlencoded::parse(text.trim_end().as_bytes()) {
        let value = if value == "{{ORDER_ID}}" {
            order_id.into()
        } else if let Some((_, replacement)) = overrides.iter().find(|(key, _)| *key == field) {
            (*replacement).into()
        } else {
            value
        };
        serializer.append_pair(&field, &value);
    }
    let (status, _) = send_bytes(
        app.router.clone(),
        "POST",
        "/v0/paypal/ipn",
        serializer.finish().into_bytes(),
    )
    .await;
    status
}

async fn post_completed_ipn(app: &TestApp, order_id: &str) -> StatusCode {
    post_ipn_fixture(app, "completed.ipn", order_id, &[]).await
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn late_completion_instant_ends_delivered(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let app = with_digital(app);
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, _) = bitcoin_digital_order(&app, &paykit, &seller, &buyer).await;
    let after = app.clock.now() + chrono::Duration::seconds(7_300);
    assert!(
        expire_due_payment_windows(&app.state, after)
            .await
            .expect("expire")
            >= 1
    );
    assert_eq!(order_facts(&app, &order_id).await.0, "cancelled");
    let reference = attempt_reference(Uuid::parse_str(&order_id).expect("order uuid"), 1);
    let mut late = status_confirmed("exclusive", true, 2);
    late["late_settlement"] = json!(true);
    paykit.set_status(&reference, late);
    assert!(poll_now(&app, after + chrono::Duration::seconds(60)).await >= 1);
    let (state, receipt, payment, reason) = order_facts(&app, &order_id).await;
    assert_eq!(
        (state.as_str(), receipt, payment.as_str()),
        ("delivered", true, "confirmed")
    );
    assert!(reason.is_none());
    let pins: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_digital_pins WHERE order_id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&app.pool)
            .await
            .expect("pins");
    assert_eq!(pins, 1, "late completion pins the line");
    assert_eq!(stock(&app, &seller.pubky, "guide_01").await, (4, 0, 1));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn refund_required_never_delivers(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let app = with_digital(app);
    let seller = new_actor(&app).await;
    let first = new_actor(&app).await;
    paykit.set_allocation_mode("exclusive");
    common::paykit_review::enable_bitcoin(&app, &paykit, &seller).await;
    register(
        &app,
        &seller,
        "guide_01",
        json!(["digital"]),
        sat(50_000),
        1,
    )
    .await;
    set_text(&app, &seller, "guide_01", 0, TEXT_V1).await;
    let first_order = digital_checkout(&app, &seller, &first, "guide_01").await;
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{}/payment-method", first_order.order_id),
        Some(&first.token),
        &json!({ "method": "bitcoin" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&app.pool, client, app.clock.now(), 30)
        .await
        .expect("activation");
    let after = app.clock.now() + chrono::Duration::seconds(7_300);
    expire_due_payment_windows(&app.state, after)
        .await
        .expect("expire");
    // The last copy sells to a second buyer.
    app.clock.set(after);
    let second = new_actor(&app).await;
    let second_order = digital_checkout(&app, &seller, &second, "guide_01").await;
    sandbox_confirm(&app, &second, &second_order).await;
    // The first buyer's money arrives late: nothing left to deliver.
    let reference = attempt_reference(Uuid::parse_str(&first_order.order_id).expect("uuid"), 1);
    let mut late = status_confirmed("exclusive", true, 2);
    late["late_settlement"] = json!(true);
    paykit.set_status(&reference, late);
    assert!(poll_now(&app, after + chrono::Duration::seconds(60)).await >= 1);
    let (state, receipt, payment, reason) = order_facts(&app, &first_order.order_id).await;
    assert_eq!((state.as_str(), receipt), ("cancelled", false));
    assert_eq!(
        (payment.as_str(), reason.as_deref()),
        ("manual_review", Some("refund_required"))
    );
    let pins: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM order_digital_pins WHERE order_id = $1::uuid")
            .bind(&first_order.order_id)
            .fetch_one(&app.pool)
            .await
            .expect("pins");
    assert_eq!(pins, 0);
    let (status, _, body) = read_delivery(&app, &first.token, &first_order.order_id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("not_paid"));
}

/// Removes the listing's current version behind the command guard, the
/// only way a confirm can find nothing to pin.
async fn drop_current_version(app: &TestApp, seller: &str) {
    sqlx::query(
        "DELETE FROM listing_digital_versions WHERE listing_aggregate_id = $1 \
         AND superseded_at IS NULL",
    )
    .bind(aggregate(seller, "guide_01"))
    .execute(&app.pool)
    .await
    .expect("drop current version");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn confirm_with_nothing_to_pin_refund_required(pool: PgPool) {
    let (app, paykit, _ipn) = test_app_with_payments_and_ipn(pool.clone()).await;
    let app = with_digital(app);

    // Paykit.
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, _) = bitcoin_digital_order(&app, &paykit, &seller, &buyer).await;
    assert_eq!(
        stock(&app, &seller.pubky, "guide_01").await,
        (4, 1, 0),
        "held at bind"
    );
    drop_current_version(&app, &seller.pubky).await;
    let reference = attempt_reference(Uuid::parse_str(&order_id).expect("uuid"), 1);
    paykit.set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&app, app.clock.now()).await >= 1);
    let (state, receipt, payment, reason) = order_facts(&app, &order_id).await;
    assert_eq!((state.as_str(), receipt), ("cancelled", false));
    assert_eq!(
        (payment.as_str(), reason.as_deref()),
        ("manual_review", Some("refund_required"))
    );
    assert_eq!(
        stock(&app, &seller.pubky, "guide_01").await,
        (5, 0, 0),
        "hold released"
    );
    for recipient in [&buyer.pubky, &seller.pubky] {
        let notified: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM outbox WHERE kind = 'notification.payment_refund_required' \
             AND payload->>'aggregate_id' = 'order:' || $1 AND payload->>'recipient_pubky' = $2",
        )
        .bind(&order_id)
        .bind(recipient)
        .fetch_one(&app.pool)
        .await
        .expect("notification");
        assert_eq!(notified, 1, "{recipient} notified");
    }

    // PayPal IPN.
    let pp_seller = new_actor(&app).await;
    let pp_buyer = new_actor(&app).await;
    let pp_order = paypal_digital_order(&app, &pp_seller, &pp_buyer).await;
    drop_current_version(&app, &pp_seller.pubky).await;
    assert_eq!(
        post_completed_ipn(&app, &pp_order.order_id).await,
        StatusCode::OK
    );
    let (state, receipt, payment, reason) = order_facts(&app, &pp_order.order_id).await;
    assert_eq!((state.as_str(), receipt), ("cancelled", false));
    assert_eq!(
        (payment.as_str(), reason.as_deref()),
        ("manual_review", Some("refund_required"))
    );

    // Sandbox: the same refund-required shape (Sol P1).
    let sb_seller = new_actor(&app).await;
    let sb_buyer = new_actor(&app).await;
    register(
        &app,
        &sb_seller,
        "guide_01",
        json!(["digital"]),
        usd(900),
        5,
    )
    .await;
    set_text(&app, &sb_seller, "guide_01", 0, TEXT_V1).await;
    let sb_order = digital_checkout(&app, &sb_seller, &sb_buyer, "guide_01").await;
    drop_current_version(&app, &sb_seller.pubky).await;
    let (status, body) = execute(
        &app,
        &sb_buyer.token,
        &payment_command(&sb_order.payment_id, 1, "confirmed", 1, next()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"]["receipt"], Value::Null);
    let (state, receipt, payment, reason) = order_facts(&app, &sb_order.order_id).await;
    assert_eq!((state.as_str(), receipt), ("cancelled", false));
    assert_eq!(
        (payment.as_str(), reason.as_deref()),
        ("manual_review", Some("refund_required"))
    );
    assert_eq!(
        stock(&app, &sb_seller.pubky, "guide_01").await,
        (5, 0, 0),
        "hold released"
    );
    for recipient in [&sb_buyer.pubky, &sb_seller.pubky] {
        let notified: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM outbox WHERE kind = 'notification.payment_refund_required' \
             AND payload->>'aggregate_id' = 'order:' || $1 AND payload->>'recipient_pubky' = $2",
        )
        .bind(&sb_order.order_id)
        .bind(recipient)
        .fetch_one(&app.pool)
        .await
        .expect("notification");
        assert_eq!(notified, 1, "{recipient} notified");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn nothing_to_pin_not_retried(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let app = with_digital(app);
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, _) = bitcoin_digital_order(&app, &paykit, &seller, &buyer).await;
    drop_current_version(&app, &seller.pubky).await;
    let reference = attempt_reference(Uuid::parse_str(&order_id).expect("uuid"), 1);
    paykit.set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&app, app.clock.now()).await >= 1);
    let payment_id = order_facts_payment_id(&app.pool, &order_id).await;
    let count_events = || async {
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM events WHERE aggregate_id IN ($1, $2)")
            .bind(format!("order:{order_id}"))
            .bind(format!("payment:{payment_id}"))
            .fetch_one(&app.pool)
            .await
            .expect("events")
    };
    let before = count_events().await;
    for minutes in [1, 5, 30] {
        poll_now(&app, app.clock.now() + chrono::Duration::minutes(minutes)).await;
    }
    assert_eq!(
        count_events().await,
        before,
        "the observation was consumed; nothing re-runs"
    );
    let (state, receipt, payment, reason) = order_facts(&app, &order_id).await;
    assert_eq!((state.as_str(), receipt), ("cancelled", false));
    assert_eq!(
        (payment.as_str(), reason.as_deref()),
        ("manual_review", Some("refund_required"))
    );
}

async fn order_facts_payment_id(pool: &PgPool, order_id: &str) -> Uuid {
    sqlx::query_scalar("SELECT payment_id FROM orders WHERE id = $1::uuid")
        .bind(order_id)
        .fetch_one(pool)
        .await
        .expect("payment id")
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn version_open_failure_aborts_and_retries(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let app = with_digital(app);
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, _) = bitcoin_digital_order(&app, &paykit, &seller, &buyer).await;
    let listing = aggregate(&seller.pubky, "guide_01");
    let (deliverable_id, good): (String, Vec<u8>) = sqlx::query_as(
        "SELECT deliverable_id, payload_ciphertext FROM listing_digital_versions \
         WHERE listing_aggregate_id = $1",
    )
    .bind(&listing)
    .fetch_one(&app.pool)
    .await
    .expect("version");
    let wrong = DigitalKeys::from_hex(&"a".repeat(64), None).expect("wrong key");
    let bad = wrong.seal(
        &version_aad(&listing, &deliverable_id, 1, DigitalDeliveryKind::Text),
        br#"{"text":"x"}"#,
    );
    sqlx::query("UPDATE listing_digital_versions SET payload_ciphertext = $2 WHERE listing_aggregate_id = $1")
        .bind(&listing)
        .bind(&bad)
        .execute(&app.pool)
        .await
        .expect("corrupt version");
    let reference = attempt_reference(Uuid::parse_str(&order_id).expect("uuid"), 1);
    paykit.set_status(&reference, status_confirmed("exclusive", true, 2));
    poll_now(&app, app.clock.now()).await;
    let (state, receipt, payment, _) = order_facts(&app, &order_id).await;
    assert_eq!(
        (state.as_str(), receipt, payment.as_str()),
        ("pending_payment", false, "awaiting_entitlement"),
        "the receipt transaction aborted"
    );
    sqlx::query("UPDATE listing_digital_versions SET payload_ciphertext = $2 WHERE listing_aggregate_id = $1")
        .bind(&listing)
        .bind(&good)
        .execute(&app.pool)
        .await
        .expect("restore version");
    assert!(poll_now(&app, app.clock.now() + chrono::Duration::minutes(1)).await >= 1);
    assert_eq!(
        order_facts(&app, &order_id).await.0,
        "delivered",
        "the retry delivers"
    );
}

fn ciphertext(plaintext_len: usize) -> Vec<u8> {
    (0..plaintext_len + 16).map(|i| (i % 251) as u8).collect()
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn buyer_reads_pinned_deliverable_after_receipt(pool: PgPool) {
    let (app, paykit, _ipn, server) = test_app_with_payments_and_digital(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let bytes = ciphertext(4_096);
    server.put(&seller.pubky, DELIVERABLE_ID, 1, bytes.clone());
    let (order_id, _) = bitcoin_order_with(
        &app,
        &paykit,
        &seller,
        &buyer,
        json!({
            "kind": "file",
            "deliverable_id": DELIVERABLE_ID,
            "version": 1,
            "key": FILE_KEY,
            "iv": FILE_IV,
            "ciphertext_blake3": blake3::hash(&bytes).to_hex().to_string(),
            "plaintext_blake3": PLAINTEXT_BLAKE3,
            "size_bytes": 4_096,
            "content_type": "application/pdf",
            "file_name": "field-guide.pdf",
        }),
    )
    .await;
    paykit_confirm(&app, &paykit, &order_id).await;

    let (status, cache, body) = read_delivery(&app, &buyer.token, &order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(cache, "no-store");
    assert_eq!(
        body,
        json!({
            "order_id": order_id,
            "lines": [{
                "line_index": 0,
                "listing_aggregate_id": aggregate(&seller.pubky, "guide_01"),
                "kind": "file",
                "seller_pubky": seller.pubky,
                "deliverable_id": DELIVERABLE_ID,
                "version": 1,
                "key": FILE_KEY,
                "iv": FILE_IV,
                "ciphertext_blake3": blake3::hash(&bytes).to_hex().to_string(),
                "plaintext_blake3": PLAINTEXT_BLAKE3,
                "content_type": "application/pdf",
                "file_name": "field-guide.pdf",
                "size_bytes": 4_096,
            }],
        })
    );
    assert_eq!(access_rows(&app, &order_id).await, 1);

    // Link and text lines return just their payload.
    let (_text_seller, text_buyer, text_order) = paykit_delivered_order(&app, &paykit).await;
    let (status, _, body) = read_delivery(&app, &text_buyer.token, &text_order.order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["lines"][0]["text"], json!(TEXT_V1));
    assert!(body["lines"][0].get("key").is_none());
}

/// Confirms a bound Bitcoin order through the Paykit worker poll.
async fn paykit_confirm(app: &TestApp, paykit: &FakePaykit, order_id: &str) {
    let reference = attempt_reference(Uuid::parse_str(order_id).expect("order uuid"), 1);
    paykit.set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(app, app.clock.now()).await >= 1);
}

/// A text order delivered by a real Paykit confirmation.
async fn paykit_delivered_order(
    app: &TestApp,
    paykit: &FakePaykit,
) -> (TestActor, TestActor, DigitalOrder) {
    let seller = new_actor(app).await;
    let buyer = new_actor(app).await;
    let (order_id, payment_id) = bitcoin_digital_order(app, paykit, &seller, &buyer).await;
    paykit_confirm(app, paykit, &order_id).await;
    assert_eq!(order_facts(app, &order_id).await.0, "delivered");
    (
        seller,
        buyer,
        DigitalOrder {
            order_id,
            payment_id,
        },
    )
}

async fn paykit_app(pool: PgPool) -> (TestApp, FakePaykit) {
    let (app, paykit, _ipn, _server) = test_app_with_payments_and_digital(pool).await;
    (app, paykit)
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn seller_cannot_read_buyer_delivery(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (seller, _buyer, order) = paykit_delivered_order(&app, &paykit).await;
    let (status, _, body) = read_delivery(&app, &seller.token, &order.order_id).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(access_rows(&app, &order.order_id).await, 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn outsider_cannot_read_digital_delivery(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (_seller, _buyer, order) = paykit_delivered_order(&app, &paykit).await;
    let outsider = new_actor(&app).await;
    let (status, _, body) = read_delivery(&app, &outsider.token, &order.order_id).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(!body.to_string().contains(TEXT_V1));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn unpaid_order_has_no_delivery(pool: PgPool) {
    let (app, _server) = keyed_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    register(&app, &seller, "guide_01", json!(["digital"]), usd(900), 5).await;
    set_text(&app, &seller, "guide_01", 0, TEXT_V1).await;
    let order = digital_checkout(&app, &seller, &buyer, "guide_01").await;
    let (status, cache, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(cache, "no-store");
    assert_eq!(body["error"]["reason"], json!("not_paid"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn ended_order_delivery_refused(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;
    let (status, body) = order_action(
        &app,
        &seller.token,
        "refund.record_external",
        &order.order_id,
        json!({ "amount_minor": 900, "transaction_id": "manual-refund-1" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("delivery_ended"));
    for ended in ["cancelled", "closed"] {
        sqlx::query("UPDATE orders SET state = $2 WHERE id = $1::uuid")
            .bind(&order.order_id)
            .bind(ended)
            .execute(&app.pool)
            .await
            .expect("state");
        let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
        assert_eq!(status, StatusCode::CONFLICT, "{ended}: {body}");
        assert_eq!(body["error"]["reason"], json!("delivery_ended"));
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn completed_digital_order_still_downloads(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (_seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;
    let later = app.clock.now() + chrono::Duration::days(app.state.config.auto_complete_days + 1);
    let completed = complete_due_delivered_orders(
        &app.pool,
        later,
        app.state.config.auto_complete_days,
        100,
        10,
    )
    .await
    .expect("auto-complete");
    assert_eq!(completed, 1);
    assert_eq!(order_facts(&app, &order.order_id).await.0, "completed");
    let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["lines"][0]["text"], json!(TEXT_V1));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn digital_order_completes_on_its_own_frozen_period(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (_seller, _buyer, order) = paykit_delivered_order(&app, &paykit).await;
    sqlx::query("UPDATE orders SET auto_complete_days = 2 WHERE id = $1::uuid")
        .bind(&order.order_id)
        .execute(&app.pool)
        .await
        .expect("freeze the seller's period");
    let default_days = app.state.config.auto_complete_days;
    assert!(
        default_days > 2,
        "the default must outlast the seller's period"
    );

    let early = app.clock.now() + chrono::Duration::days(1);
    let completed = complete_due_delivered_orders(&app.pool, early, default_days, 100, 10)
        .await
        .expect("auto-complete");
    assert_eq!(completed, 0);
    let due = app.clock.now() + chrono::Duration::days(2) + chrono::Duration::hours(1);
    let completed = complete_due_delivered_orders(&app.pool, due, default_days, 100, 10)
        .await
        .expect("auto-complete");
    assert_eq!(completed, 1);
    assert_eq!(order_facts(&app, &order.order_id).await.0, "completed");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn sandbox_confirmed_never_delivers(pool: PgPool) {
    let (app, _server) = keyed_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = delivered_text_order(&app, &seller, &buyer).await;
    assert_eq!(order_facts(&app, &order.order_id).await.0, "delivered");
    let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("sandbox_confirmed"));
    assert!(!body.to_string().contains(TEXT_V1));
}

// Shop words `order_delivered` for a download, not a parcel, from the
// notification's `order_fulfillment`. Only a party to the order reads it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn notifications_name_the_order_fulfillment(pool: PgPool) {
    let (app, _server) = keyed_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = delivered_text_order(&app, &seller, &buyer).await;
    drain_outbox(&app.pool, None, app.clock.now(), 30)
        .await
        .expect("outbox drains");
    let aggregate = format!("order:{}", order.order_id);

    let list = |token: String| {
        let router = app.router.clone();
        async move {
            let (status, body) = send(
                router,
                "GET",
                "/v1/notifications",
                Some(&token),
                &Value::Null,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            body["notifications"]
                .as_array()
                .expect("notifications is an array")
                .clone()
        }
    };
    let buyer_rows = list(buyer.token.clone()).await;
    let delivered = buyer_rows
        .iter()
        .find(|row| row["type"] == json!("order_delivered"))
        .expect("the buyer is told the order was delivered");
    assert_eq!(delivered["aggregate_id"], json!(aggregate));
    assert_eq!(delivered["order_fulfillment"], json!("digital"));
    let seller_rows = list(seller.token.clone()).await;
    assert!(!seller_rows.is_empty());
    for row in seller_rows
        .iter()
        .filter(|row| row["aggregate_id"] == json!(aggregate))
    {
        assert_eq!(row["order_fulfillment"], json!("digital"), "{row}");
    }

    // A recipient outside the order, and an aggregate that only looks like
    // an order, read no fulfillment, and the list still answers.
    let outsider = new_actor(&app).await;
    let event_ids: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM events ORDER BY id LIMIT 2")
        .fetch_all(&app.pool)
        .await
        .expect("events");
    assert_eq!(event_ids.len(), 2);
    for ((aggregate_id, offset), event_id) in [(aggregate.as_str(), 0), ("order:not-a-uuid", 1)]
        .into_iter()
        .zip(event_ids)
    {
        sqlx::query(
            "INSERT INTO notifications (id, event_id, recipient_pubky, actor_pubky, type, \
             aggregate_id, amount, created_at) VALUES ($1, $2, $3, 'system', 'order_delivered', $4, NULL, $5)",
        )
        .bind(Uuid::new_v4())
        .bind(event_id)
        .bind(&outsider.pubky)
        .bind(aggregate_id)
        .bind(app.clock.now() + chrono::Duration::seconds(offset))
        .execute(&app.pool)
        .await
        .expect("notification row");
    }
    let outsider_rows = list(outsider.token.clone()).await;
    assert_eq!(outsider_rows.len(), 2);
    for row in &outsider_rows {
        assert_eq!(row["order_fulfillment"], Value::Null, "{row}");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn ship_refused_for_digital(pool: PgPool) {
    let (app, _server) = keyed_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    register(&app, &seller, "guide_01", json!(["digital"]), usd(900), 5).await;
    set_text(&app, &seller, "guide_01", 0, TEXT_V1).await;
    let order = digital_checkout(&app, &seller, &buyer, "guide_01").await;
    sandbox_confirm(&app, &buyer, &order).await;
    // Force the order back to `paid` to prove the method refusal, not the
    // state check, is what stops it.
    sqlx::query("UPDATE orders SET state = 'paid' WHERE id = $1::uuid")
        .bind(&order.order_id)
        .execute(&app.pool)
        .await
        .expect("state");
    let (status, body) = order_action(
        &app,
        &seller.token,
        "fulfillment.ship",
        &order.order_id,
        json!({ "carrier": "USPS", "tracking_number": "9400100000000000000000" }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert!(body["error"]["message"]
        .as_str()
        .unwrap_or_default()
        .contains("digital"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn confirm_delivery_refused_for_digital(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (_seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;
    sqlx::query("UPDATE orders SET state = 'shipped' WHERE id = $1::uuid")
        .bind(&order.order_id)
        .execute(&app.pool)
        .await
        .expect("state");
    let (status, body) = order_action(
        &app,
        &buyer.token,
        "fulfillment.confirm_delivery",
        &order.order_id,
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"]["message"]
        .as_str()
        .unwrap_or_default()
        .contains("digital"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn delivery_assume_skips_digital(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (_seller, _buyer, order) = paykit_delivered_order(&app, &paykit).await;
    sqlx::query(
        "UPDATE orders SET state = 'shipped', \
         shipment = jsonb_build_object('state', 'shipped', 'shipped_at', '2026-01-01T00:00:00.000Z') \
         WHERE id = $1::uuid",
    )
    .bind(&order.order_id)
    .execute(&app.pool)
    .await
    .expect("state");
    let later = app.clock.now() + chrono::Duration::days(365);
    let assumed = assume_due_deliveries(&app.pool, later, 1, 100, 10)
        .await
        .expect("sweep");
    assert_eq!(assumed, 0);
    assert_eq!(order_facts(&app, &order.order_id).await.0, "shipped");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn return_request_refused_for_digital(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (_seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;
    for state in ["delivered", "completed"] {
        sqlx::query("UPDATE orders SET state = $2 WHERE id = $1::uuid")
            .bind(&order.order_id)
            .bind(state)
            .execute(&app.pool)
            .await
            .expect("state");
        let (status, body) = order_action(
            &app,
            &buyer.token,
            "return.request",
            &order.order_id,
            json!({ "reason": "Changed my mind", "requested_amount_minor": 900 }),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{state}: {body}");
        assert_eq!(
            body["error"]["reason"],
            json!("returns_unavailable_for_digital")
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn delivered_digital_cancel_refused(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (_seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;
    let (status, body) = order_action(
        &app,
        &buyer.token,
        "order.cancel_request",
        &order.order_id,
        json!({ "reason": "Changed my mind" }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("digital_order_delivered"));
    assert_eq!(order_facts(&app, &order.order_id).await.0, "delivered");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn digital_refund_from_delivered_or_completed(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    for state in ["delivered", "completed"] {
        let (seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;
        sqlx::query("UPDATE orders SET state = $2 WHERE id = $1::uuid")
            .bind(&order.order_id)
            .bind(state)
            .execute(&app.pool)
            .await
            .expect("state");
        // Seller only.
        let (status, _) = order_action(
            &app,
            &buyer.token,
            "refund.record_external",
            &order.order_id,
            json!({ "amount_minor": 900, "transaction_id": "manual-refund-1" }),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{state}");
        let (status, body) = order_action(
            &app,
            &seller.token,
            "refund.record_external",
            &order.order_id,
            json!({ "amount_minor": 900, "transaction_id": "manual-refund-1" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{state}: {body}");
        assert_eq!(body["result"]["order"]["state"], json!("refunded_external"));
        let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"]["reason"], json!("delivery_ended"));
        assert_eq!(
            stock(&app, &seller.pubky, "guide_01").await,
            (4, 0, 1),
            "no restock"
        );
    }
    // A shipped order still cannot record a refund from `delivered`.
    let shipper = new_actor(&app).await;
    let shopper = new_actor(&app).await;
    register(
        &app,
        &shipper,
        "boots_02",
        json!(["shipping"]),
        usd(4_000),
        5,
    )
    .await;
    let (status, body) = checkout(
        &app,
        &shopper,
        vec![(shipper.pubky.clone(), "boots_02".to_string(), None)],
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let order_id = body["result"]["orders"][0]["id"]
        .as_str()
        .expect("order")
        .to_string();
    sqlx::query("UPDATE orders SET state = 'delivered' WHERE id = $1::uuid")
        .bind(&order_id)
        .execute(&app.pool)
        .await
        .expect("state");
    let (status, _) = order_action(
        &app,
        &shipper.token,
        "refund.record_external",
        &order_id,
        json!({ "amount_minor": 4_000, "transaction_id": "manual-refund-2" }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
}

// Sol P1 / Kimi P2-1: a refund that is committing while the buyer's read is
// in flight is seen by the read, which then releases nothing.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn refund_racing_download_never_releases_key(pool: PgPool) {
    let (app, paykit) = paykit_app(pool.clone()).await;
    let (_seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;
    let mut refund = pool.begin().await.expect("refund transaction");
    sqlx::query("SELECT id FROM orders WHERE id = $1::uuid FOR UPDATE")
        .bind(&order.order_id)
        .execute(&mut *refund)
        .await
        .expect("lock order");
    sqlx::query("UPDATE orders SET state = 'refunded_external' WHERE id = $1::uuid")
        .bind(&order.order_id)
        .execute(&mut *refund)
        .await
        .expect("refund");
    let read = {
        let app_router = app.router.clone();
        let token = buyer.token.clone();
        let order_id = order.order_id.clone();
        tokio::spawn(async move {
            let response = app_router
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(format!("/v1/orders/{order_id}/digital-delivery/0"))
                        .header("authorization", format!("Bearer {token}"))
                        .body(Body::empty())
                        .expect("request builds"),
                )
                .await
                .expect("request executes");
            let status = response.status();
            let bytes = http_body_util::BodyExt::collect(response.into_body())
                .await
                .expect("body")
                .to_bytes();
            (status, String::from_utf8_lossy(&bytes).into_owned())
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    refund.commit().await.expect("refund commits");
    let (status, body) = read.await.expect("read task");
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body.contains("delivery_ended"), "{body}");
    assert!(!body.contains(TEXT_V1), "the text was released: {body}");
    assert_eq!(access_rows(&app, &order.order_id).await, 0);
}

// Kimi P2-2: reads are rate limited per order and per buyer.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn download_rate_limited_per_order_and_buyer(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (_seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;
    for read in 0..10 {
        let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
        assert_eq!(status, StatusCode::OK, "read {read}: {body}");
    }
    let (status, headers, body) = read_delivery_response(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["reason"], json!("rate_limited"));
    // Frozen clock, order bucket at 0, 10 per minute: one token is 6 seconds.
    assert_retry_after(&headers, 6);
    assert!(!body.to_string().contains(TEXT_V1));
    // The bucket refills over time.
    app.clock
        .set(app.clock.now() + chrono::Duration::seconds(60));
    let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Per buyer: three more orders drain the buyer bucket across orders.
    let mut orders = Vec::new();
    for _ in 0..3 {
        let seller = new_actor(&app).await;
        let (order_id, _) = bitcoin_digital_order(&app, &paykit, &seller, &buyer).await;
        paykit_confirm(&app, &paykit, &order_id).await;
        orders.push(order_id);
    }
    app.clock
        .set(app.clock.now() + chrono::Duration::seconds(120));
    // 30 reads per minute per buyer: ten on each of three orders (inside
    // each order's own limit) drain the buyer bucket.
    for order_id in &orders {
        for _ in 0..10 {
            let (status, _, body) = read_delivery(&app, &buyer.token, order_id).await;
            assert_eq!(status, StatusCode::OK, "{body}");
        }
    }
    let (status, headers, body) = read_delivery_response(&app, &buyer.token, &order.order_id).await;
    assert_eq!(
        status,
        StatusCode::TOO_MANY_REQUESTS,
        "the buyer bucket is empty: {body}"
    );
    assert_eq!(body["error"]["reason"], json!("rate_limited"));
    // Frozen clock, buyer bucket at 0, 30 per minute: one token is 2 seconds.
    assert_retry_after(&headers, 2);
}

/// An order bucket with half a token whose timestamp is 0.5 ms ahead of the
/// clock. Ten reads a minute is one token per 6,000 ms, so 3,000 ms of refill
/// is needed once the clock reaches the timestamp: 3,000.5 ms, which is four
/// seconds. Three seconds counts only 2,999 whole milliseconds.
async fn ahead_order_bucket_refused(
    app: &TestApp,
    paykit: &FakePaykit,
) -> (TestActor, DigitalOrder, chrono::DateTime<chrono::Utc>) {
    let (_seller, buyer, order) = paykit_delivered_order(app, paykit).await;
    let now = chrono::SubsecRound::trunc_subsecs(app.clock.now(), 3);
    app.clock.set(now);
    insert_read_bucket(
        &app.pool,
        &format!("order:{}", order.order_id),
        0.5,
        now + chrono::Duration::microseconds(500),
    )
    .await;
    let (status, headers, body) = read_delivery_response(app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_retry_after(&headers, 4);
    (buyer, order, now)
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn read_retry_after_waits_for_a_bucket_timestamp_ahead_of_the_clock(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (buyer, order, now) = ahead_order_bucket_refused(&app, &paykit).await;
    app.clock.set(now + chrono::Duration::seconds(4));
    let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::OK, "the advertised second: {body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn read_retry_one_second_early_is_still_refused(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (buyer, order, now) = ahead_order_bucket_refused(&app, &paykit).await;
    app.clock.set(now + chrono::Duration::seconds(3));
    let (status, headers, body) = read_delivery_response(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    // The refusal credited 2,999 ms and moved the timestamp to this clock;
    // one more millisecond of refill is under a second away.
    assert_retry_after(&headers, 1);
    app.clock.set(now + chrono::Duration::seconds(4));
    let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

// An idle bucket is full again. Deleting it and reading is the same as
// refilling it and reading: the next `per_minute` reads succeed, and the
// one after that waits 6 seconds, the order bucket's one-token cost.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn purged_empty_read_bucket_admits_a_full_allowance(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (_seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;
    for read in 0..10 {
        let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
        assert_eq!(status, StatusCode::OK, "read {read}: {body}");
    }
    let (status, headers, body) = read_delivery_response(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_retry_after(&headers, 6);

    let stale = app.clock.now() - READ_RATE_LIMIT_IDLE - chrono::Duration::seconds(1);
    sqlx::query("UPDATE digital_read_rate_limits SET updated_at = $1")
        .bind(stale)
        .execute(&app.pool)
        .await
        .expect("age buckets");
    let purged = purge_idle_read_buckets(&app.pool, app.clock.now(), 10, 4)
        .await
        .expect("purge");
    assert_eq!(purged, 2, "the buyer bucket and the order bucket");
    let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM digital_read_rate_limits")
        .fetch_one(&app.pool)
        .await
        .expect("buckets left");
    assert_eq!(left, 0);

    for read in 0..10 {
        let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
        assert_eq!(status, StatusCode::OK, "read {read} after purge: {body}");
    }
    let (status, headers, body) = read_delivery_response(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["reason"], json!("rate_limited"));
    assert_retry_after(&headers, 6);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn purge_drops_idle_read_buckets_and_keeps_fresher_ones(pool: PgPool) {
    let app = test_app(pool).await;
    let now = app.clock.now();
    let cutoff = now - READ_RATE_LIMIT_IDLE;
    insert_read_bucket(
        &app.pool,
        "idle",
        0.0,
        cutoff - chrono::Duration::seconds(1),
    )
    .await;
    insert_read_bucket(&app.pool, "boundary", 0.0, cutoff).await;
    insert_read_bucket(&app.pool, "fresh", 0.0, now - chrono::Duration::seconds(30)).await;

    let purged = purge_idle_read_buckets(&app.pool, now, 10, 4)
        .await
        .expect("purge");
    assert_eq!(purged, 1);
    assert!(!read_bucket_exists(&app.pool, "idle").await);
    assert!(read_bucket_exists(&app.pool, "boundary").await);
    assert!(read_bucket_exists(&app.pool, "fresh").await);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn purge_skips_a_read_bucket_locked_by_an_open_transaction(pool: PgPool) {
    let app = test_app(pool).await;
    let now = app.clock.now();
    let stale = now - READ_RATE_LIMIT_IDLE - chrono::Duration::seconds(5);
    insert_read_bucket(&app.pool, "locked", 0.0, stale).await;
    insert_read_bucket(&app.pool, "free", 0.0, stale).await;
    let mut hold = app.pool.begin().await.expect("hold transaction");
    sqlx::query("SELECT bucket FROM digital_read_rate_limits WHERE bucket = $1 FOR UPDATE")
        .bind("locked")
        .fetch_one(&mut *hold)
        .await
        .expect("lock bucket");

    let purged = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        purge_idle_read_buckets(&app.pool, now, 10, 4),
    )
    .await
    .expect("purge waited on a bucket an open transaction holds")
    .expect("purge");
    assert_eq!(purged, 1, "the unlocked idle bucket is deleted");
    assert!(read_bucket_exists(&app.pool, "locked").await);
    assert!(!read_bucket_exists(&app.pool, "free").await);
    hold.rollback().await.expect("release the locked bucket");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn purge_deletes_idle_read_buckets_across_batches(pool: PgPool) {
    let app = test_app(pool).await;
    let now = app.clock.now();
    let stale = now - READ_RATE_LIMIT_IDLE - chrono::Duration::seconds(1);
    for index in 0..5 {
        insert_read_bucket(&app.pool, &format!("idle-{index}"), 0.0, stale).await;
    }
    insert_read_bucket(&app.pool, "fresh", 3.0, now).await;

    let purged = purge_idle_read_buckets(&app.pool, now, 2, 10)
        .await
        .expect("purge");
    assert_eq!(purged, 5, "five rows take three batches of two");
    assert!(read_bucket_exists(&app.pool, "fresh").await);
    let idle_left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM digital_read_rate_limits WHERE bucket LIKE 'idle-%'",
    )
    .fetch_one(&app.pool)
    .await
    .expect("idle left");
    assert_eq!(idle_left, 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn purge_stops_after_the_per_run_batch_cap(pool: PgPool) {
    let app = test_app(pool).await;
    let now = app.clock.now();
    let stale = now - READ_RATE_LIMIT_IDLE - chrono::Duration::seconds(1);
    for index in 0..5 {
        insert_read_bucket(&app.pool, &format!("idle-{index}"), 0.0, stale).await;
    }

    let purged = purge_idle_read_buckets(&app.pool, now, 2, 1)
        .await
        .expect("purge");
    assert_eq!(purged, 2, "one batch, then the cap");
    let idle_left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM digital_read_rate_limits WHERE bucket LIKE 'idle-%'",
    )
    .fetch_one(&app.pool)
    .await
    .expect("idle left");
    assert_eq!(idle_left, 3);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn worker_pass_purges_idle_read_buckets(pool: PgPool) {
    let app = test_app(pool).await;
    let now = app.clock.now();
    let cutoff = now - READ_RATE_LIMIT_IDLE;
    insert_read_bucket(
        &app.pool,
        "idle",
        0.0,
        cutoff - chrono::Duration::seconds(1),
    )
    .await;
    insert_read_bucket(&app.pool, "fresh", 1.0, now).await;

    let summary = run_once(&app.state, Uuid::new_v4(), now)
        .await
        .expect("worker pass");
    assert_eq!(summary.read_rate_buckets_purged, 1);
    assert!(!read_bucket_exists(&app.pool, "idle").await);
    assert!(read_bucket_exists(&app.pool, "fresh").await);
}

// Kimi P2-2: repeat opens coalesce into at most one access row per line per
// hour, so the append-only log cannot be grown without bound.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn repeat_opens_coalesce_into_one_access_row_per_hour(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (_seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;
    for _ in 0..5 {
        let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    assert_eq!(
        access_rows(&app, &order.order_id).await,
        1,
        "the first open is recorded once"
    );
    app.clock
        .set(app.clock.now() + chrono::Duration::seconds(3_601));
    let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(access_rows(&app, &order.order_id).await, 2);
}

// Kimi P3-1, decided fail closed: the access row is the delivery evidence
// (§4.2, E8), so a read whose access row cannot be written releases nothing.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn access_log_failure_fails_closed(pool: PgPool) {
    let (app, paykit) = paykit_app(pool.clone()).await;
    let (_seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;
    sqlx::raw_sql(
        "CREATE FUNCTION test_refuse_access() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'access log unavailable'; END $$; \
         CREATE TRIGGER test_refuse_access BEFORE INSERT ON order_digital_access \
         FOR EACH ROW EXECUTE FUNCTION test_refuse_access();",
    )
    .execute(&pool)
    .await
    .expect("install failing trigger");
    let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert!(
        !body.to_string().contains(TEXT_V1),
        "released without evidence: {body}"
    );
}

// Sol P1: late money that arrives while the hold is still held (window
// elapsed, expiry sweep not yet run) for a digital order with nothing to
// pin takes the refund-required shape, not generic late-settlement review.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn still_held_late_money_with_nothing_to_pin_refund_required(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, _) = bitcoin_digital_order(&app, &paykit, &seller, &buyer).await;
    assert_eq!(
        stock(&app, &seller.pubky, "guide_01").await,
        (4, 1, 0),
        "held at bind"
    );
    drop_current_version(&app, &seller.pubky).await;
    let reference = attempt_reference(Uuid::parse_str(&order_id).expect("uuid"), 1);
    let mut late = status_confirmed("exclusive", true, 2);
    late["late_settlement"] = json!(true);
    paykit.set_status(&reference, late);
    assert!(poll_now(&app, app.clock.now() + chrono::Duration::seconds(7_300)).await >= 1);
    let (state, receipt, payment, reason) = order_facts(&app, &order_id).await;
    assert_eq!((state.as_str(), receipt), ("cancelled", false));
    assert_eq!(
        (payment.as_str(), reason.as_deref()),
        ("manual_review", Some("refund_required"))
    );
    assert_eq!(
        stock(&app, &seller.pubky, "guide_01").await,
        (5, 0, 0),
        "hold released"
    );
}

// Sol delta P2: concurrent first reads across several orders of one buyer
// all consume from the one buyer bucket; exactly the per-buyer allowance
// succeeds.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_first_reads_share_the_buyer_bucket(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let buyer = new_actor(&app).await;
    let mut orders = Vec::new();
    for _ in 0..4 {
        let seller = new_actor(&app).await;
        let (order_id, _) = bitcoin_digital_order(&app, &paykit, &seller, &buyer).await;
        paykit_confirm(&app, &paykit, &order_id).await;
        orders.push(order_id);
    }
    // Ten reads per order: inside every per-order allowance (10), forty in
    // all against a per-buyer allowance of thirty, none of them preceded by
    // an existing bucket row.
    let mut reads = Vec::new();
    for order_id in &orders {
        for _ in 0..10 {
            let router = app.router.clone();
            let token = buyer.token.clone();
            let order_id = order_id.clone();
            reads.push(tokio::spawn(async move {
                let response = router
                    .oneshot(
                        Request::builder()
                            .method("GET")
                            .uri(format!("/v1/orders/{order_id}/digital-delivery/0"))
                            .header("authorization", format!("Bearer {token}"))
                            .body(Body::empty())
                            .expect("request builds"),
                    )
                    .await
                    .expect("request executes");
                let status = response.status();
                let retry_after = response
                    .headers()
                    .get(axum::http::header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_string);
                (status, retry_after)
            }));
        }
    }
    let mut ok = 0;
    let mut limited = 0;
    for read in reads {
        let (status, retry_after) = read.await.expect("read task");
        match status {
            StatusCode::OK => {
                assert!(retry_after.is_none(), "a served read has no Retry-After");
                ok += 1;
            }
            StatusCode::TOO_MANY_REQUESTS => {
                // Frozen clock, buyer bucket at 0, 30 per minute: one token
                // is 2 seconds. The order buckets are not the refusal: each
                // order is attempted exactly its allowance of 10.
                assert_retry_after_value(retry_after.as_deref(), 2);
                limited += 1;
            }
            other => panic!("unexpected status {other}"),
        }
    }
    assert_eq!(
        (ok, limited),
        (30, 10),
        "the buyer bucket admits exactly its allowance"
    );
    let (tokens,): (f64,) =
        sqlx::query_as("SELECT tokens FROM digital_read_rate_limits WHERE bucket = $1")
            .bind(format!("buyer:{}", buyer.pubky))
            .fetch_one(&app.pool)
            .await
            .expect("buyer bucket");
    assert!(tokens < 1.0, "the buyer bucket is spent: {tokens}");
}

// A seller deleting the listing on the homeserver does not take a paid
// buyer's delivery away: the tombstoned row keeps the order's pins readable.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_deleted_listing_still_delivers_its_paid_digital_order(pool: PgPool) {
    let (app, paykit) = paykit_app(pool).await;
    let (seller, buyer, order) = paykit_delivered_order(&app, &paykit).await;

    let listing = aggregate(&seller.pubky, "guide_01");
    let mut tx = app.pool.begin().await.expect("tx");
    let epoch = record_epoch(&mut tx, &listing).await;
    marketplace_service::listing_deletion::tombstone(
        &mut tx,
        marketplace_service::listing_deletion::DeletionAuthority::Command,
        &listing,
        "9",
        None,
        epoch,
        "system",
        Uuid::new_v4(),
        app.clock.now(),
    )
    .await
    .expect("tombstone")
    .expect("live listing");
    tx.commit().await.expect("commit");
    let (status, _) = send(
        app.router.clone(),
        "GET",
        &format!("/v1/listings/{listing}"),
        Some(&buyer.token),
        &json!(null),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _, body) = read_delivery(&app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["lines"][0]["text"], json!(TEXT_V1));
    let (status, body) = send(
        app.router.clone(),
        "GET",
        &format!("/v1/orders/{}/digital-evidence", order.order_id),
        Some(&seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "seller evidence: {body}");
}

/// The listing's `record_epoch`, as a tombstone's caller observes it before
/// confirming the delete.
async fn record_epoch(conn: &mut sqlx::PgConnection, aggregate_id: &str) -> i64 {
    sqlx::query_scalar("SELECT record_epoch FROM listings WHERE aggregate_id = $1")
        .bind(aggregate_id)
        .fetch_one(conn)
        .await
        .expect("record epoch")
}

/// A PayPal digital order delivered by `completed.ipn` (payment `txn_id`
/// `7XP31449AB123456C`, the parent of every refund fixture).
async fn paypal_delivered_order(app: &TestApp) -> (TestActor, TestActor, DigitalOrder) {
    let seller = new_actor(app).await;
    let buyer = new_actor(app).await;
    let order = paypal_digital_order(app, &seller, &buyer).await;
    assert_eq!(
        post_completed_ipn(app, &order.order_id).await,
        StatusCode::OK
    );
    assert_eq!(order_facts(app, &order.order_id).await.0, "delivered");
    let (status, _, body) = read_delivery(app, &buyer.token, &order.order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["lines"][0]["text"], json!(TEXT_V1));
    (seller, buyer, order)
}

async fn buyer_order_view(app: &TestApp, buyer: &TestActor, order_id: &str) -> Value {
    let (status, body) = send(
        app.router.clone(),
        "GET",
        &format!("/v1/orders/{order_id}"),
        Some(&buyer.token),
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

/// The buyer's read is refused with `reason`, and nothing is released or
/// logged.
async fn assert_download_withheld(app: &TestApp, buyer: &TestActor, order_id: &str, reason: &str) {
    let opens = access_rows(app, order_id).await;
    let (status, cache, body) = read_delivery(app, &buyer.token, order_id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{reason}: {body}");
    assert_eq!(cache, "no-store");
    assert_eq!(body["error"]["reason"], json!(reason), "{body}");
    assert!(!body.to_string().contains(TEXT_V1), "no payload: {body}");
    assert_eq!(access_rows(app, order_id).await, opens, "no access logged");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn paypal_full_reversal_revokes_digital_access(pool: PgPool) {
    let (app, _paykit) = paykit_app(pool).await;
    let (seller, buyer, order) = paypal_delivered_order(&app).await;
    let id = order.order_id.as_str();

    // A chargeback for the whole payment moves the order to refunded_external
    // and flags the reversal; the buyer is told the payment was reversed.
    assert_eq!(
        post_ipn_fixture(&app, "reversal-full.ipn", id, &[]).await,
        StatusCode::OK
    );
    assert_eq!(order_facts(&app, id).await.0, "refunded_external");
    let view = buyer_order_view(&app, &buyer, id).await;
    assert!(view["payment_reversed_at"].is_string(), "{view}");
    assert_download_withheld(&app, &buyer, id, "payment_reversed").await;

    // PayPal cancels the reversal: the order and the purchase come back.
    assert_eq!(
        post_ipn_fixture(&app, "canceled-reversal.ipn", id, &[]).await,
        StatusCode::OK
    );
    assert_eq!(order_facts(&app, id).await.0, "delivered");
    let view = buyer_order_view(&app, &buyer, id).await;
    assert_eq!(view["payment_reversed_at"], Value::Null, "{view}");
    let (status, _, body) = read_delivery(&app, &buyer.token, id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["lines"][0]["text"], json!(TEXT_V1));

    // The seller is told on both events (refund recorded, reversal cancelled).
    for kind in [
        "notification.refund_recorded",
        "notification.payment_reversal_cancelled",
    ] {
        let told: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM outbox WHERE kind = $1 \
             AND payload->>'aggregate_id' = 'order:' || $2 AND payload->>'recipient_pubky' = $3",
        )
        .bind(kind)
        .bind(id)
        .bind(&seller.pubky)
        .fetch_one(&app.pool)
        .await
        .expect("notification");
        assert_eq!(told, 1, "{kind}");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn paypal_partial_reversal_revokes_digital_access(pool: PgPool) {
    let (app, _paykit) = paykit_app(pool).await;
    let (_seller, buyer, order) = paypal_delivered_order(&app).await;
    let id = order.order_id.as_str();

    // A partial reversal keeps the order's state, so only the explicit
    // reversal check withholds the purchase.
    assert_eq!(
        post_ipn_fixture(
            &app,
            "reversal-full.ipn",
            id,
            &[("mc_gross", "-40.00"), ("txn_id", "5MC93249NP7742999")]
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(order_facts(&app, id).await.0, "delivered");
    let view = buyer_order_view(&app, &buyer, id).await;
    assert!(view["payment_reversed_at"].is_string(), "{view}");
    assert_eq!(view["external_refund"]["amount_minor"], json!(4_000));
    assert_download_withheld(&app, &buyer, id, "payment_reversed").await;

    // The reversal is restored in full: the purchase downloads again.
    assert_eq!(
        post_ipn_fixture(
            &app,
            "canceled-reversal.ipn",
            id,
            &[("mc_gross", "40.00"), ("txn_id", "6ND04350PQ8853999")]
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(order_facts(&app, id).await.0, "delivered");
    let view = buyer_order_view(&app, &buyer, id).await;
    assert_eq!(view["payment_reversed_at"], Value::Null, "{view}");
    assert_eq!(view["external_refund"], Value::Null, "{view}");
    let (status, _, body) = read_delivery(&app, &buyer.token, id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn paypal_partial_refund_revokes_digital_access(pool: PgPool) {
    let (app, _paykit) = paykit_app(pool).await;
    let (_seller, buyer, order) = paypal_delivered_order(&app).await;
    let id = order.order_id.as_str();

    // A refund is final: the order keeps its state and the purchase stays
    // withheld, with the refund (not a reversal) as the reason.
    assert_eq!(
        post_ipn_fixture(&app, "refund-partial-1.ipn", id, &[]).await,
        StatusCode::OK
    );
    assert_eq!(order_facts(&app, id).await.0, "delivered");
    let view = buyer_order_view(&app, &buyer, id).await;
    assert_eq!(view["payment_reversed_at"], Value::Null, "{view}");
    assert_eq!(view["external_refund"]["amount_minor"], json!(4_000));
    assert_download_withheld(&app, &buyer, id, "payment_refunded").await;

    // The rest of the payment comes back: the order ends, as before.
    assert_eq!(
        post_ipn_fixture(&app, "refund-partial-2.ipn", id, &[]).await,
        StatusCode::OK
    );
    assert_eq!(order_facts(&app, id).await.0, "refunded_external");
    assert_download_withheld(&app, &buyer, id, "delivery_ended").await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn paypal_full_refund_ends_digital_access(pool: PgPool) {
    let (app, _paykit) = paykit_app(pool).await;
    let (_seller, buyer, order) = paypal_delivered_order(&app).await;
    let id = order.order_id.as_str();
    assert_eq!(
        post_ipn_fixture(&app, "refund-full.ipn", id, &[]).await,
        StatusCode::OK
    );
    assert_eq!(order_facts(&app, id).await.0, "refunded_external");
    assert_download_withheld(&app, &buyer, id, "delivery_ended").await;
}

async fn wait_for_digital_lock_waiter(pool: &PgPool) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND pid <> pg_backend_pid() \
               AND state = 'active' \
               AND wait_event_type = 'Lock'",
        )
        .fetch_one(pool)
        .await
        .expect("query pg_stat_activity");
        if waiting > 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for refund_required to block on inventory lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn undeliverable_late_money_refund_required_samples_timestamp_after_inventory_locks(
    pool: PgPool,
) {
    // 1. PayPal late money (expired payment while inventory hold is still active)
    //    on an undeliverable digital order enters `apply_late_money` and
    //    `refund_required`, which must acquire drop/listing/variant locks
    //    before sampling `manual_review_entered_at`, order/payment/event/
    //    notification timestamps, and `LateMoneyOutcome::processed_at` for
    //    `settle_gateway`.
    let (app, paykit) = paykit_app(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = paypal_digital_order(&app, &seller, &buyer).await;
    let listing_agg = format!("listing:{}_guide_01", seller.pubky);
    drop_current_version(&app, &seller.pubky).await;

    // Put the payment in `expired` while keeping the order held so the
    // arriving completed IPN exercises `apply_late_money`'s undeliverable path
    // with a real inventory hold release inside `refund_required`.
    sqlx::query("UPDATE payments SET state = 'expired' WHERE id = $1::uuid")
        .bind(&order.payment_id)
        .execute(&pool)
        .await
        .expect("expire payment while hold still active");

    let mut blocker_tx = pool.begin().await.expect("inventory lock blocker tx");
    let _: String = sqlx::query_scalar(
        "SELECT listing_aggregate_id FROM listing_variant_inventory \
         WHERE listing_aggregate_id = $1 FOR UPDATE",
    )
    .bind(&listing_agg)
    .fetch_one(&mut *blocker_tx)
    .await
    .expect("lock variant inventory row");

    let ipn_router = app.router.clone();
    let ipn_body = {
        let path = format!(
            "{}/tests/fixtures/paypal_ipn/completed.ipn",
            env!("CARGO_MANIFEST_DIR")
        );
        let text = std::fs::read_to_string(&path).expect("completed.ipn reads");
        let mut ser = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in url::form_urlencoded::parse(text.trim_end().as_bytes()) {
            let value = if v == "{{ORDER_ID}}" {
                order.order_id.clone()
            } else if k == "txn_id" {
                "7XP31449AB123456A".to_string()
            } else {
                v.into_owned()
            };
            ser.append_pair(&k, &value);
        }
        ser.finish().into_bytes()
    };
    let ipn_task = tokio::spawn(async move {
        common::send_bytes(ipn_router, "POST", "/v0/paypal/ipn", ipn_body).await
    });

    wait_for_digital_lock_waiter(&pool).await;
    // Advance the injected clock by 1 hour while `refund_required` is blocked
    // on the variant inventory row lock, then release the lock.
    app.clock.advance_seconds(3_600);
    let post_lock_now = app.clock.now();
    blocker_tx.rollback().await.expect("release inventory lock");

    let (status, _) = ipn_task.await.expect("ipn task joins");
    assert_eq!(status, StatusCode::OK);
    let (o_state, receipt, p_state, reason) = order_facts(&app, &order.order_id).await;
    assert_eq!((o_state.as_str(), receipt), ("cancelled", false));
    assert_eq!(
        (p_state.as_str(), reason.as_deref()),
        ("manual_review", Some("refund_required"))
    );
    assert_eq!(stock(&app, &seller.pubky, "guide_01").await, (5, 0, 0));

    let (entered_at, payment_updated_at): (
        Option<chrono::DateTime<chrono::Utc>>,
        chrono::DateTime<chrono::Utc>,
    ) = sqlx::query_as(
        "SELECT manual_review_entered_at, updated_at FROM payments WHERE id = $1::uuid",
    )
    .bind(&order.payment_id)
    .fetch_one(&pool)
    .await
    .expect("payment timestamps");
    let order_updated_at: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT updated_at FROM orders WHERE id = $1::uuid")
            .bind(&order.order_id)
            .fetch_one(&pool)
            .await
            .expect("order updated_at");
    let review_event_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT occurred_at FROM events \
         WHERE aggregate_id = $1 AND kind = 'payment.manual_review' \
         ORDER BY occurred_at DESC LIMIT 1",
    )
    .bind(format!("payment:{}", order.payment_id))
    .fetch_one(&pool)
    .await
    .expect("payment.manual_review event");
    let cancel_event_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT occurred_at FROM events \
         WHERE aggregate_id = $1 AND kind = 'order.cancelled' \
         ORDER BY occurred_at DESC LIMIT 1",
    )
    .bind(format!("order:{}", order.order_id))
    .fetch_one(&pool)
    .await
    .expect("order.cancelled event");
    let notif_created_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT created_at FROM outbox \
         WHERE kind = 'notification.payment_refund_required' \
           AND payload->>'aggregate_id' = $1 \
         ORDER BY id DESC LIMIT 1",
    )
    .bind(format!("order:{}", order.order_id))
    .fetch_one(&pool)
    .await
    .expect("refund notification outbox");

    assert_eq!(
        entered_at,
        Some(post_lock_now),
        "manual_review_entered_at must reflect post-inventory-lock time"
    );
    assert_eq!(payment_updated_at, post_lock_now);
    assert_eq!(order_updated_at, post_lock_now);
    assert_eq!(review_event_at, post_lock_now);
    assert_eq!(cancel_event_at, post_lock_now);
    assert_eq!(notif_created_at, post_lock_now);

    // 2. When a held gateway refund IPN is already waiting in
    //    `gateway_refund_inbox`, `LateMoneyOutcome::RefundRequired` propagates
    //    that same post-inventory-lock timestamp into `settle_gateway`.
    let seller_inbox = new_actor(&app).await;
    let buyer_inbox = new_actor(&app).await;
    let order_inbox = paypal_digital_order(&app, &seller_inbox, &buyer_inbox).await;
    let listing_agg_inbox = format!("listing:{}_guide_01", seller_inbox.pubky);
    drop_current_version(&app, &seller_inbox.pubky).await;
    sqlx::query("UPDATE payments SET state = 'expired' WHERE id = $1::uuid")
        .bind(&order_inbox.payment_id)
        .execute(&pool)
        .await
        .expect("expire inbox order payment");
    assert_eq!(
        post_ipn_fixture(&app, "refund-full.ipn", &order_inbox.order_id, &[]).await,
        StatusCode::OK
    );
    let mut blocker_tx_inbox = pool.begin().await.expect("inbox inventory lock tx");
    let _: String = sqlx::query_scalar(
        "SELECT listing_aggregate_id FROM listing_variant_inventory \
         WHERE listing_aggregate_id = $1 FOR UPDATE",
    )
    .bind(&listing_agg_inbox)
    .fetch_one(&mut *blocker_tx_inbox)
    .await
    .expect("lock inbox variant inventory row");
    let inbox_router = app.router.clone();
    let inbox_ipn_body = {
        let path = format!(
            "{}/tests/fixtures/paypal_ipn/completed.ipn",
            env!("CARGO_MANIFEST_DIR")
        );
        let text = std::fs::read_to_string(&path).expect("completed.ipn reads");
        let mut ser = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in url::form_urlencoded::parse(text.trim_end().as_bytes()) {
            let value = if v == "{{ORDER_ID}}" {
                order_inbox.order_id.clone()
            } else {
                v.into_owned()
            };
            ser.append_pair(&k, &value);
        }
        ser.finish().into_bytes()
    };
    let inbox_task = tokio::spawn(async move {
        common::send_bytes(inbox_router, "POST", "/v0/paypal/ipn", inbox_ipn_body).await
    });
    wait_for_digital_lock_waiter(&pool).await;
    app.clock.advance_seconds(3_600);
    let post_lock_inbox = app.clock.now();
    blocker_tx_inbox
        .rollback()
        .await
        .expect("release inbox inventory lock");
    let (status, _) = inbox_task.await.expect("inbox ipn task joins");
    assert_eq!(status, StatusCode::OK);
    let inbox_entered_at: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT manual_review_entered_at FROM payments WHERE id = $1::uuid")
            .bind(&order_inbox.payment_id)
            .fetch_one(&pool)
            .await
            .expect("inbox manual_review_entered_at");
    let inbox_resolved_at: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT resolved_at FROM gateway_refund_inbox \
         WHERE parent_txn_id = '7XP31449AB123456C'",
    )
    .fetch_one(&pool)
    .await
    .expect("inbox resolved_at");
    assert_eq!(inbox_entered_at, Some(post_lock_inbox));
    assert_eq!(
        inbox_resolved_at,
        Some(post_lock_inbox),
        "gateway settlement must receive post-inventory-lock processed_at"
    );

    // 3. Paykit late money (`late_settlement = true`) on an undeliverable held
    //    digital order likewise stamps `manual_review_entered_at`, order,
    //    payment, events, and notifications strictly after inventory locks release.
    let seller2 = new_actor(&app).await;
    let buyer2 = new_actor(&app).await;
    let (btc_order_id, btc_payment_id) =
        bitcoin_digital_order(&app, &paykit, &seller2, &buyer2).await;
    let listing_agg2 = format!("listing:{}_guide_01", seller2.pubky);
    drop_current_version(&app, &seller2.pubky).await;
    let reference = attempt_reference(Uuid::parse_str(&btc_order_id).expect("uuid"), 1);
    let mut late = status_confirmed("exclusive", true, 2);
    late["late_settlement"] = json!(true);
    paykit.set_status(&reference, late);

    let mut blocker_tx2 = pool.begin().await.expect("btc inventory lock blocker tx");
    let _: String = sqlx::query_scalar(
        "SELECT listing_aggregate_id FROM listing_variant_inventory \
         WHERE listing_aggregate_id = $1 FOR UPDATE",
    )
    .bind(&listing_agg2)
    .fetch_one(&mut *blocker_tx2)
    .await
    .expect("lock btc variant inventory row");

    let poll_state = app.state.clone();
    let pre_lock_poll = app.clock.now();
    let poll_task = tokio::spawn(async move {
        let client = poll_state
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref())
            .expect("paykit client");
        marketplace_service::workers::verify_due_paykit_payments(&poll_state, client, pre_lock_poll)
            .await
            .expect("paykit poll runs")
    });

    wait_for_digital_lock_waiter(&pool).await;
    app.clock.advance_seconds(3_600);
    let post_lock_btc = app.clock.now();
    blocker_tx2
        .rollback()
        .await
        .expect("release btc inventory lock");

    assert!(poll_task.await.expect("poll task joins") >= 1);
    let (btc_entered_at, btc_payment_updated_at): (
        Option<chrono::DateTime<chrono::Utc>>,
        chrono::DateTime<chrono::Utc>,
    ) = sqlx::query_as(
        "SELECT manual_review_entered_at, updated_at FROM payments WHERE id = $1::uuid",
    )
    .bind(&btc_payment_id)
    .fetch_one(&pool)
    .await
    .expect("btc payment timestamps");
    let btc_order_updated_at: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT updated_at FROM orders WHERE id = $1::uuid")
            .bind(&btc_order_id)
            .fetch_one(&pool)
            .await
            .expect("btc order updated_at");
    let btc_review_event_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT occurred_at FROM events \
         WHERE aggregate_id = $1 AND kind = 'payment.manual_review' \
         ORDER BY occurred_at DESC LIMIT 1",
    )
    .bind(format!("payment:{btc_payment_id}"))
    .fetch_one(&pool)
    .await
    .expect("btc payment.manual_review event");
    let btc_notif_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT created_at FROM outbox \
         WHERE kind = 'notification.payment_refund_required' \
           AND payload->>'aggregate_id' = $1 \
         ORDER BY id DESC LIMIT 1",
    )
    .bind(format!("order:{btc_order_id}"))
    .fetch_one(&pool)
    .await
    .expect("btc refund notification outbox");
    assert_eq!(btc_entered_at, Some(post_lock_btc));
    assert_eq!(btc_payment_updated_at, post_lock_btc);
    assert_eq!(btc_order_updated_at, post_lock_btc);
    assert_eq!(btc_review_event_at, post_lock_btc);
    assert_eq!(btc_notif_at, post_lock_btc);
    assert_eq!(stock(&app, &seller2.pubky, "guide_01").await, (5, 0, 0));
}
