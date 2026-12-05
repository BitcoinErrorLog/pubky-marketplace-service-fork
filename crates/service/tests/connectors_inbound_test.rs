//! Provider webhooks and the stock poll: signature, dedupe, and what each
//! event is allowed to do to Pubky.

mod common;

use std::sync::Arc;

use axum::http::StatusCode;
use common::connector_provider::*;
use common::{create_paid_order, new_actor, TestActor, TestApp};
use marketplace_service::clock::Clock;
use marketplace_service::connectors::provider::{
    CatalogOption, CatalogProduct, CatalogVariant, Price,
};
use marketplace_service::connectors::worker;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

struct Shop {
    app: TestApp,
    store: Arc<TestStore>,
    seller: TestActor,
    connection: Uuid,
    order_id: String,
}

/// A connected, mapped store with one pushed (created) order.
async fn shop(pool: PgPool) -> Shop {
    shop_with_settings(pool, test_settings()).await
}

async fn shop_with_settings(
    pool: PgPool,
    settings: marketplace_service::connectors::config::ConnectorSettings,
) -> Shop {
    let (app, store) = connector_app_with(pool, test_keys(), settings).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let connection = connect_shop(&app, &seller, SHOP).await;
    let order = create_paid_order(&app, &seller, &buyer).await;
    map_listing(&app, &seller, connection, "boots_01", "prod-1", "var-1").await;
    worker::run_pass(&app.state).await.expect("pass");
    assert_eq!(push_state(&app.pool, &order.order_id).await.0, "created");
    Shop {
        app,
        store,
        seller,
        connection,
        order_id: order.order_id,
    }
}

async fn listing_available(app: &TestApp, seller: &str) -> (i64, i64, i64) {
    sqlx::query_as(
        "SELECT available_quantity, total_quantity, server_revision FROM listings \
         WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(seller)
    .fetch_one(&app.pool)
    .await
    .expect("listing")
}

async fn inbound(app: &TestApp, event_id: &str) -> (String, Option<String>) {
    sqlx::query_as(
        "SELECT state, outcome FROM connector_inbound_events WHERE provider_event_id = $1",
    )
    .bind(event_id)
    .fetch_one(&app.pool)
    .await
    .expect("inbound row")
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn without_the_right_secret_every_failure_looks_the_same(pool: PgPool) {
    let s = shop(pool).await;
    let body = serde_json::to_vec(&json!({ "type": "stock" })).expect("body");
    let connection = connection_for(&s.app, SHOP).await;
    let url = format!("/v1/connectors/shopify/c/{connection}/webhooks");
    let (bad_status, bad) = post_signed(
        &s.app,
        &url,
        SHOP,
        "evt-bad",
        "stock",
        body.clone(),
        "wrong-secret",
    )
    .await;
    // Another merchant's connection, with its own app secret.
    let other = new_actor(&s.app).await;
    let other_shop = "other.test-store.example";
    let other_connection =
        connect_shop_with(&s.app, &other, other_shop, "other-client", "other-secret").await;
    let (cross_status, cross) = post_signed(
        &s.app,
        &url,
        SHOP,
        "evt-cross",
        "stock",
        body.clone(),
        "other-secret",
    )
    .await;
    // A connection that does not exist, and this connection's secret on a
    // different shop's header.
    let (missing_status, missing) = post_signed(
        &s.app,
        &format!("/v1/connectors/shopify/c/{}/webhooks", Uuid::new_v4()),
        SHOP,
        "evt-missing",
        "stock",
        body.clone(),
        TEST_APP_SECRET,
    )
    .await;
    let (wrong_shop_status, wrong_shop) = post_signed(
        &s.app,
        &url,
        other_shop,
        "evt-shop",
        "stock",
        body.clone(),
        TEST_APP_SECRET,
    )
    .await;
    for status in [bad_status, cross_status, missing_status, wrong_shop_status] {
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(bad, cross, "the response does not say which part failed");
    assert_eq!(bad, missing);
    assert_eq!(bad, wrong_shop);

    // Each connection accepts exactly its own secret.
    let (status, accepted) = post_signed(
        &s.app,
        &format!("/v1/connectors/shopify/c/{other_connection}/webhooks"),
        other_shop,
        "evt-own",
        "stock",
        body.clone(),
        "other-secret",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{accepted}");
    let (status, _, response) = raw(
        s.app.router.clone(),
        "POST",
        &url,
        &[("x-test-shop", SHOP), ("x-test-event-id", "evt-nosig")],
        body,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(as_json(&response), bad);
    assert_eq!(
        common::count(
            &s.app.pool,
            "SELECT COUNT(*) FROM connector_inbound_events WHERE provider_event_id <> 'evt-own'"
        )
        .await,
        0
    );
    // The old registry-style paths are gone.
    for path in [
        "/v1/connectors/webhooks/shopify/legacy",
        "/v1/connectors/webhooks/shopify",
        "/v1/connectors/webhooks/etsy",
        "/v1/connectors/shopify/apps/legacy/launch",
    ] {
        let (status, _, _) = raw(s.app.router.clone(), "POST", path, &[], b"{}".to_vec()).await;
        assert!(
            matches!(
                status,
                StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
            ),
            "{path}: {status}"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_redelivered_webhook_is_acknowledged_and_applied_once(pool: PgPool) {
    let s = shop(pool).await;
    let body = json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 6 });
    let (status, first) = webhook(
        &s.app,
        SHOP,
        "evt-stock-1",
        "inventory_levels/update",
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["status"], "accepted");
    let (status, second) = webhook(
        &s.app,
        SHOP,
        "evt-stock-1",
        "inventory_levels/update",
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(second["status"], "duplicate");
    assert_eq!(
        common::count(&s.app.pool, "SELECT COUNT(*) FROM connector_inbound_events").await,
        1
    );

    let before = listing_available(&s.app, &s.seller.pubky).await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    let after = listing_available(&s.app, &s.seller.pubky).await;
    assert_eq!(after.0, 6, "available now matches the store");
    assert_eq!(after.2, before.2 + 1);
    assert_eq!(inbound(&s.app, "evt-stock-1").await.0, "applied");

    let (_, third) = webhook(
        &s.app,
        SHOP,
        "evt-stock-1",
        "inventory_levels/update",
        &body,
    )
    .await;
    assert_eq!(third["status"], "duplicate");
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await, after);
    assert_eq!(
        common::count(
            &s.app.pool,
            "SELECT COUNT(*) FROM events WHERE kind = 'inventory.adjusted'"
        )
        .await,
        1
    );

    let (_, other) = webhook(
        &s.app,
        SHOP,
        "evt-stock-2",
        "inventory_levels/update",
        &body,
    )
    .await;
    assert_eq!(other["status"], "accepted");
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        inbound(&s.app, "evt-stock-2").await,
        ("ignored".to_string(), Some("unchanged".to_string()))
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await, after);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stock_is_applied_to_mapped_variants_only(pool: PgPool) {
    let s = shop(pool).await;
    let before = listing_available(&s.app, &s.seller.pubky).await;
    let (status, _) = webhook(
        &s.app,
        SHOP,
        "evt-unmapped",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-9", "variant": "var-9", "available": 50 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        inbound(&s.app, "evt-unmapped").await,
        ("ignored".to_string(), Some("unmapped_variant".to_string()))
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await, before);

    webhook(
        &s.app,
        SHOP,
        "evt-five",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 5 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 5);
    webhook(
        &s.app,
        SHOP,
        "evt-negative",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": -4 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        0,
        "a negative store level clamps to zero"
    );

    let (status, _) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({ "mappings": [
            { "listing_id": "boots_01", "variant_id": "a", "provider_product_id": "prod-1", "provider_variant_id": "var-1" },
            { "listing_id": "boots_01", "variant_id": "b", "provider_product_id": "prod-1", "provider_variant_id": "var-2" },
        ] }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    webhook(
        &s.app,
        SHOP,
        "evt-multi",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-2", "available": 9 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        inbound(&s.app, "evt-multi").await,
        (
            "ignored".to_string(),
            Some("multi_variant_listing".to_string())
        )
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_fulfillment_webhook_ships_the_pubky_order_with_its_tracking(pool: PgPool) {
    let s = shop(pool).await;
    let (status, _) = webhook(
        &s.app,
        SHOP,
        "evt-ship-1",
        "fulfillments/create",
        &json!({ "type": "fulfillment", "order": "ext-1", "carrier": "DHL", "tracking": "JD0146000" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(inbound(&s.app, "evt-ship-1").await.0, "applied");
    let (state, shipment): (String, Value) =
        sqlx::query_as("SELECT state, shipment FROM orders WHERE id = $1::uuid")
            .bind(&s.order_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("order");
    assert_eq!(state, "shipped");
    assert_eq!(shipment["carrier"], "DHL");
    assert_eq!(shipment["tracking_number"], "JD0146000");

    webhook(
        &s.app,
        SHOP,
        "evt-ship-2",
        "fulfillments/create",
        &json!({ "type": "fulfillment", "order": "ext-1", "carrier": "UPS", "tracking": "1Z999" }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        inbound(&s.app, "evt-ship-2").await,
        (
            "ignored".to_string(),
            Some("already_shipped_with_tracking".to_string())
        )
    );
    let tracking: String =
        sqlx::query_scalar("SELECT shipment->>'tracking_number' FROM orders WHERE id = $1::uuid")
            .bind(&s.order_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("tracking");
    assert_eq!(tracking, "JD0146000");

    webhook(
        &s.app,
        SHOP,
        "evt-ship-3",
        "fulfillments/create",
        &json!({ "type": "fulfillment", "order": "merchants-own-order", "carrier": "UPS", "tracking": "X" }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        inbound(&s.app, "evt-ship-3").await,
        ("ignored".to_string(), Some("unknown_order".to_string()))
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_cancel_in_the_store_alerts_the_seller_and_never_refunds(pool: PgPool) {
    let s = shop(pool).await;
    let (status, _) = webhook(
        &s.app,
        SHOP,
        "evt-cancel-1",
        "orders/cancelled",
        &json!({ "type": "cancelled", "order": "ext-1" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(inbound(&s.app, "evt-cancel-1").await.0, "applied");

    let (_, alerts) = api(
        &s.app,
        "GET",
        "/v1/connectors/alerts?unresolved=true",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(alerts["alerts"].as_array().expect("alerts").len(), 1);
    assert_eq!(alerts["alerts"][0]["kind"], "merchant_cancelled");
    assert_eq!(alerts["alerts"][0]["pubky_order_id"], s.order_id);
    assert!(alerts["alerts"][0]["detail"]
        .as_str()
        .expect("detail")
        .contains("Nothing was refunded"));

    let (state, refund, reason): (String, Option<Value>, Option<String>) = sqlx::query_as(
        "SELECT state, external_refund, cancellation_reason FROM orders WHERE id = $1::uuid",
    )
    .bind(&s.order_id)
    .fetch_one(&s.app.pool)
    .await
    .expect("order");
    assert_eq!((state.as_str(), refund, reason), ("paid", None, None));
    assert_eq!(
        common::count(
            &s.app.pool,
            "SELECT COUNT(*) FROM events WHERE kind LIKE 'refund.%' OR kind LIKE 'order.cancel%'"
        )
        .await,
        0
    );
    assert_eq!(
        common::count(&s.app.pool, "SELECT COUNT(*) FROM connector_order_actions").await,
        0
    );

    webhook(
        &s.app,
        SHOP,
        "evt-cancel-2",
        "orders/cancelled",
        &json!({ "type": "cancelled", "order": "ext-1" }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        common::count(&s.app.pool, "SELECT COUNT(*) FROM connector_alerts").await,
        1
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_in_the_store_alerts_the_seller_and_moves_no_money(pool: PgPool) {
    let s = shop(pool).await;
    webhook(
        &s.app,
        SHOP,
        "evt-refund-1",
        "refunds/create",
        &json!({ "type": "refund", "order": "ext-1", "amount_minor": 12500 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    let (_, alerts) = api(
        &s.app,
        "GET",
        "/v1/connectors/alerts",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(alerts["alerts"][0]["kind"], "merchant_refunded");
    let refund: Option<Value> =
        sqlx::query_scalar("SELECT external_refund FROM orders WHERE id = $1::uuid")
            .bind(&s.order_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("order");
    assert_eq!(refund, None);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn uninstalling_the_app_deletes_the_credential_and_the_recipient_key(pool: PgPool) {
    let s = shop(pool).await;
    let (status, _) = webhook(
        &s.app,
        SHOP,
        "evt-uninstall",
        "app/uninstalled",
        &json!({ "type": "uninstalled" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    for table in [
        "connector_credentials",
        "connector_recipient_keys",
        "connector_variant_map",
        "connector_product_selection",
    ] {
        assert_eq!(
            common::count(&s.app.pool, &format!("SELECT COUNT(*) FROM {table}")).await,
            0,
            "{table}"
        );
    }
    assert_eq!(
        common::count(
            &s.app.pool,
            "SELECT COUNT(*) FROM connector_app_credentials WHERE retain_until IS NOT NULL"
        )
        .await,
        1,
        "the app secret is retained, with an end date, for the privacy topics"
    );
    let (_, list) = api(
        &s.app,
        "GET",
        "/v1/connectors",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(list["connections"], json!([]));
    let (_, alerts) = api(
        &s.app,
        "GET",
        "/v1/connectors/alerts",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(alerts["alerts"][0]["kind"], "store_uninstalled");
    let (_, status_body) = api(
        &s.app,
        "GET",
        &format!("/v0/sellers/{}/connector-status", s.seller.pubky),
        None,
        &json!(null),
    )
    .await;
    assert_eq!(
        status_body["stores"],
        json!([]),
        "no key is published any more"
    );
    let _ = s.store;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_privacy_webhooks_are_verified_with_the_retained_secret_after_an_uninstall(
    pool: PgPool,
) {
    let s = shop(pool).await;
    for (event, kind) in [
        ("evt-data", "data_request"),
        ("evt-customer", "customer_redact"),
    ] {
        let (status, body) = webhook(
            &s.app,
            SHOP,
            event,
            &format!("customers/{kind}"),
            &json!({ "type": kind }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "accepted");
    }
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        inbound(&s.app, "evt-data").await,
        (
            "applied".to_string(),
            Some("no store customer data is held".to_string())
        )
    );
    assert_eq!(inbound(&s.app, "evt-customer").await.0, "applied");
    let (_, list) = api(
        &s.app,
        "GET",
        "/v1/connectors",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert_eq!(
        list["connections"][0]["status"], "connected",
        "customer topics change nothing"
    );

    // The merchant uninstalls: the store credential goes, the app secret is
    // retained (with an end date) for the privacy topics that follow.
    webhook(
        &s.app,
        SHOP,
        "evt-uninstall",
        "app/uninstalled",
        &json!({ "type": "uninstalled" }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        common::count(&s.app.pool, "SELECT COUNT(*) FROM connector_credentials").await,
        0
    );
    let retained: (i64, Option<chrono::DateTime<chrono::Utc>>) =
        sqlx::query_as("SELECT COUNT(*), MAX(retain_until) FROM connector_app_credentials")
            .fetch_one(&s.app.pool)
            .await
            .expect("retention");
    assert_eq!(retained.0, 1, "the secret is kept after the uninstall");
    let until = retained.1.expect("a retention end is recorded");
    assert_eq!(
        (until - s.app.clock.now()).num_days(),
        30,
        "retention is capped at 30 days"
    );

    // 48 hours later Shopify sends shop/redact: verified with the retained
    // secret, handled, and then the secret is deleted.
    s.app.clock.advance_seconds(48 * 3600);
    let (status, body) = webhook(
        &s.app,
        SHOP,
        "evt-redact",
        "shop/redact",
        &json!({ "type": "shop_redact" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "accepted");
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        inbound(&s.app, "evt-redact").await,
        (
            "applied".to_string(),
            Some("store data deleted".to_string())
        )
    );
    assert_eq!(
        common::count(
            &s.app.pool,
            "SELECT COUNT(*) FROM connector_app_credentials"
        )
        .await,
        0,
        "shop/redact ends the retention"
    );
    let leftover: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM connector_inbound_events WHERE event <> '{}'::jsonb AND provider_event_id <> 'evt-redact'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("count");
    assert_eq!(leftover, 0, "stored event payloads are emptied");
    // With the secret gone nothing can be verified for this connection.
    let (status, _) = webhook(
        &s.app,
        SHOP,
        "evt-late",
        "shop/redact",
        &json!({ "type": "shop_redact" }),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_retained_secret_is_deleted_when_its_thirty_days_end(pool: PgPool) {
    let s = shop(pool).await;
    webhook(
        &s.app,
        SHOP,
        "evt-uninstall",
        "app/uninstalled",
        &json!({ "type": "uninstalled" }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    s.app.clock.advance_seconds(29 * 24 * 3600);
    let report = worker::run_pass(&s.app.state).await.expect("pass");
    assert_eq!(report.app_secrets_purged, 0);
    let (status, _) = webhook(
        &s.app,
        SHOP,
        "evt-day-29",
        "customers/redact",
        &json!({ "type": "customer_redact" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "still verifiable on day 29");
    s.app.clock.advance_seconds(2 * 24 * 3600);
    let report = worker::run_pass(&s.app.state).await.expect("pass");
    assert_eq!(report.app_secrets_purged, 1);
    let (status, _) = webhook(
        &s.app,
        SHOP,
        "evt-day-31",
        "customers/redact",
        &json!({ "type": "customer_redact" }),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unreadable_but_signed_event_is_acknowledged_and_ignored(pool: PgPool) {
    let s = shop(pool).await;
    let (status, body) = signed_webhook(
        &s.app,
        SHOP,
        "evt-garbage",
        "stock",
        b"not json at all".to_vec(),
        TEST_APP_SECRET,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a 4xx would make the store retry for days"
    );
    assert_eq!(body["status"], "ignored");
    let (status, body) = webhook(
        &s.app,
        SHOP,
        "evt-topic",
        "customers/update",
        &json!({ "type": "customer" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "accepted");
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(inbound(&s.app, "evt-topic").await.0, "ignored");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_stock_poll_applies_catalog_stock_to_mapped_variants(pool: PgPool) {
    let s = shop(pool).await;
    let variant = |id: &str, stock: Option<i64>| CatalogVariant {
        provider_variant_id: id.to_string(),
        sku: None,
        title: None,
        option_values: vec![],
        price: Price {
            amount_minor: 1,
            currency: "USD".to_string(),
            exponent: 2,
        },
        stock,
        made_to_order: false,
        image_url: None,
    };
    let product = |id: &str, variants: Vec<CatalogVariant>| CatalogProduct {
        provider_product_id: id.to_string(),
        handle: None,
        title: id.to_string(),
        description: None,
        url: None,
        options: Vec::<CatalogOption>::new(),
        image_urls: vec![],
        categories: vec![],
        attributes: vec![],
        variants,
    };
    s.store.set_catalog(vec![
        product("prod-0", vec![variant("unmapped", Some(99))]),
        product("prod-1", vec![variant("var-1", Some(4))]),
    ]);
    let applied = worker::poll_stock(&s.app.state).await.expect("poll");
    assert_eq!(applied, 1);
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 4);
    assert_eq!(worker::poll_stock(&s.app.state).await.expect("poll"), 0);

    s.store
        .set_catalog(vec![product("prod-1", vec![variant("var-1", None)])]);
    assert_eq!(worker::poll_stock(&s.app.state).await.expect("poll"), 0);
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 4);

    // The store now sells the variant without a limit: the poll makes the
    // listing made to order, once.
    let unlimited = CatalogVariant {
        made_to_order: true,
        ..variant("var-1", None)
    };
    s.store
        .set_catalog(vec![product("prod-1", vec![unlimited.clone()])]);
    assert_eq!(worker::poll_stock(&s.app.state).await.expect("poll"), 1);
    assert_eq!(worker::poll_stock(&s.app.state).await.expect("poll"), 0);
    let (available, total, _) = listing_available(&s.app, &s.seller.pubky).await;
    assert_eq!(
        (available, total),
        (0, 1),
        "only the sold unit is on the books"
    );
    let (state, made_to_order): (String, bool) = sqlx::query_as(
        "SELECT state, made_to_order FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("listing");
    assert_eq!((state.as_str(), made_to_order), ("available", true));

    // Tracked again with 2: the poll puts the store's count back on sale.
    s.store
        .set_catalog(vec![product("prod-1", vec![variant("var-1", Some(2))])]);
    assert_eq!(worker::poll_stock(&s.app.state).await.expect("poll"), 1);
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 2);
    assert_eq!(worker::poll_stock(&s.app.state).await.expect("poll"), 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn saving_mappings_reads_the_stores_stock_on_the_next_tick_once(pool: PgPool) {
    let s = shop(pool).await;
    s.store.set_catalog(vec![CatalogProduct {
        provider_product_id: "prod-1".to_string(),
        handle: Some("tee".to_string()),
        title: "Tee".to_string(),
        description: None,
        url: None,
        options: Vec::<CatalogOption>::new(),
        image_urls: vec![],
        categories: vec![],
        attributes: vec![],
        variants: vec![CatalogVariant {
            provider_variant_id: "var-1".to_string(),
            sku: Some("TEE-1".to_string()),
            title: None,
            option_values: vec![],
            price: Price {
                amount_minor: 1,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: None,
            made_to_order: true,
            image_url: None,
        }],
    }]);
    // `shop` saved the mapping: the next tick reads the store once.
    assert_eq!(
        worker::refresh_requested_stock(&s.app.state)
            .await
            .expect("refresh"),
        1
    );
    let made_to_order: bool = sqlx::query_scalar(
        "SELECT made_to_order FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("listing");
    assert!(
        made_to_order,
        "a linked print-on-demand variant is orderable at once"
    );
    assert_eq!(
        worker::refresh_requested_stock(&s.app.state)
            .await
            .expect("refresh"),
        0,
        "the request is cleared"
    );
    let requested: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("connection");
    assert_eq!(requested, None);
}

async fn stock_flags(s: &Shop) -> (i64, i64, String, bool) {
    sqlx::query_as(
        "SELECT available_quantity, total_quantity, state, made_to_order FROM listings \
         WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("listing")
}

async fn made_to_order_by_webhook(s: &Shop, event_id: &str) {
    webhook(
        &s.app,
        SHOP,
        event_id,
        "inventory_items/update",
        &json!({ "type": "made_to_order", "product": "prod-1", "variant": "var-1" }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(stock_flags(s).await, (0, 1, "available".to_string(), true));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn unlinking_a_made_to_order_listing_takes_it_off_sale(pool: PgPool) {
    let s = shop(pool).await;
    made_to_order_by_webhook(&s, "evt-mto-unlink").await;
    let (status, body) = api(
        &s.app,
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({ "mappings": [] }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        stock_flags(&s).await,
        (0, 1, "sold".to_string(), false),
        "no store makes it now: counted again, nothing on sale, the sale kept"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn disconnecting_the_store_takes_its_made_to_order_listings_off_sale(pool: PgPool) {
    let s = shop(pool).await;
    made_to_order_by_webhook(&s, "evt-mto-disconnect").await;
    let (status, body) = api(
        &s.app,
        "DELETE",
        &format!("/v1/connectors/{}", s.connection),
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert!(status.is_success(), "{status}: {body}");
    assert_eq!(stock_flags(&s).await, (0, 1, "sold".to_string(), false));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_made_to_order_webhook_applies_to_mapped_variants_only(pool: PgPool) {
    let s = shop(pool).await;
    webhook(
        &s.app,
        SHOP,
        "evt-mto-unmapped",
        "inventory_items/update",
        &json!({ "type": "made_to_order", "product": "prod-9", "variant": "var-9" }),
    )
    .await;
    webhook(
        &s.app,
        SHOP,
        "evt-mto-1",
        "inventory_items/update",
        &json!({ "type": "made_to_order", "product": "prod-1", "variant": "var-1" }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        inbound(&s.app, "evt-mto-unmapped").await,
        ("ignored".to_string(), Some("unmapped_variant".to_string()))
    );
    assert_eq!(
        inbound(&s.app, "evt-mto-1").await,
        ("applied".to_string(), Some("made to order".to_string()))
    );
    let made_to_order: bool = sqlx::query_scalar(
        "SELECT made_to_order FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("listing");
    assert!(made_to_order);
    webhook(
        &s.app,
        SHOP,
        "evt-stock-after",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 5 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        inbound(&s.app, "evt-stock-after").await,
        ("applied".to_string(), Some("counted again".to_string()))
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 5);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_shipment_the_marketplace_refuses_is_not_dropped_quietly(pool: PgPool) {
    let s = shop(pool).await;
    // A tracking number with a control character is refused by the command's
    // validation: the store says the order shipped, Pubky would not record it.
    webhook(
        &s.app,
        SHOP,
        "evt-ship-bad",
        "fulfillments/create",
        &json!({ "type": "fulfillment", "order": "ext-1", "carrier": "DHL", "tracking": "JD\u{7}1" }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive");
    assert_eq!(
        inbound(&s.app, "evt-ship-bad").await,
        (
            "ignored".to_string(),
            Some("refused_invalid_command".to_string())
        )
    );
    let (_, alerts) = api(
        &s.app,
        "GET",
        "/v1/connectors/alerts?unresolved=true",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    let alerts = alerts["alerts"].as_array().expect("alerts");
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    assert_eq!(alerts[0]["kind"], "inbound_failed");
    assert_eq!(alerts[0]["pubky_order_id"], s.order_id);
    assert!(alerts[0]["detail"]
        .as_str()
        .expect("detail")
        .contains("refused to record"));
    let state: String = sqlx::query_scalar("SELECT state FROM orders WHERE id = $1::uuid")
        .bind(&s.order_id)
        .fetch_one(&s.app.pool)
        .await
        .expect("order");
    assert_eq!(state, "paid", "nothing was shipped");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_inbound_worker_cannot_overwrite_reclaimed_outcome(pool: PgPool) {
    use std::time::Duration;

    use marketplace_service::connectors::provider::{ProviderError, ResolvedStock};

    let mut settings = test_settings();
    settings.provider_timeout = Duration::from_secs(30);
    settings.lease = Duration::from_secs(300);
    let lease_secs = i64::try_from(settings.lease.as_secs()).expect("lease secs");
    let prior_attempts = settings.max_attempts - 1;

    let s = shop_with_settings(pool, settings).await;
    webhook(
        &s.app,
        SHOP,
        "evt-fenced-1",
        "inventory_levels/update",
        &json!({ "type": "inventory_changed", "item_id": "inv-1" }),
    )
    .await;
    // Place the event at `max_attempts - 1` so worker 1's claim reaches
    // `max_attempts` and would mark `failed` + raise `inbound_failed` if
    // `AND attempts = $5` in `inbound::settle` were missing while worker 2
    // still holds the row in `state = 'pending'`.
    sqlx::query(
        "UPDATE connector_inbound_events SET attempts = $1 WHERE provider_event_id = 'evt-fenced-1'",
    )
    .bind(prior_attempts)
    .execute(&s.app.pool)
    .await
    .expect("seed attempts");

    {
        let mut results = s
            .store
            .inventory_results
            .lock()
            .expect("inventory results lock");
        results.push_back(Err(ProviderError::Unknown(
            "stale worker slow failure".into(),
        )));
        results.push_back(Ok(Some(ResolvedStock {
            provider_product_id: "prod-1".to_string(),
            provider_variant_id: "var-1".to_string(),
            available: Some(6),
            made_to_order: false,
        })));
    }
    let gate1 = s.store.open_inventory_gate();
    let state1 = s.app.state.clone();
    let worker1 = tokio::spawn(async move { worker::drive_inbound(&state1, 10).await });
    gate1.entered.notified().await;

    // Advance past the lease and open a second gate BEFORE spawning worker 2
    // so worker 2 reclaims (bumping `attempts`) and pauses while the row is
    // still `state = 'pending'`.
    s.app.clock.advance_seconds(lease_secs + 1);
    let gate2 = s.store.open_inventory_gate();
    let state2 = s.app.state.clone();
    let worker2 = tokio::spawn(async move { worker::drive_inbound(&state2, 10).await });
    gate2.entered.notified().await;

    // Release worker 1 while worker 2 still holds the row in `pending`.
    // Only `AND attempts = $5` in `inbound::settle` prevents worker 1 from
    // overwriting `pending` to `failed` and raising `inbound_failed`.
    gate1.release.notify_one();
    let worker1_finished = worker1
        .await
        .expect("worker 1 join")
        .expect("worker 1 returns Ok");
    assert_eq!(
        worker1_finished, 0,
        "stale worker must be fenced out of settle while row is still pending at higher attempts"
    );
    assert_eq!(
        inbound(&s.app, "evt-fenced-1").await.0,
        "pending",
        "stale worker must not mark worker 2's active pending row failed"
    );
    let (_, alerts) = api(
        &s.app,
        "GET",
        "/v1/connectors/alerts?unresolved=true",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    let alerts = alerts["alerts"].as_array().expect("alerts");
    assert!(
        alerts.is_empty(),
        "stale fenced worker must not raise an InboundFailed alert: {alerts:?}"
    );

    // Release worker 2 and verify it completes cleanly and updates stock.
    gate2.release.notify_one();
    let worker2_finished = worker2
        .await
        .expect("worker 2 join")
        .expect("worker 2 returns Ok");
    assert_eq!(worker2_finished, 1, "reclaiming worker settles the event");
    assert_eq!(inbound(&s.app, "evt-fenced-1").await.0, "applied");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 6);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_inbound_worker_retry_cannot_clobber_reclaimed_lease(pool: PgPool) {
    use std::time::Duration;

    use chrono::{DateTime, Utc};
    use marketplace_service::connectors::provider::{ProviderError, ResolvedStock};

    let mut settings = test_settings();
    settings.provider_timeout = Duration::from_secs(30);
    settings.lease = Duration::from_secs(300);
    let lease_secs = i64::try_from(settings.lease.as_secs()).expect("lease secs");

    let s = shop_with_settings(pool, settings).await;
    webhook(
        &s.app,
        SHOP,
        "evt-fenced-retry-1",
        "inventory_levels/update",
        &json!({ "type": "inventory_changed", "item_id": "inv-1" }),
    )
    .await;

    // Leave attempts at 0 (below max_attempts - 1) so worker 1's transient
    // failure hits the non-terminal retry UPDATE (`AND attempts = $4`).
    {
        let mut results = s
            .store
            .inventory_results
            .lock()
            .expect("inventory results lock");
        results.push_back(Err(ProviderError::Unknown(
            "stale worker transient retry".into(),
        )));
        results.push_back(Ok(Some(ResolvedStock {
            provider_product_id: "prod-1".to_string(),
            provider_variant_id: "var-1".to_string(),
            available: Some(4),
            made_to_order: false,
        })));
    }

    let gate1 = s.store.open_inventory_gate();
    let state1 = s.app.state.clone();
    let worker1 = tokio::spawn(async move { worker::drive_inbound(&state1, 10).await });
    gate1.entered.notified().await;

    s.app.clock.advance_seconds(lease_secs + 1);
    let gate2 = s.store.open_inventory_gate();
    let state2 = s.app.state.clone();
    let worker2 = tokio::spawn(async move { worker::drive_inbound(&state2, 10).await });
    gate2.entered.notified().await;

    let before_stale_retry: (
        String,
        i32,
        Option<DateTime<Utc>>,
        DateTime<Utc>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT state, attempts, lease_until, next_attempt_at, outcome \
         FROM connector_inbound_events WHERE provider_event_id = 'evt-fenced-retry-1'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("row held by worker 2");
    assert_eq!(before_stale_retry.0, "pending");
    assert_eq!(before_stale_retry.1, 2);
    assert!(before_stale_retry.2.is_some());
    assert_eq!(before_stale_retry.4, None);

    // Release worker 1 while worker 2 still holds the row in `pending`.
    // Worker 1's non-terminal retry UPDATE must match 0 rows and leave worker
    // 2's lease_until, next_attempt_at, and outcome untouched.
    gate1.release.notify_one();
    let worker1_finished = worker1
        .await
        .expect("worker 1 join")
        .expect("worker 1 returns Ok");
    assert_eq!(worker1_finished, 0);

    let after_stale_retry: (
        String,
        i32,
        Option<DateTime<Utc>>,
        DateTime<Utc>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT state, attempts, lease_until, next_attempt_at, outcome \
         FROM connector_inbound_events WHERE provider_event_id = 'evt-fenced-retry-1'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("row after stale retry");
    assert_eq!(
        after_stale_retry, before_stale_retry,
        "stale retry UPDATE must not clear lease_until or overwrite next_attempt_at/outcome"
    );

    // Release worker 2 and verify clean completion.
    gate2.release.notify_one();
    let worker2_finished = worker2
        .await
        .expect("worker 2 join")
        .expect("worker 2 returns Ok");
    assert_eq!(worker2_finished, 1);
    assert_eq!(inbound(&s.app, "evt-fenced-retry-1").await.0, "applied");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 4);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn preprocessing_lease_yield_releases_current_and_tail_claims_without_spending_attempts(
    pool: PgPool,
) {
    use std::time::Duration;

    use chrono::{DateTime, Utc};
    use marketplace_service::connectors::provider::{ProviderError, ResolvedStock};

    let mut settings = test_settings();
    settings.provider_timeout = Duration::from_secs(30);
    settings.lease = Duration::from_secs(300);
    let lease_secs = i64::try_from(settings.lease.as_secs()).expect("lease secs");
    let timeout_secs = i64::try_from(settings.provider_timeout.as_secs()).expect("timeout secs");
    let tail_prior_attempts = settings.max_attempts - 2;

    let s = shop_with_settings(pool, settings).await;
    // Enqueue 3 events with strictly increasing next_attempt_at so claim order
    // is deterministic: evt-head, evt-mid, evt-tail.
    webhook(
        &s.app,
        SHOP,
        "evt-yield-head",
        "inventory_levels/update",
        &json!({ "type": "inventory_changed", "item_id": "inv-1" }),
    )
    .await;
    s.app.clock.advance_seconds(1);
    webhook(
        &s.app,
        SHOP,
        "evt-yield-mid",
        "inventory_levels/update",
        &json!({ "type": "inventory_changed", "item_id": "inv-1" }),
    )
    .await;
    s.app.clock.advance_seconds(1);
    webhook(
        &s.app,
        SHOP,
        "evt-yield-tail",
        "inventory_levels/update",
        &json!({ "type": "inventory_changed", "item_id": "inv-1" }),
    )
    .await;

    // Seed evt-yield-tail at max_attempts - 2: if the unstarted claim spent an
    // attempt (moving it to max_attempts - 1), its first real transient failure
    // after reclaim would hit attempts >= max_attempts and terminalize.
    sqlx::query(
        "UPDATE connector_inbound_events SET attempts = $1 WHERE provider_event_id = 'evt-yield-tail'",
    )
    .bind(tail_prior_attempts)
    .execute(&s.app.pool)
    .await
    .expect("seed tail attempts");

    {
        let mut results = s
            .store
            .inventory_results
            .lock()
            .expect("inventory results lock");
        results.push_back(Ok(Some(ResolvedStock {
            provider_product_id: "prod-1".to_string(),
            provider_variant_id: "var-1".to_string(),
            available: Some(9),
            made_to_order: false,
        })));
    }

    let gate = s.store.open_inventory_gate();
    let state1 = s.app.state.clone();
    let worker1 = tokio::spawn(async move { worker::drive_inbound(&state1, 10).await });
    gate.entered.notified().await;

    // All 3 rows were leased together in one batch before evt-yield-head paused.
    let leased_tail: (String, i32, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT state, attempts, lease_until FROM connector_inbound_events \
         WHERE provider_event_id = 'evt-yield-tail'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("tail while leased");
    assert_eq!(leased_tail.0, "pending");
    assert_eq!(
        leased_tail.1,
        tail_prior_attempts + 1,
        "fresh claim increments attempts to preserve the legacy pre-0116 CAS fence"
    );
    assert!(leased_tail.2.is_some());

    // Advance the clock to lease_until - provider_timeout so the pre-processing
    // guard fires on evt-yield-mid immediately after evt-yield-head settles.
    s.app.clock.advance_seconds(lease_secs - timeout_secs);
    gate.release.notify_one();
    let worker1_finished = worker1
        .await
        .expect("worker 1 join")
        .expect("worker 1 returns Ok");
    assert_eq!(worker1_finished, 1, "only evt-yield-head processed");
    assert_eq!(inbound(&s.app, "evt-yield-head").await.0, "applied");

    // Both the guarded row (evt-yield-mid) and the unvisited tail row
    // (evt-yield-tail) must be immediately released with their pre-claim
    // attempt counts restored.
    let mid_after_yield: (String, i32, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT state, attempts, lease_until FROM connector_inbound_events \
         WHERE provider_event_id = 'evt-yield-mid'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("mid after yield");
    assert_eq!(mid_after_yield, ("pending".to_string(), 0, None));

    let tail_after_yield: (String, i32, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT state, attempts, lease_until FROM connector_inbound_events \
         WHERE provider_event_id = 'evt-yield-tail'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("tail after yield");
    assert_eq!(
        tail_after_yield,
        ("pending".to_string(), tail_prior_attempts, None)
    );

    // Without advancing past the original lease_until, a new drive_inbound call
    // immediately reclaims both rows. evt-yield-mid applies cleanly, and
    // evt-yield-tail's first real transient failure retries instead of
    // terminalizing into failed + InboundFailed alert.
    {
        let mut results = s
            .store
            .inventory_results
            .lock()
            .expect("inventory results lock");
        results.push_back(Ok(Some(ResolvedStock {
            provider_product_id: "prod-1".to_string(),
            provider_variant_id: "var-1".to_string(),
            available: Some(5),
            made_to_order: false,
        })));
        results.push_back(Err(ProviderError::Unknown(
            "first real transient error".into(),
        )));
    }
    let worker2_finished = worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("worker 2 reclaims immediately");
    assert_eq!(worker2_finished, 1, "evt-yield-mid applied, tail retried");
    assert_eq!(inbound(&s.app, "evt-yield-mid").await.0, "applied");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 5);

    let tail_after_retry: (String, i32, Option<DateTime<Utc>>, Option<String>) = sqlx::query_as(
        "SELECT state, attempts, lease_until, outcome FROM connector_inbound_events \
         WHERE provider_event_id = 'evt-yield-tail'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("tail after first real transient error");
    assert_eq!(
        tail_after_retry,
        (
            "pending".to_string(),
            tail_prior_attempts + 1,
            None,
            Some("provider_unavailable".to_string()),
        ),
        "tail row must retry instead of terminalizing after an unstarted yield"
    );
    let (_, alerts) = api(
        &s.app,
        "GET",
        "/v1/connectors/alerts?unresolved=true",
        Some(&s.seller.token),
        &json!(null),
    )
    .await;
    assert!(
        alerts["alerts"].as_array().expect("alerts").is_empty(),
        "tail retry must not raise InboundFailed alert: {alerts:?}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn mid_processing_lease_expired_keeps_started_claim_and_releases_untouched_tail_rows(
    pool: PgPool,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use chrono::{DateTime, Utc};
    use marketplace_service::clock::Clock;
    use marketplace_service::connectors::provider::ResolvedStock;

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
    settings.provider_timeout = Duration::from_secs(30);
    settings.lease = Duration::from_secs(300);
    let lease_secs = i64::try_from(settings.lease.as_secs()).expect("lease secs");
    let timeout_secs = i64::try_from(settings.provider_timeout.as_secs()).expect("timeout secs");
    let tail_prior_attempts = settings.max_attempts - 2;

    let s = shop_with_settings(pool, settings).await;
    webhook(
        &s.app,
        SHOP,
        "evt-mid-started",
        "inventory_levels/update",
        &json!({ "type": "inventory_changed", "item_id": "inv-1" }),
    )
    .await;
    s.app.clock.advance_seconds(1);
    webhook(
        &s.app,
        SHOP,
        "evt-mid-tail",
        "inventory_levels/update",
        &json!({ "type": "inventory_changed", "item_id": "inv-1" }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events SET attempts = $1 WHERE provider_event_id = 'evt-mid-tail'",
    )
    .bind(tail_prior_attempts)
    .execute(&s.app.pool)
    .await
    .expect("seed tail attempts");

    {
        let mut results = s
            .store
            .inventory_results
            .lock()
            .expect("inventory results lock");
        results.push_back(Ok(Some(ResolvedStock {
            provider_product_id: "prod-1".to_string(),
            provider_variant_id: "var-1".to_string(),
            available: Some(7),
            made_to_order: false,
        })));
    }

    // Calls 0..3 return `base` (batch claim, pre-processing guard, handle entry);
    // call 3 (resolve_inventory pre-GET guard) jumps to lease_until - provider_timeout,
    // triggering Handled::LeaseExpired after evt-mid-started began processing.
    let base = s.app.clock.now();
    let expected_lease_until = base + chrono::Duration::seconds(lease_secs);
    let mut step_state = s.app.state.clone();
    step_state.clock = Arc::new(StepClock {
        base,
        jump_after_calls: 3,
        jump_secs: lease_secs - timeout_secs,
        calls: AtomicUsize::new(0),
    });

    let worker1_finished = worker::drive_inbound(&step_state, 10)
        .await
        .expect("worker 1 yields on Handled::LeaseExpired");
    assert_eq!(worker1_finished, 0);

    // Started row keeps its incremented attempts and active lease_until.
    let started_row: (String, i32, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT state, attempts, lease_until FROM connector_inbound_events \
         WHERE provider_event_id = 'evt-mid-started'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("started row");
    assert_eq!(
        started_row,
        ("pending".to_string(), 1, Some(expected_lease_until)),
        "started row must not roll back attempts or clear lease_until on Handled::LeaseExpired"
    );

    // Untouched tail row is released immediately with pre-claim attempts intact.
    let tail_row: (String, i32, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT state, attempts, lease_until FROM connector_inbound_events \
         WHERE provider_event_id = 'evt-mid-tail'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("tail row");
    assert_eq!(
        tail_row,
        ("pending".to_string(), tail_prior_attempts, None),
        "untouched tail row must be released without spending an attempt"
    );

    // Advance app clock to base + (lease - timeout), still BEFORE evt-mid-started's
    // lease expires: worker 2 immediately reclaims and applies evt-mid-tail
    // while leaving evt-mid-started untouched under its lease.
    s.app.clock.advance_seconds(lease_secs - timeout_secs);
    let worker2_finished = worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("worker 2 processes released tail immediately");
    assert_eq!(worker2_finished, 1);
    assert_eq!(inbound(&s.app, "evt-mid-tail").await.0, "applied");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 7);
    let tail_attempts_after: i32 = sqlx::query_scalar(
        "SELECT attempts FROM connector_inbound_events WHERE provider_event_id = 'evt-mid-tail'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("tail attempts");
    assert_eq!(tail_attempts_after, tail_prior_attempts + 1);
    assert_eq!(inbound(&s.app, "evt-mid-started").await.0, "pending");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn claimed_inbound_batch_applies_events_in_strict_due_order_even_under_reverse_heap_order(
    pool: PgPool,
) {
    let s = shop(pool).await;
    // Enqueue 8 WooCommerce-style absolute stock webhooks in ascending time
    // order ending at sold-out (0).
    let levels = [8_i64, 7, 6, 5, 4, 3, 2, 0];
    for (idx, level) in levels.iter().enumerate() {
        s.app.clock.advance_seconds(1);
        webhook(
            &s.app,
            SHOP,
            &format!("evt-order-{idx}"),
            "product.updated",
            &json!({
                "type": "stock",
                "product": "prod-1",
                "variant": "var-1",
                "available": level,
            }),
        )
        .await;
    }
    // Rewrite earlier rows via MVCC updates in reverse order so their physical
    // heap tuples sit AFTER the newer rows (reproducing Postgres returning
    // `UPDATE ... FROM due RETURNING` rows in reverse heap order).
    for idx in (0..levels.len()).rev() {
        sqlx::query(
            "UPDATE connector_inbound_events SET outcome = NULL WHERE provider_event_id = $1",
        )
        .bind(format!("evt-order-{idx}"))
        .execute(&s.app.pool)
        .await
        .expect("churn heap order");
    }

    let finished = worker::drive_inbound(&s.app.state, 8)
        .await
        .expect("drive 8-row inbound batch");
    assert_eq!(finished, 8);
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        0,
        "latest sold-out webhook (0) must be applied last even when Postgres returns updated rows out of due order"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn slow_catalog_stock_poll_cannot_overwrite_newer_inbound_webhook(pool: PgPool) {
    use marketplace_service::connectors::provider::{CatalogProduct, CatalogVariant, Price};

    let s = shop(pool).await;
    // Seed catalog reporting stock = 5 for mapped prod-1/var-1.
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
            stock: Some(5),
            made_to_order: false,
            image_url: None,
        }],
    }]);

    // Pause a slow catalog poll inside list_catalog (after it captured
    // pre-read stock fences, about to return stock = 5).
    let gate = s.store.open_catalog_gate(Some(0));
    let poll_state = s.app.state.clone();
    let slow_poll = tokio::spawn(async move { worker::poll_stock(&poll_state).await });
    gate.entered.notified().await;

    // While the catalog HTTP request is in flight, a newer webhook reports
    // stock = 0 and commits on the fast loop.
    webhook(
        &s.app,
        SHOP,
        "evt-sold-out-mid-poll",
        "product.updated",
        &json!({
            "type": "stock",
            "product": "prod-1",
            "variant": "var-1",
            "available": 0,
        }),
    )
    .await;
    let finished = worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive sold-out webhook");
    assert_eq!(finished, 1);
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 0);

    // Release the delayed catalog poll returning stock = 5: it must NOT put
    // the 5 stale units back on sale.
    gate.release.notify_one();
    slow_poll
        .await
        .expect("slow poll join")
        .expect("slow poll ok");
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        0,
        "delayed catalog poll response (5) must not overwrite newer sold-out webhook (0)"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn remap_to_new_listing_at_epoch_zero_mid_catalog_poll_plus_webhook_cannot_be_overwritten(
    pool: PgPool,
) {
    let s = shop(pool).await;
    // Register a second listing B with stock = 1 (starts at server_revision 1).
    let mut reg_b = common::register_command(&s.seller.pubky, 1);
    reg_b["command_id"] = json!("00000000-0000-4000-8000-000000009701");
    reg_b["aggregate_id"] = json!(format!("listing:{}_boots_02", s.seller.pubky));
    reg_b["payload"]["listing_id"] = json!("boots_02");
    let (status, body) = common::execute(&s.app, &s.seller.token, &reg_b).await;
    assert_eq!(status, StatusCode::OK, "register boots_02: {body}");

    let before_a = listing_available(&s.app, &s.seller.pubky).await.0;
    let avail_b = |pool: &PgPool, seller: &str| {
        let pool = pool.clone();
        let seller = seller.to_string();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT available_quantity FROM listings \
                 WHERE seller_pubky = $1 AND listing_id = 'boots_02'",
            )
            .bind(&seller)
            .fetch_one(&pool)
            .await
            .expect("boots_02 available")
        }
    };
    assert_eq!(avail_b(&s.app.pool, &s.seller.pubky).await, 1);

    // Delayed catalog poll reads stock = 5 for prod-1/var-1 while mapped to boots_01 (epoch 0).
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
            stock: Some(5),
            made_to_order: false,
            image_url: None,
        }],
    }]);

    let gate = s.store.open_catalog_gate(Some(0));
    let poll_state = s.app.state.clone();
    let slow_poll = tokio::spawn(async move { worker::poll_stock(&poll_state).await });
    gate.entered.notified().await;

    // While catalog HTTP is in flight, replace_mappings remaps prod-1/var-1 to
    // boots_02 (fresh mapping_id, epoch 0, catalog_walk_generation bumped).
    // Then a webhook reports stock = 0 for prod-1/var-1 on boots_02.
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_02",
        "prod-1",
        "var-1",
    )
    .await;
    webhook(
        &s.app,
        SHOP,
        "evt-remap-sold-out",
        "product.updated",
        &json!({
            "type": "stock",
            "product": "prod-1",
            "variant": "var-1",
            "available": 0,
        }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive webhook on remapped listing");

    // Release delayed catalog poll returning stock = 5: must NOT overwrite
    // boots_02 (remapped at epoch 0) or restock unmapped boots_01!
    gate.release.notify_one();
    slow_poll
        .await
        .expect("slow poll join")
        .expect("slow poll ok");
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        before_a,
        "unmapped boots_01 must not be restocked by delayed poll"
    );
    assert_eq!(
        avail_b(&s.app.pool, &s.seller.pubky).await,
        0,
        "remapped boots_02 at epoch 0 must never lose its revision fence or be overwritten with 5"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn atomic_catalog_stock_fence_rejects_unmap_or_remap_right_before_inventory_adjust_and_tracking(
    pool: PgPool,
) {
    use marketplace_service::connectors::stock::{
        apply_made_to_order_fenced, apply_stock_level_fenced, CatalogStockWriteFence, StockOutcome,
    };
    use marketplace_service::connectors::store;
    use marketplace_service::inventory::CatalogStockFence;

    let s = shop(pool).await;
    let connection = store::get(&s.app.pool, s.connection)
        .await
        .expect("get conn")
        .expect("conn exists");
    let mapping = store::mapping_for_provider_variant(&s.app.pool, s.connection, "prod-1", "var-1")
        .await
        .expect("get mapping")
        .expect("mapping exists");
    let fences =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot fences");
    let mapping_fence = fences
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mapping fence")
        .clone();
    let expected_revision = *fences
        .listing_revisions
        .get("boots_01")
        .expect("boots_01 revision");
    let write_fence = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences.walk_generation.expect("walk gen"),
            mapping_id: mapping_fence.mapping_id,
            stock_epoch: mapping_fence.stock_epoch,
            webhook_revision_bumps: mapping_fence.webhook_revision_bumps,
            listing_id: mapping_fence.listing_id.clone(),
            variant_id: mapping_fence.variant_id.clone(),
            observed_at: s.app.clock.now(),
            observed_seq: 0,
        },
        expected_revision,
    };

    let avail_before = listing_available(&s.app, &s.seller.pubky).await;

    // 1. Hold `connector_connections FOR UPDATE` (simulating an in-flight
    //    `replace_mappings` that unmaps `prod-1/var-1` WITHOUT changing
    //    `boots_01.server_revision`!) while `apply_stock_level_fenced` runs.
    let mut tx = s.app.pool.begin().await.expect("begin tx");
    sqlx::query("SELECT 1 FROM connector_connections WHERE id = $1 FOR UPDATE")
        .bind(s.connection)
        .execute(&mut *tx)
        .await
        .expect("lock connection");
    sqlx::query("DELETE FROM connector_variant_map WHERE connection_id = $1")
        .bind(s.connection)
        .execute(&mut *tx)
        .await
        .expect("unmap");
    sqlx::query(
        "UPDATE connector_connections SET catalog_walk_generation = catalog_walk_generation + 1 \
         WHERE id = $1",
    )
    .bind(s.connection)
    .execute(&mut *tx)
    .await
    .expect("bump walk gen");

    let state_clone = s.app.state.clone();
    let conn_clone = connection.clone();
    let mapping_clone = mapping.clone();
    let fence_clone = write_fence.clone();
    let adjust_task = tokio::spawn(async move {
        apply_stock_level_fenced(&state_clone, &conn_clone, &mapping_clone, 99, &fence_clone).await
    });

    // Give adjust_task time to block on `connector_connections FOR SHARE`, then commit unmap.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    tx.commit().await.expect("commit unmap");

    let outcome = adjust_task
        .await
        .expect("adjust join")
        .expect("adjust returns Ok");
    assert_eq!(
        outcome,
        StockOutcome::Ignored("catalog_fence_stale"),
        "unmap right before inventory.adjust must be rejected atomically as catalog_fence_stale even when listing server_revision did not change"
    );
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await,
        avail_before
    );

    // 2. Recreate the exact same mapping (`prod-1/var-1` -> `boots_01`, fresh
    //    mapping_id, stock_epoch = 0, boots_01.server_revision still unchanged!):
    //    BOTH `apply_stock_level_fenced` and `apply_made_to_order_fenced` with
    //    the stale fence MUST still be rejected atomically.
    map_listing(
        &s.app,
        &s.seller,
        s.connection,
        "boots_01",
        "prod-1",
        "var-1",
    )
    .await;
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.2,
        expected_revision,
        "boots_01 server_revision stayed unchanged across unmap + remap"
    );
    let adjust_after_remap =
        apply_stock_level_fenced(&s.app.state, &connection, &mapping, 88, &write_fence)
            .await
            .expect("adjust after remap");
    assert_eq!(
        adjust_after_remap,
        StockOutcome::Ignored("catalog_fence_stale")
    );
    let mto_after_remap =
        apply_made_to_order_fenced(&s.app.state, &connection, &mapping, &write_fence)
            .await
            .expect("mto after remap");
    assert_eq!(
        mto_after_remap,
        StockOutcome::Ignored("catalog_fence_stale")
    );
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await,
        avail_before
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn overlapping_unstarted_inbound_reclaims_preserve_budget_in_both_orderings_at_max_attempts_one(
    pool: PgPool,
) {
    use chrono::DateTime;
    use chrono::Utc;
    use marketplace_service::connectors::provider::ResolvedStock;

    let mut settings = test_settings();
    settings.max_attempts = 1;
    let lease_secs = i64::try_from(settings.lease.as_secs()).expect("lease secs");
    let timeout_secs = i64::try_from(settings.provider_timeout.as_secs()).expect("timeout secs");
    let s = shop_with_settings(pool, settings).await;

    // Seed two events: head (pauses inside resolve_inventory so worker 1 holds
    // a batch lease over both head and tail), and tail (never started by worker 1).
    for (idx, eid) in ["evt-overlap-head", "evt-overlap-tail"]
        .into_iter()
        .enumerate()
    {
        webhook(
            &s.app,
            SHOP,
            eid,
            "inventory_levels/update",
            &json!({ "type": "inventory_changed", "item_id": format!("inv-ov-{idx}") }),
        )
        .await;
        s.app.clock.advance_seconds(1);
    }
    {
        let mut results = s
            .store
            .inventory_results
            .lock()
            .expect("inventory results lock");
        results.push_back(Ok(Some(ResolvedStock {
            provider_product_id: "prod-1".to_string(),
            provider_variant_id: "var-1".to_string(),
            available: Some(4),
            made_to_order: false,
        })));
    }

    // Ordering 1 (B reclaims expired unstarted tail and yields BEFORE A releases):
    // Worker 1 claims [head, tail] (claim_gen = 1, tail.attempts = 1,
    // unstarted_claim_attempts = 1) and pauses inside head.
    let gate1 = s.store.open_inventory_gate();
    let state1 = s.app.state.clone();
    let worker1 = tokio::spawn(async move { worker::drive_inbound(&state1, 10).await });
    gate1.entered.notified().await;

    // Advance past worker 1's lease so worker 2 reclaims unstarted tail:
    // claim_gen advances 1 -> 2 while reusing the single pre-charged unstarted attempt (1).
    s.app.clock.advance_seconds(lease_secs + 1);
    let (tail_gen_b, tail_attempts_b): (i64, i32) = sqlx::query_as(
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
             lease_until = $1 \
         WHERE provider_event_id = 'evt-overlap-tail' \
         RETURNING claim_generation, attempts",
    )
    .bind(s.app.clock.now() + chrono::Duration::seconds(lease_secs))
    .bind(s.app.clock.now())
    .fetch_one(&s.app.pool)
    .await
    .expect("worker 2 reclaims unstarted tail");
    assert_eq!((tail_gen_b, tail_attempts_b), (2, 1));

    // Worker 2 yields unstarted FIRST (refunds attempt 1 -> 0 under gen=2, att=1).
    let cleared_b = sqlx::query(
        "UPDATE connector_inbound_events \
         SET attempts = GREATEST(attempts - 1, 0), unstarted_claim_attempts = NULL, \
             lease_until = NULL \
         WHERE provider_event_id = 'evt-overlap-tail' \
           AND state = 'pending' AND claim_generation = $1 \
           AND attempts = $2 AND unstarted_claim_attempts = $2",
    )
    .bind(tail_gen_b)
    .bind(tail_attempts_b)
    .execute(&s.app.pool)
    .await
    .expect("worker 2 releases unstarted")
    .rows_affected();
    assert_eq!(cleared_b, 1);

    // Now Worker 1 wakes up, hits pre-processing lease guard on tail, and runs
    // release_unstarted(claim_gen = 1, attempts = 1) -> no-op, attempts stays 0!
    gate1.release.notify_one();
    worker1.await.expect("worker 1 join").expect("worker 1 ok");

    let tail_after_order1: (String, i32, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT state, attempts, lease_until FROM connector_inbound_events \
         WHERE provider_event_id = 'evt-overlap-tail'",
    )
    .fetch_one(&s.app.pool)
    .await
    .expect("tail after order 1");
    assert_eq!(
        tail_after_order1,
        ("pending".to_string(), 0, None),
        "ordering 1 (B yields then A yields) must leave attempts == 0 at max_attempts = 1"
    );

    // Ordering 2 (A yields after B reclaims, BEFORE B yields):
    webhook(
        &s.app,
        SHOP,
        "evt-overlap-head2",
        "inventory_levels/update",
        &json!({ "type": "inventory_changed", "item_id": "inv-ov-head2" }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events SET next_attempt_at = $1 \
         WHERE provider_event_id = 'evt-overlap-head2'",
    )
    .bind(s.app.clock.now() - chrono::Duration::seconds(lease_secs * 4))
    .execute(&s.app.pool)
    .await
    .expect("order head2 before tail");
    {
        let mut results = s
            .store
            .inventory_results
            .lock()
            .expect("inventory results lock");
        results.push_back(Ok(Some(ResolvedStock {
            provider_product_id: "prod-1".to_string(),
            provider_variant_id: "var-1".to_string(),
            available: Some(6),
            made_to_order: false,
        })));
    }
    let gate3 = s.store.open_inventory_gate();
    let state3 = s.app.state.clone();
    let worker3 = tokio::spawn(async move { worker::drive_inbound(&state3, 10).await });
    gate3.entered.notified().await;

    s.app.clock.advance_seconds(lease_secs + 1);
    let (tail_gen_d, tail_attempts_d): (i64, i32) = sqlx::query_as(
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
             lease_until = $1 \
         WHERE provider_event_id = 'evt-overlap-tail' \
         RETURNING claim_generation, attempts",
    )
    .bind(s.app.clock.now() + chrono::Duration::seconds(lease_secs))
    .bind(s.app.clock.now())
    .fetch_one(&s.app.pool)
    .await
    .expect("worker 4 reclaims tail");
    assert_eq!((tail_gen_d, tail_attempts_d), (4, 1));

    // Worker 3 releases FIRST (stale gen 3 -> no-op, does not touch worker 4's lease!).
    gate3.release.notify_one();
    worker3.await.expect("worker 3 join").expect("worker 3 ok");

    // Worker 4's lease is STILL intact, then Worker 4 yields unstarted (gen 4 -> refunds 1 -> 0).
    let cleared_d = sqlx::query(
        "UPDATE connector_inbound_events \
         SET attempts = GREATEST(attempts - 1, 0), unstarted_claim_attempts = NULL, \
             lease_until = NULL \
         WHERE provider_event_id = 'evt-overlap-tail' \
           AND state = 'pending' AND claim_generation = $1 \
           AND attempts = $2 AND unstarted_claim_attempts = $2",
    )
    .bind(tail_gen_d)
    .bind(tail_attempts_d)
    .execute(&s.app.pool)
    .await
    .expect("worker 4 yields unstarted")
    .rows_affected();
    assert_eq!(cleared_d, 1);

    // Finally, tail still has full budget (attempts == 0 at max_attempts = 1) and applies cleanly!
    s.app.clock.advance_seconds(timeout_secs);
    {
        let mut results = s
            .store
            .inventory_results
            .lock()
            .expect("inventory results lock");
        results.push_back(Ok(Some(ResolvedStock {
            provider_product_id: "prod-1".to_string(),
            provider_variant_id: "var-1".to_string(),
            available: Some(7),
            made_to_order: false,
        })));
    }
    let finished = worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("final drive");
    assert_eq!(finished, 1);
    assert_eq!(inbound(&s.app, "evt-overlap-tail").await.0, "applied");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 7);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0114_allows_unfenced_adjust_and_partial_unmap_while_blocking_unfenced_tracking(
    pool: PgPool,
) {
    use axum::body::Bytes;
    use marketplace_service::auth::{Actor, AuthSession, INVENTORY_SERVICE_SCOPE};
    use sha2::{Digest, Sha256};

    let s = shop(pool).await;
    let agg = marketplace_domain::ids::listing_aggregate_id(&s.seller.pubky, "boots_01");
    let (_, _, rev_before) = listing_available(&s.app, &s.seller.pubky).await;

    // 1. Generic unfenced adjustment without rate-limit/external_ref/GUC
    //    succeeds after removing the false-positive `inventory_adjustment_results`
    //    trigger in migration 0114 (see also
    //    `migration_0114_allows_real_two_tx_variant_asserted_seller_api_adjust_on_mapped_listing`
    //    below for the exact two-transaction variant-asserted seller API path).
    let unfenced_req = json!({
        "schema_version": 1,
        "kind": "inventory.adjust",
        "aggregate_id": agg,
        "listing_id": "boots_01",
        "expected_revision": rev_before,
        "delta": 2,
        "idempotency_key": Uuid::new_v4(),
    });
    let sess = AuthSession {
        actor: Actor(s.seller.pubky.clone()),
        capabilities: format!("{INVENTORY_SERVICE_SCOPE}:rw"),
        token_hash: Sha256::digest(format!("pre0114-api|{}", s.seller.pubky).as_bytes()).to_vec(),
    };
    let resp = marketplace_service::inventory::adjust_inventory_for(
        &s.app.state,
        &sess,
        Ok(Bytes::from(
            serde_json::to_vec(&unfenced_req).expect("json"),
        )),
        false,
    )
    .await;
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "migration 0114 must not block inventory_adjustment_results inserts"
    );

    // 2. Probe 2B: Multi-variant listing (`small`, `large`) where BOTH are
    //    mapped and `made_to_order = true`. A pre-0114 `marketplace-service`
    //    unmaps ONLY `small` (leaving `large` mapped) and runs old
    //    `end_unlinked_made_to_order` SQL without setting the 0114 GUC:
    //    `small` MUST succeed, while unfenced updates on still-mapped `large`
    //    (or flipping `small` back to `made_to_order = true`) MUST be refused!
    let mut reg_mv = common::register_command(&s.seller.pubky, 10);
    reg_mv["command_id"] = json!("00000000-0000-4000-8000-000000009744");
    reg_mv["aggregate_id"] = json!(format!("listing:{}_shirt_mv", s.seller.pubky));
    reg_mv["payload"]["listing_id"] = json!("shirt_mv");
    reg_mv["payload"]["variants"] = json!([
        { "id": "small", "quantity": 5 },
        { "id": "large", "quantity": 5 }
    ]);
    let (status, body) = common::execute(&s.app, &s.seller.token, &reg_mv).await;
    assert_eq!(status, StatusCode::OK, "register multi-variant: {body}");
    let mv_agg = marketplace_domain::ids::listing_aggregate_id(&s.seller.pubky, "shirt_mv");

    let (m_status, m_body) = common::send(
        s.app.router.clone(),
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [
                {
                    "listing_id": "shirt_mv",
                    "variant_id": "small",
                    "provider_product_id": "prod-mv",
                    "provider_variant_id": "var-s"
                },
                {
                    "listing_id": "shirt_mv",
                    "variant_id": "large",
                    "provider_product_id": "prod-mv",
                    "provider_variant_id": "var-l"
                }
            ]
        }),
    )
    .await;
    assert_eq!(m_status, StatusCode::OK, "map both variants: {m_body}");

    // Unfenced direct `set_stock_tracking` on a mapped variant is refused by 0114;
    // webhook-fenced `apply_made_to_order_for_webhook` succeeds cleanly.
    assert!(
        marketplace_service::inventory::set_stock_tracking(
            &s.app.pool,
            &s.seller.pubky,
            "shirt_mv",
            Some("small"),
            marketplace_service::inventory::StockTracking::MadeToOrder,
            None,
            s.app.clock.now(),
        )
        .await
        .is_err(),
        "unfenced set_stock_tracking on mapped variant must be refused by 0114"
    );
    let conn_row = marketplace_service::connectors::store::get(&s.app.pool, s.connection)
        .await
        .expect("get conn")
        .expect("conn row");
    for (pvid, _vid) in [("var-s", "small"), ("var-l", "large")] {
        let live_map = marketplace_service::connectors::store::live_mapping_for_provider_variant(
            &s.app.pool,
            s.connection,
            "prod-mv",
            pvid,
        )
        .await
        .expect("load live map")
        .expect("mapped variant");
        let outcome = marketplace_service::connectors::stock::apply_made_to_order_for_webhook(
            &s.app.state,
            &conn_row,
            &live_map,
        )
        .await
        .expect("webhook made_to_order");
        assert_eq!(
            outcome,
            marketplace_service::connectors::stock::StockOutcome::Switched {
                made_to_order: true
            }
        );
    }

    // Unmap `small` directly via pre-0114-style SQL (leaving `large` mapped)
    // and run pre-0114 `end_unlinked_made_to_order` SQL without the 0114 GUC.
    sqlx::query(
        "DELETE FROM connector_variant_map \
         WHERE connection_id = $1 AND listing_id = 'shirt_mv' AND variant_id = 'small'",
    )
    .bind(s.connection)
    .execute(&s.app.pool)
    .await
    .expect("unmap small");
    sqlx::query(
        "UPDATE listing_variant_inventory SET made_to_order = false, available_quantity = 0 \
         WHERE listing_aggregate_id = $1 AND variant_id = 'small'",
    )
    .bind(&mv_agg)
    .execute(&s.app.pool)
    .await
    .expect("pre-0114 partial-variant end_unlinked_made_to_order on unmapped small must succeed");

    // Unfenced pre-0114 `set_stock_tracking` on still-mapped `large` (or
    // enabling `made_to_order = true` on `small`) MUST still be refused!
    let bad_large = sqlx::query(
        "UPDATE listing_variant_inventory SET made_to_order = false, available_quantity = 5 \
         WHERE listing_aggregate_id = $1 AND variant_id = 'large'",
    )
    .bind(&mv_agg)
    .execute(&s.app.pool)
    .await;
    assert!(
        bad_large.is_err(),
        "0114 trigger must refuse unfenced pre-0114 tracking switch on still-mapped variant"
    );
    let bad_enable = sqlx::query(
        "UPDATE listing_variant_inventory SET made_to_order = true, available_quantity = 0 \
         WHERE listing_aggregate_id = $1 AND variant_id = 'small'",
    )
    .bind(&mv_agg)
    .execute(&s.app.pool)
    .await;
    assert!(
        bad_enable.is_err(),
        "0114 trigger must refuse unfenced pre-0114 enabling of made_to_order"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0114_allows_real_two_tx_variant_asserted_seller_api_adjust_on_mapped_listing(
    pool: PgPool,
) {
    // Exercises the EXACT two-transaction variant-asserted `POST /v1/inventory/adjust`
    // path (`inventory.rs:878-924`, `enforce_rate_limit = true`, `variant: Some(...)`
    // on a single-variant `!keyed_hint` mapped listing with live homeserver lookup).
    let (app, homeserver) = common::test_app_with_homeserver(pool.clone()).await;
    let seller = new_actor(&app).await;
    let (reg_status, reg_body) = common::execute(
        &app,
        &seller.token,
        &common::register_command(&seller.pubky, 5),
    )
    .await;
    assert_eq!(reg_status, StatusCode::OK, "register boots_01: {reg_body}");

    // Connect a live store and map `boots_01` in `connector_variant_map`.
    let conn_id = Uuid::new_v4();
    let now = app.clock.now();
    sqlx::query(
        "INSERT INTO connector_connections \
         (id, seller_pubky, provider, shop, status, connected_at, created_at, updated_at) \
         VALUES ($1, $2, 'shopify', 'two-tx-0114.myshopify.com', 'connected', $3, $3, $3)",
    )
    .bind(conn_id)
    .bind(&seller.pubky)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed connection");
    sqlx::query(
        "INSERT INTO connector_variant_map \
         (id, connection_id, listing_id, variant_id, provider_product_id, \
          provider_variant_id, created_at, updated_at) \
         VALUES ($1, $2, 'boots_01', '', 'prod-1', 'var-1', $3, $3)",
    )
    .bind(Uuid::new_v4())
    .bind(conn_id)
    .bind(now)
    .execute(&pool)
    .await
    .expect("map boots_01");

    // Seed the seller's listing record with one sole enabled variant on the mock homeserver.
    homeserver.put_record(
        &seller.pubky,
        "boots_01",
        json!({
            "schemaVersion": 1,
            "recordType": "listing",
            "ownerPubky": seller.pubky,
            "listingId": "boots_01",
            "revision": 1,
            "title": "Boots",
            "media": [{"id": "m1", "contentHash": "a".repeat(64)}],
            "variants": [
                {"id": "v1", "sku": "SKU-1", "quantity": 5, "enabled": true}
            ],
            "sale": {
                "format": "fixed_price",
                "unitPrice": {"amountMinor": 12500, "currency": "USD", "exponent": 2}
            },
            "shippingOptions": [{"pricing": "free"}]
        }),
    );

    let agg = marketplace_domain::ids::listing_aggregate_id(&seller.pubky, "boots_01");
    let (_, _, rev_before) = listing_available(&app, &seller.pubky).await;
    let body = json!({
        "schema_version": 1,
        "kind": "inventory.adjust",
        "aggregate_id": agg,
        "listing_id": "boots_01",
        "expected_revision": rev_before,
        "delta": 3,
        "idempotency_key": Uuid::new_v4(),
        "variant": { "id": "v1", "sku": "SKU-1" }
    });
    let (status, resp) = common::send(
        app.router.clone(),
        "POST",
        "/v1/inventory/adjust",
        Some(&seller.token),
        &body,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "two-tx variant-asserted POST /v1/inventory/adjust must succeed on mapped listing: {resp}"
    );
    assert_eq!(resp["result"]["stock"]["available"], json!(8));
    assert_eq!(listing_available(&app, &seller.pubky).await.0, 8);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_made_to_order_and_stock_level_webhooks_cannot_write_after_mapping_unlinked_and_0114_blocks_unmapped_webhook_authority(
    pool: PgPool,
) {
    use marketplace_service::connectors::stock::{
        apply_made_to_order, apply_made_to_order_for_webhook, apply_stock_level,
        apply_stock_level_for_webhook, StockOutcome,
    };
    use marketplace_service::connectors::store;

    let s = shop(pool).await;
    let conn_row = store::get(&s.app.pool, s.connection)
        .await
        .expect("get conn")
        .expect("conn exists");
    let agg = marketplace_domain::ids::listing_aggregate_id(&s.seller.pubky, "boots_01");

    // 1. Load live mapping before unlink, then switch listing to made_to_order
    //    via the live webhook path (verifying stock_epoch advances atomically).
    let old_live =
        store::live_mapping_for_provider_variant(&s.app.pool, s.connection, "prod-1", "var-1")
            .await
            .expect("load live")
            .expect("live mapping");
    let epoch_before: i64 =
        sqlx::query_scalar("SELECT stock_epoch FROM connector_variant_map WHERE id = $1")
            .bind(old_live.id)
            .fetch_one(&s.app.pool)
            .await
            .expect("epoch before");
    assert_eq!(
        apply_made_to_order_for_webhook(&s.app.state, &conn_row, &old_live)
            .await
            .expect("live made_to_order"),
        StockOutcome::Switched {
            made_to_order: true
        }
    );
    let epoch_after_mto: i64 =
        sqlx::query_scalar("SELECT stock_epoch FROM connector_variant_map WHERE id = $1")
            .bind(old_live.id)
            .fetch_one(&s.app.pool)
            .await
            .expect("epoch after mto");
    assert_eq!(epoch_after_mto, epoch_before + 1);

    // 2. Unlink `boots_01` via `replace_mappings` (runs `end_unlinked_made_to_order`,
    //    turning `made_to_order = false` and `available_quantity = 0`).
    let (u_st, u_bd) = common::send(
        s.app.router.clone(),
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({ "mappings": [] }),
    )
    .await;
    assert_eq!(u_st, StatusCode::OK, "unlink mappings: {u_bd}");
    let (mto_after_unlink, avail_after_unlink): (bool, i64) = sqlx::query_as(
        "SELECT made_to_order, available_quantity FROM listing_variant_inventory \
         WHERE listing_aggregate_id = $1 AND variant_id = ''",
    )
    .bind(&agg)
    .fetch_one(&s.app.pool)
    .await
    .expect("post unlink row");
    assert!(!mto_after_unlink);
    assert_eq!(avail_after_unlink, 0);

    // 3. Stale `MadeToOrder` webhook holding `old_live` / `old_live.mapping` MUST
    //    NOT re-enable `made_to_order` or make the unmapped listing orderable!
    assert_eq!(
        apply_made_to_order_for_webhook(&s.app.state, &conn_row, &old_live)
            .await
            .expect("stale webhook mto"),
        StockOutcome::Ignored("unmapped_variant")
    );
    assert_eq!(
        apply_made_to_order(&s.app.state, &conn_row, &old_live.mapping)
            .await
            .expect("stale mapping mto"),
        StockOutcome::Ignored("unmapped_variant")
    );
    // Stale `StockLevel` webhook holding `old_live` / `old_live.mapping` MUST NOT
    // overwrite stock on the unmapped listing either!
    assert_eq!(
        apply_stock_level_for_webhook(&s.app.state, &conn_row, &old_live, 42, Some("evt-stale-1"))
            .await
            .expect("stale webhook stock"),
        StockOutcome::Ignored("unmapped_variant")
    );
    assert_eq!(
        apply_stock_level(
            &s.app.state,
            &conn_row,
            &old_live.mapping,
            42,
            Some("evt-stale-2")
        )
        .await
        .expect("stale mapping stock"),
        StockOutcome::Ignored("unmapped_variant")
    );
    let (mto_still, avail_still): (bool, i64) = sqlx::query_as(
        "SELECT made_to_order, available_quantity FROM listing_variant_inventory \
         WHERE listing_aggregate_id = $1 AND variant_id = ''",
    )
    .bind(&agg)
    .fetch_one(&s.app.pool)
    .await
    .expect("still unlinked row");
    assert!(!mto_still);
    assert_eq!(avail_still, 0);

    // 4. Direct DB trigger check (0114): setting `marketplace.connector_tracking_authority`
    //    to `connector_webhook` or `connector_catalog_fenced` on an UNMAPPED listing
    //    MUST be refused by PostgreSQL!
    for auth in ["connector_webhook", "connector_catalog_fenced"] {
        let mut tx = s.app.pool.begin().await.expect("trigger tx");
        sqlx::query("SELECT set_config('marketplace.connector_tracking_authority', $1, true)")
            .bind(auth)
            .execute(&mut *tx)
            .await
            .expect("set guc");
        let err = sqlx::query(
            "UPDATE listing_variant_inventory SET made_to_order = true \
             WHERE listing_aggregate_id = $1 AND variant_id = ''",
        )
        .bind(&agg)
        .execute(&mut *tx)
        .await;
        assert!(
            err.is_err(),
            "0114 trigger must refuse `{auth}` authority on unmapped listing"
        );
        tx.rollback().await.expect("rollback trigger tx");
    }

    // 5. Re-map `boots_01` (new `connector_variant_map.id` UUID!): the stale
    //    `old_live` UUID is STILL rejected, while the fresh `new_live` mapping
    //    succeeds and advances `stock_epoch` (including on a `delta == 0` no-op!).
    let (rm_st, rm_bd) = common::send(
        s.app.router.clone(),
        "PUT",
        &format!("/v1/connectors/{}/mappings", s.connection),
        Some(&s.seller.token),
        &json!({
            "mappings": [{
                "listing_id": "boots_01",
                "variant_id": "",
                "provider_product_id": "prod-1",
                "provider_variant_id": "var-1"
            }]
        }),
    )
    .await;
    assert_eq!(rm_st, StatusCode::OK, "remap boots_01: {rm_bd}");
    assert_eq!(
        apply_stock_level_for_webhook(&s.app.state, &conn_row, &old_live, 99, Some("evt-old-uuid"))
            .await
            .expect("old uuid rejected"),
        StockOutcome::Ignored("unmapped_variant")
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 0);

    let new_live =
        store::live_mapping_for_provider_variant(&s.app.pool, s.connection, "prod-1", "var-1")
            .await
            .expect("load new live")
            .expect("new live mapping");
    assert_ne!(new_live.id, old_live.id);
    assert_eq!(
        apply_stock_level_for_webhook(&s.app.state, &conn_row, &new_live, 12, Some("evt-new-12"))
            .await
            .expect("new live stock 12"),
        StockOutcome::Applied { delta: 12 }
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 12);
    let epoch_1: i64 =
        sqlx::query_scalar("SELECT stock_epoch FROM connector_variant_map WHERE id = $1")
            .bind(new_live.id)
            .fetch_one(&s.app.pool)
            .await
            .expect("epoch 1");
    assert_eq!(epoch_1, 1);

    // Even a `delta == 0` no-op webhook atomically bumps `stock_epoch` to fence
    // concurrent catalog walks while returning `Unchanged`.
    assert_eq!(
        apply_stock_level_for_webhook(&s.app.state, &conn_row, &new_live, 12, Some("evt-noop-12"))
            .await
            .expect("noop stock 12"),
        StockOutcome::Unchanged
    );
    let epoch_2: i64 =
        sqlx::query_scalar("SELECT stock_epoch FROM connector_variant_map WHERE id = $1")
            .bind(new_live.id)
            .fetch_one(&s.app.pool)
            .await
            .expect("epoch 2");
    assert_eq!(epoch_2, 2);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn live_error_connection_applies_stock_level_and_made_to_order_webhooks_and_advances_stock_epoch(
    pool: PgPool,
) {
    let s = shop(pool).await;

    let mapping_id: Uuid = sqlx::query_scalar(
        "SELECT id FROM connector_variant_map \
         WHERE connection_id = $1 AND provider_product_id = 'prod-1' AND provider_variant_id = 'var-1'",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("load mapping id");

    // Put the live connection into `'error'` (still live per `ConnectionRow::is_live()`).
    sqlx::query("UPDATE connector_connections SET status = 'error' WHERE id = $1")
        .bind(s.connection)
        .execute(&s.app.pool)
        .await
        .expect("mark connection error");

    // 1. StockLevel webhook on `'error'` connection mutates inventory and bumps `stock_epoch`.
    webhook(
        &s.app,
        SHOP,
        "evt-err-stock-7",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 7 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive stock webhook");
    let (st1, out1) = inbound(&s.app, "evt-err-stock-7").await;
    assert_eq!(st1, "applied", "error-connection stock webhook must apply");
    assert!(
        out1.as_deref() != Some("unmapped_variant"),
        "error-connection stock webhook must not settle as unmapped_variant: {out1:?}"
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 7);
    let epoch_1: i64 =
        sqlx::query_scalar("SELECT stock_epoch FROM connector_variant_map WHERE id = $1")
            .bind(mapping_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("epoch 1");
    assert_eq!(epoch_1, 1);

    // 2. MadeToOrder webhook on `'error'` connection switches tracking and bumps `stock_epoch`.
    webhook(
        &s.app,
        SHOP,
        "evt-err-mto",
        "inventory_items/update",
        &json!({ "type": "made_to_order", "product": "prod-1", "variant": "var-1" }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive made_to_order webhook");
    let (st2, out2) = inbound(&s.app, "evt-err-mto").await;
    assert_eq!(
        st2, "applied",
        "error-connection made_to_order webhook must apply"
    );
    assert!(
        out2.as_deref() != Some("unmapped_variant"),
        "error-connection made_to_order webhook must not settle as unmapped_variant: {out2:?}"
    );
    assert_eq!(stock_flags(&s).await, (0, 1, "available".to_string(), true));
    let epoch_2: i64 =
        sqlx::query_scalar("SELECT stock_epoch FROM connector_variant_map WHERE id = $1")
            .bind(mapping_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("epoch 2");
    assert_eq!(epoch_2, 2);

    // 3. Returning to counted stock via StockLevel webhook on `'error'` connection also succeeds
    //    and advances `stock_epoch` cleanly.
    webhook(
        &s.app,
        SHOP,
        "evt-err-stock-5",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 5 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive counted stock webhook");
    let (st3, _out3) = inbound(&s.app, "evt-err-stock-5").await;
    assert_eq!(st3, "applied");
    assert_eq!(
        stock_flags(&s).await,
        (5, 6, "available".to_string(), false)
    );
    let epoch_3: i64 =
        sqlx::query_scalar("SELECT stock_epoch FROM connector_variant_map WHERE id = $1")
            .bind(mapping_id)
            .fetch_one(&s.app.pool)
            .await
            .expect("epoch 3");
    assert_eq!(epoch_3, 3);

    // 4. Migration 0114 STILL refuses unfenced direct stock-tracking changes on the `'error'`
    //    mapped listing, while catalog polling does NOT poll `'error'` connections.
    let aggregate_id: String = sqlx::query_scalar(
        "SELECT aggregate_id FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("load aggregate_id");
    let unfenced_err = sqlx::query(
        "UPDATE listing_variant_inventory SET made_to_order = true \
         WHERE listing_aggregate_id = $1 AND variant_id = ''",
    )
    .bind(&aggregate_id)
    .execute(&s.app.pool)
    .await
    .expect_err("0114 must still protect error-mapped listing against unfenced writes");
    let db_err = unfenced_err
        .as_database_error()
        .expect("database error from 0114 trigger");
    assert_eq!(db_err.code().as_deref(), Some("P0001"));
    assert!(
        db_err.message().contains("connector"),
        "expected 0114 connector authority error, got: {}",
        db_err.message()
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn delayed_absolute_stock_webhook_retry_cannot_overwrite_newer_applied_stock_level(
    pool: PgPool,
) {
    let s = shop(pool).await;

    // Seed initial stock = 5 so `evt-new-0` performs a real non-zero delta (-5).
    webhook(
        &s.app,
        SHOP,
        "evt-init-5",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 5 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive init stock 5");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 5);

    // 1. Receive older absolute-stock webhook `evt-old-8` (available = 8) at T1,
    //    and simulate it having been deferred for retry (`next_attempt_at` in
    //    the future after losing an expected-revision race).
    s.app.clock.advance_seconds(5);
    let t1 = s.app.clock.now();
    webhook(
        &s.app,
        SHOP,
        "evt-old-8",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 8 }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events \
         SET attempts = 1, next_attempt_at = $1, outcome = 'revision_conflict' \
         WHERE provider_event_id = 'evt-old-8'",
    )
    .bind(t1 + chrono::Duration::seconds(30))
    .execute(&s.app.pool)
    .await
    .expect("defer evt-old-8 as retry");

    // 2. Newer absolute-stock webhook `evt-new-0` (available = 0) arrives at
    //    T2 = T1 + 5s and applies BEFORE `evt-old-8` becomes due, selling out
    //    the listing!
    s.app.clock.advance_seconds(5);
    webhook(
        &s.app,
        SHOP,
        "evt-new-0",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 0 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive newer stock 0");
    assert_eq!(inbound(&s.app, "evt-new-0").await.0, "applied");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 0);

    // 3. Advance clock past `evt-old-8`'s retry deadline (T1 + 35s) and drive
    //    inbound again: `evt-old-8` MUST settle as ignored
    //    (`superseded_stock_webhook`), leaving available stock at `0`!
    s.app.clock.advance_seconds(30);
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive delayed retry evt-old-8");
    assert_eq!(
        inbound(&s.app, "evt-old-8").await,
        (
            "ignored".to_string(),
            Some("superseded_stock_webhook".to_string())
        )
    );
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        0,
        "delayed retry of older absolute-stock webhook must NEVER overwrite newer stock 0 back to 8"
    );

    // 4. Also verify a delayed `MadeToOrder` webhook retry from earlier than
    //    `evt-new-0` cannot flip the listing to `made_to_order = true` either!
    webhook(
        &s.app,
        SHOP,
        "evt-old-mto",
        "inventory_items/update",
        &json!({ "type": "made_to_order", "product": "prod-1", "variant": "var-1" }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events \
         SET received_at = $1, \
             arrival_seq = (SELECT arrival_seq - 1 FROM connector_inbound_events \
                            WHERE provider_event_id = 'evt-new-0') \
         WHERE provider_event_id = 'evt-old-mto'",
    )
    .bind(t1)
    .execute(&s.app.pool)
    .await
    .expect("backdate evt-old-mto received_at and arrival_seq before evt-new-0");
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive delayed made_to_order retry");
    assert_eq!(
        inbound(&s.app, "evt-old-mto").await,
        (
            "ignored".to_string(),
            Some("superseded_stock_webhook".to_string())
        )
    );
    assert!(!stock_flags(&s).await.3);

    // 5. A genuinely NEWER webhook (`received_at > evt-new-0`) still applies cleanly!
    s.app.clock.advance_seconds(5);
    webhook(
        &s.app,
        SHOP,
        "evt-newest-4",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 4 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive newest stock 4");
    assert_eq!(inbound(&s.app, "evt-newest-4").await.0, "applied");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 4);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn rejected_webhook_inventory_adjustment_does_not_commit_watermark_or_stock_epoch(
    pool: PgPool,
) {
    use axum::body::Bytes;
    use marketplace_service::auth::{Actor, AuthSession, INVENTORY_SERVICE_SCOPE};
    use marketplace_service::inventory::{
        adjust_inventory_for_fenced, ConnectorStockFence, WebhookStockFence,
    };
    use sha2::{Digest, Sha256};

    let s = shop(pool).await;
    // Seed initial stock = 5 so we have known positive stock and server_revision.
    webhook(
        &s.app,
        SHOP,
        "evt-seed-rej-5",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 5 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("seed stock 5");
    // Reset `stock_epoch` and watermark to clean baseline (0, NULL, NULL).
    let mapping_id: Uuid = sqlx::query_scalar(
        "UPDATE connector_variant_map \
         SET stock_epoch = 0, last_webhook_received_at = NULL, last_webhook_arrival_seq = NULL \
         WHERE connection_id = $1 AND provider_product_id = 'prod-1' AND provider_variant_id = 'var-1' \
         RETURNING id",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("reset mapping watermark");

    let (_, _, live_rev) = listing_available(&s.app, &s.seller.pubky).await;
    let agg = marketplace_domain::ids::listing_aggregate_id(&s.seller.pubky, "boots_01");
    let session = AuthSession {
        actor: Actor(s.seller.pubky.clone()),
        capabilities: format!("{INVENTORY_SERVICE_SCOPE}:rw"),
        token_hash: Sha256::digest(format!("rej-wm|{}", s.seller.pubky).as_bytes()).to_vec(),
    };
    let t1 = s.app.clock.now();
    let t2 = t1 + chrono::Duration::seconds(10);

    let read_watermark = |pool: &PgPool| {
        let pool = pool.clone();
        async move {
            sqlx::query_as::<_, (i64, Option<chrono::DateTime<chrono::Utc>>, Option<i64>)>(
                "SELECT stock_epoch, last_webhook_received_at, last_webhook_arrival_seq \
                 FROM connector_variant_map WHERE id = $1",
            )
            .bind(mapping_id)
            .fetch_one(&pool)
            .await
            .expect("read mapping watermark")
        }
    };

    // 1. REAL `revision_conflict` through `adjust_inventory_for_fenced` (with
    //    `event_order = (t2, 200)`): MUST NOT commit `stock_epoch + 1` or watermark!
    let stale_rev_body = Bytes::from(
        serde_json::to_vec(&json!({
            "schema_version": 1,
            "kind": "inventory.adjust",
            "idempotency_key": Uuid::new_v4(),
            "aggregate_id": agg,
            "listing_id": "boots_01",
            "expected_revision": live_rev - 1,
            "delta": 3
        }))
        .expect("serialize"),
    );
    let fence_t2 = ConnectorStockFence::Webhook(WebhookStockFence {
        connection_id: s.connection,
        mapping_id: Some(mapping_id),
        listing_id: "boots_01".to_string(),
        variant_id: String::new(),
        provider_product_id: "prod-1".to_string(),
        provider_variant_id: "var-1".to_string(),
        event_order: Some((t2, 200)),
    });
    let resp_rev = adjust_inventory_for_fenced(
        &s.app.state,
        &session,
        Ok(stale_rev_body),
        false,
        Some(fence_t2.clone()),
    )
    .await;
    assert_eq!(resp_rev.status(), StatusCode::CONFLICT);
    assert_eq!(
        read_watermark(&s.app.pool).await,
        (0, None, None),
        "revision_conflict rejection MUST NOT commit stock_epoch or webhook watermark"
    );

    // 2. REAL `negative_stock` rejection (`delta = -999`): MUST NOT commit watermark either!
    let neg_body = Bytes::from(
        serde_json::to_vec(&json!({
            "schema_version": 1,
            "kind": "inventory.adjust",
            "idempotency_key": Uuid::new_v4(),
            "aggregate_id": agg,
            "listing_id": "boots_01",
            "expected_revision": live_rev,
            "delta": -999
        }))
        .expect("serialize"),
    );
    let resp_neg =
        adjust_inventory_for_fenced(&s.app.state, &session, Ok(neg_body), false, Some(fence_t2))
            .await;
    assert_eq!(resp_neg.status(), StatusCode::CONFLICT);
    assert_eq!(
        read_watermark(&s.app.pool).await,
        (0, None, None),
        "negative_stock rejection MUST NOT commit stock_epoch or webhook watermark"
    );

    // 3. Earlier valid webhook (`(t1, 100) < (t2, 200)`) with matching revision
    //    MUST STILL APPLY CLEANLY and commit watermark `(t1, 100)` + `stock_epoch = 1`!
    let valid_body = Bytes::from(
        serde_json::to_vec(&json!({
            "schema_version": 1,
            "kind": "inventory.adjust",
            "idempotency_key": Uuid::new_v4(),
            "aggregate_id": agg,
            "listing_id": "boots_01",
            "expected_revision": live_rev,
            "delta": 2
        }))
        .expect("serialize"),
    );
    let fence_t1 = ConnectorStockFence::Webhook(WebhookStockFence {
        connection_id: s.connection,
        mapping_id: Some(mapping_id),
        listing_id: "boots_01".to_string(),
        variant_id: String::new(),
        provider_product_id: "prod-1".to_string(),
        provider_variant_id: "var-1".to_string(),
        event_order: Some((t1, 100)),
    });
    let resp_ok = adjust_inventory_for_fenced(
        &s.app.state,
        &session,
        Ok(valid_body),
        false,
        Some(fence_t1),
    )
    .await;
    assert_eq!(
        resp_ok.status(),
        StatusCode::OK,
        "valid earlier webhook must still apply after rejected newer adjustment"
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 7);
    let (epoch_after, wm_at, wm_seq) = read_watermark(&s.app.pool).await;
    assert_eq!(epoch_after, 1);
    assert_eq!(
        wm_at.map(|ts| ts.timestamp_micros()),
        Some(t1.timestamp_micros())
    );
    assert_eq!(wm_seq, Some(100));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn pre_0114_legacy_stock_webhook_retry_is_retired_and_requests_catalog_refresh_without_overwriting_newer_stock(
    pool: PgPool,
) {
    let s = shop(pool).await;

    // Simulate pre-0114 durable state right after migration 0114:
    //  - Newer webhook B (`available = 0`, `received_at = T2`) ALREADY applied
    //    before watermarks existed, so `boots_01.available_quantity == 0` and
    //    `connector_variant_map.last_webhook_received_at IS NULL`.
    //  - Older webhook A (`available = 8`, `received_at = T1 < T2`) was deferred
    //    before 0114, so it has `arrival_seq IS NULL`.
    //  - `stock_refresh_requested_at` is currently NULL.
    let t1 = s.app.clock.now();
    webhook(
        &s.app,
        SHOP,
        "evt-pre0114-old-8",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 8 }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events \
         SET arrival_seq = NULL, attempts = 1, next_attempt_at = $1, outcome = 'revision_conflict' \
         WHERE provider_event_id = 'evt-pre0114-old-8'",
    )
    .bind(t1 + chrono::Duration::seconds(30))
    .execute(&s.app.pool)
    .await
    .expect("simulate pre-0114 deferred retry");

    s.app.clock.advance_seconds(5);
    webhook(
        &s.app,
        SHOP,
        "evt-pre0114-new-0",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 0 }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events \
         SET arrival_seq = NULL, state = 'applied', outcome = 'delta -5', processed_at = $1 \
         WHERE provider_event_id = 'evt-pre0114-new-0'",
    )
    .bind(s.app.clock.now())
    .execute(&s.app.pool)
    .await
    .expect("mark newer pre-0114 webhook B applied");
    // Ensure mapping has NULL watermarks and connection has NULL stock_refresh_requested_at.
    sqlx::query(
        "UPDATE connector_variant_map \
         SET last_webhook_received_at = NULL, last_webhook_arrival_seq = NULL \
         WHERE connection_id = $1",
    )
    .bind(s.connection)
    .execute(&s.app.pool)
    .await
    .expect("null mapping watermarks");
    sqlx::query("UPDATE connector_connections SET stock_refresh_requested_at = NULL WHERE id = $1")
        .bind(s.connection)
        .execute(&s.app.pool)
        .await
        .expect("clear stock_refresh_requested_at");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 0);

    // Advance past A's retry deadline and run `drive_inbound`:
    // A MUST be retired as `legacy_pre_watermark_stock_webhook`, leave stock at `0`,
    // and schedule a catalog refresh on the connection!
    s.app.clock.advance_seconds(30);
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive legacy retry A");
    assert_eq!(
        inbound(&s.app, "evt-pre0114-old-8").await,
        (
            "ignored".to_string(),
            Some("legacy_pre_watermark_stock_webhook".to_string())
        )
    );
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        0,
        "pre-0114 legacy retry must NEVER overwrite newer pre-upgrade stock 0 back to 8"
    );
    let refresh_req: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("read stock_refresh_requested_at");
    assert!(
        refresh_req.is_some(),
        "retiring a pre-0114 legacy stock webhook must schedule a catalog refresh"
    );

    // Part (b) Mixed-version defense-in-depth: even for a POST-0114 retry C
    // (`arrival_seq >= 1`, `available = 9`), if an un-drained pre-0114 worker
    // already applied a newer post-0114 stock webhook D (`available = 0`)
    // leaving `last_webhook_received_at IS NULL`, C is STILL rejected as
    // `superseded_stock_webhook`!
    s.app.clock.advance_seconds(5);
    let t3 = s.app.clock.now();
    webhook(
        &s.app,
        SHOP,
        "evt-mixed-old-9",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 9 }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events SET attempts = 1, next_attempt_at = $1 \
         WHERE provider_event_id = 'evt-mixed-old-9'",
    )
    .bind(t3 + chrono::Duration::seconds(30))
    .execute(&s.app.pool)
    .await
    .expect("defer mixed-version C");

    s.app.clock.advance_seconds(5);
    webhook(
        &s.app,
        SHOP,
        "evt-mixed-new-0",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 0 }),
    )
    .await;
    // Mark D as applied by an old pre-0114 worker (leaving `last_webhook_*` NULL).
    sqlx::query(
        "UPDATE connector_inbound_events SET state = 'applied', outcome = 'delta 0', processed_at = $1 \
         WHERE provider_event_id = 'evt-mixed-new-0'",
    )
    .bind(s.app.clock.now())
    .execute(&s.app.pool)
    .await
    .expect("mark D applied without watermark");

    s.app.clock.advance_seconds(30);
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive mixed-version retry C");
    assert_eq!(
        inbound(&s.app, "evt-mixed-old-9").await,
        (
            "ignored".to_string(),
            Some("superseded_stock_webhook".to_string())
        )
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn pre_0114_legacy_stock_webhook_on_error_connection_schedules_refresh_and_reconciles_on_recovery(
    pool: PgPool,
) {
    use marketplace_service::connectors::provider::CredentialSecret;
    use marketplace_service::connectors::{recipient, store};

    let s = shop(pool).await;
    // Set current Pubky stock to 8 and clear any pending refresh timestamp.
    webhook(
        &s.app,
        SHOP,
        "evt-err-seed-8",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 8 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("seed stock 8");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 8);
    sqlx::query("UPDATE connector_connections SET stock_refresh_requested_at = NULL WHERE id = $1")
        .bind(s.connection)
        .execute(&s.app.pool)
        .await
        .expect("clear stock_refresh_requested_at");

    // 1. Move the live connection into `error` (rejected store API credentials).
    let now = s.app.clock.now();
    store::mark_error(&s.app.pool, s.connection, "credentials_rejected", now)
        .await
        .expect("mark connection error");

    // 2. Insert a pending pre-0114 frozen stock webhook (`arrival_seq IS NULL`)
    //    carrying stock 0 while the connection is in `error`.
    s.app.clock.advance_seconds(5);
    webhook(
        &s.app,
        SHOP,
        "evt-err-pre0114-0",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 0 }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events SET arrival_seq = NULL \
         WHERE provider_event_id = 'evt-err-pre0114-0'",
    )
    .execute(&s.app.pool)
    .await
    .expect("simulate pre-0114 arrival_seq NULL");

    // 3. Drive inbound: the legacy pre-0114 event retires cleanly AND stamps
    //    `stock_refresh_requested_at` on the `error` connection so reconciliation
    //    is guaranteed rather than silently lost.
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive pre-0114 event on error connection");
    assert_eq!(
        inbound(&s.app, "evt-err-pre0114-0").await,
        (
            "ignored".to_string(),
            Some("legacy_pre_watermark_stock_webhook".to_string())
        )
    );
    let scheduled_at: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("read stock_refresh_requested_at on error connection");
    assert!(
        scheduled_at.is_some(),
        "retiring a pre-0114 legacy stock webhook on a live error connection MUST schedule reconciliation"
    );
    // While still in `error`, `stock_refresh_due` must not hammer rejected creds.
    assert!(store::stock_refresh_due(&s.app.pool, s.app.clock.now())
        .await
        .expect("due check while error")
        .is_empty());

    // 4. Merchant recovers the connection (`error` -> `connected`) via OAuth
    //    reconnect (`complete_connection`); `stock_refresh_requested_at` MUST
    //    survive recovery!
    s.app.clock.advance_seconds(10);
    let reconnect_now = s.app.clock.now();
    let state_hash = store::hash_state("reconnect-state-token");
    sqlx::query(
        "UPDATE connector_connections SET connect_state_hash = $2, state_expires_at = $3 \
         WHERE id = $1",
    )
    .bind(s.connection)
    .bind(&state_hash)
    .bind(reconnect_now + chrono::Duration::minutes(10))
    .execute(&s.app.pool)
    .await
    .expect("arm reconnect state");
    let pending = store::get(&s.app.pool, s.connection)
        .await
        .expect("load error connection")
        .expect("connection exists");
    let recovered = store::complete_connect(
        &s.app.pool,
        &test_keys(),
        reconnect_now,
        &pending,
        &CredentialSecret::new(
            serde_json::to_vec(&json!({
                "token": TEST_TOKEN,
                "webhook_secret": TEST_WEBHOOK_SECRET,
            }))
            .expect("blob"),
        ),
        &["read_products".to_string()],
        &[],
        &recipient::generate(),
    )
    .await
    .expect("complete_connect error -> connected");
    assert_eq!(recovered.status, "connected");
    let survived_at: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("read survived stock_refresh_requested_at");
    assert_eq!(
        survived_at, scheduled_at,
        "stock_refresh_requested_at must survive error -> connected recovery"
    );

    // 5. Next `refresh_requested_stock` tick immediately reconciles Pubky stock
    //    from 8 down to the authoritative provider stock 0 and clears the flag!
    s.store.set_catalog(vec![CatalogProduct {
        provider_product_id: "prod-1".to_string(),
        handle: Some("boots".to_string()),
        title: "Boots".to_string(),
        description: None,
        url: None,
        options: Vec::<CatalogOption>::new(),
        image_urls: vec![],
        categories: vec![],
        attributes: vec![],
        variants: vec![CatalogVariant {
            provider_variant_id: "var-1".to_string(),
            title: None,
            sku: None,
            option_values: vec![],
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(0),
            made_to_order: false,
            image_url: None,
        }],
    }]);
    worker::refresh_requested_stock(&s.app.state)
        .await
        .expect("refresh_requested_stock after recovery");
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        0,
        "recovered connection must immediately reconcile live provider stock to 0"
    );
    let cleared: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT stock_refresh_requested_at FROM connector_connections WHERE id = $1",
    )
    .bind(s.connection)
    .fetch_one(&s.app.pool)
    .await
    .expect("read cleared stock_refresh_requested_at");
    assert!(cleared.is_none());
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn delayed_frozen_stock_and_made_to_order_webhooks_cannot_overwrite_newer_catalog_stock(
    pool: PgPool,
) {
    let s = shop(pool).await;
    let catalog_product = |stock: Option<i64>, made_to_order: bool| {
        vec![CatalogProduct {
            provider_product_id: "prod-1".to_string(),
            handle: Some("boots".to_string()),
            title: "Boots".to_string(),
            description: None,
            url: None,
            options: Vec::<CatalogOption>::new(),
            image_urls: vec![],
            categories: vec![],
            attributes: vec![],
            variants: vec![CatalogVariant {
                provider_variant_id: "var-1".to_string(),
                title: None,
                sku: None,
                option_values: vec![],
                price: Price {
                    amount_minor: 1_000,
                    currency: "USD".to_string(),
                    exponent: 2,
                },
                stock,
                made_to_order,
                image_url: None,
            }],
        }]
    };

    // === Part A: Delayed StockLevel webhook (T1, stock 100) after newer changed catalog poll (T2, stock 5) ===
    let t1 = s.app.clock.now();
    webhook(
        &s.app,
        SHOP,
        "evt-delayed-stock-100",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 100 }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events SET attempts = 1, next_attempt_at = $1 \
         WHERE provider_event_id = 'evt-delayed-stock-100'",
    )
    .bind(t1 + chrono::Duration::seconds(60))
    .execute(&s.app.pool)
    .await
    .expect("defer webhook W1");

    // T2 > T1: catalog walk reads newer live stock 5 and applies it.
    s.app.clock.advance_seconds(10);
    s.store.set_catalog(catalog_product(Some(5), false));
    worker::poll_stock(&s.app.state)
        .await
        .expect("catalog poll sets stock 5");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 5);

    // T3 > T2: delayed W1 runs and MUST be rejected as superseded_stock_webhook.
    s.app.clock.advance_seconds(60);
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive delayed W1");
    assert_eq!(
        inbound(&s.app, "evt-delayed-stock-100").await,
        (
            "ignored".to_string(),
            Some("superseded_stock_webhook".to_string())
        )
    );
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        5,
        "delayed T1 stock webhook MUST NOT overwrite newer T2 catalog stock 5 back to 100"
    );

    // === Part B: Delayed StockLevel webhook (T4, stock 99) after newer UNCHANGED (delta == 0) catalog poll (T5, stock 5) ===
    s.app.clock.advance_seconds(10);
    let t4 = s.app.clock.now();
    webhook(
        &s.app,
        SHOP,
        "evt-delayed-after-unchanged-99",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 99 }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events SET attempts = 1, next_attempt_at = $1 \
         WHERE provider_event_id = 'evt-delayed-after-unchanged-99'",
    )
    .bind(t4 + chrono::Duration::seconds(60))
    .execute(&s.app.pool)
    .await
    .expect("defer webhook W2");

    // T5 > T4: catalog poll confirms stock is STILL 5 (delta == 0 -> Unchanged)
    // and MUST still stamp `last_catalog_observed_at = T5`!
    s.app.clock.advance_seconds(10);
    s.store.set_catalog(catalog_product(Some(5), false));
    worker::poll_stock(&s.app.state)
        .await
        .expect("catalog poll confirms unchanged stock 5");

    s.app.clock.advance_seconds(60);
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive delayed W2");
    assert_eq!(
        inbound(&s.app, "evt-delayed-after-unchanged-99").await,
        (
            "ignored".to_string(),
            Some("superseded_stock_webhook".to_string())
        )
    );
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        5,
        "delayed webhook from before an unchanged catalog confirmation MUST also be fenced"
    );

    // === Part C: Delayed MadeToOrder webhook (T7) after newer catalog poll (T8, tracked stock 5) ===
    s.app.clock.advance_seconds(10);
    let t7 = s.app.clock.now();
    webhook(
        &s.app,
        SHOP,
        "evt-delayed-mto",
        "products/update",
        &json!({ "type": "made_to_order", "product": "prod-1", "variant": "var-1" }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events SET attempts = 1, next_attempt_at = $1 \
         WHERE provider_event_id = 'evt-delayed-mto'",
    )
    .bind(t7 + chrono::Duration::seconds(60))
    .execute(&s.app.pool)
    .await
    .expect("defer webhook W3");

    s.app.clock.advance_seconds(10);
    s.store.set_catalog(catalog_product(Some(5), false));
    worker::poll_stock(&s.app.state)
        .await
        .expect("catalog poll confirms tracked stock 5");

    s.app.clock.advance_seconds(60);
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive delayed W3");
    assert_eq!(
        inbound(&s.app, "evt-delayed-mto").await,
        (
            "ignored".to_string(),
            Some("superseded_stock_webhook".to_string())
        )
    );
    let mto: bool = sqlx::query_scalar(
        "SELECT made_to_order FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("read made_to_order");
    assert!(
        !mto,
        "delayed made_to_order webhook MUST NOT re-enable unlimited sales after newer catalog poll"
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 5);

    // === Part D: Contrast: fresh webhook arriving AFTER the catalog poll STILL applies cleanly ===
    s.app.clock.advance_seconds(5);
    webhook(
        &s.app,
        SHOP,
        "evt-fresh-stock-12",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 12 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive fresh W4");
    assert_eq!(inbound(&s.app, "evt-fresh-stock-12").await.0, "applied");
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        12,
        "fresh webhook received after catalog poll MUST still apply cleanly"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn inflight_catalog_read_rebases_over_delayed_older_stock_and_mto_webhooks_and_yields_to_newer_webhook(
    pool: PgPool,
) {
    use marketplace_service::connectors::stock::{
        apply_made_to_order_fenced, apply_stock_level_fenced, CatalogStockWriteFence, StockOutcome,
    };
    use marketplace_service::connectors::store;
    use marketplace_service::inventory::CatalogStockFence;

    let s = shop(pool).await;
    let conn = store::get(&s.app.pool, s.connection)
        .await
        .expect("load conn")
        .expect("conn");
    let mapping = store::mapping_for_provider_variant(&s.app.pool, s.connection, "prod-1", "var-1")
        .await
        .expect("load mapping")
        .expect("mapping");

    // === Part A: In-flight counted catalog read (stock=0, seq=s2) vs delayed older StockLevel(100, seq=s1 < s2) ===
    webhook(
        &s.app,
        SHOP,
        "evt-race-older-stock-100",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 100 }),
    )
    .await;

    // T2 > T1: catalog snapshots (walk_generation, stock_epoch, server_revision)
    // and acquires pre-HTTP observed_seq = s2 > s1.
    s.app.clock.advance_seconds(5);
    let t2 = s.app.clock.now();
    let s2 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s2");
    let fences_a =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot A");
    let mf_a = fences_a
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf A");
    let rev_a = *fences_a.listing_revisions.get("boots_01").expect("rev A");
    let catalog_fence_a = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences_a.walk_generation.expect("gen A"),
            mapping_id: mf_a.mapping_id,
            stock_epoch: mf_a.stock_epoch,
            webhook_revision_bumps: mf_a.webhook_revision_bumps,
            listing_id: mf_a.listing_id.clone(),
            variant_id: mf_a.variant_id.clone(),
            observed_at: t2,
            observed_seq: s2,
        },
        expected_revision: rev_a,
    };

    // Before the catalog write locks `connector_variant_map`, the delayed older
    // T1 webhook runs, writing stock=100 and bumping stock_epoch + server_revision!
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive delayed T1 webhook");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 100);

    // Now the in-flight catalog write (observed_seq = s2 > s1, live stock = 0)
    // runs with its stale (stock_epoch, expected_revision): MUST rebase in place
    // and restore authoritative stock 0 (NOT return Ignored("catalog_fence_stale"))!
    let outcome_a = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 0, &catalog_fence_a)
        .await
        .expect("catalog write A");
    assert!(
        matches!(outcome_a, StockOutcome::Applied { .. }),
        "in-flight catalog read MUST rebase over older delayed webhook, got {outcome_a:?}"
    );
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        0,
        "authoritative catalog stock 0 must overwrite delayed older webhook stock 100"
    );

    // === Part B: In-flight counted catalog read (stock=7, seq=s4) vs delayed older MadeToOrder webhook (seq=s3 < s4) ===
    s.app.clock.advance_seconds(5);
    webhook(
        &s.app,
        SHOP,
        "evt-race-older-mto",
        "products/update",
        &json!({ "type": "made_to_order", "product": "prod-1", "variant": "var-1" }),
    )
    .await;
    s.app.clock.advance_seconds(5);
    let t4 = s.app.clock.now();
    let s4 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s4");
    let fences_b =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot B");
    let mf_b = fences_b
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf B");
    let rev_b = *fences_b.listing_revisions.get("boots_01").expect("rev B");
    let catalog_fence_b = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences_b.walk_generation.expect("gen B"),
            mapping_id: mf_b.mapping_id,
            stock_epoch: mf_b.stock_epoch,
            webhook_revision_bumps: mf_b.webhook_revision_bumps,
            listing_id: mf_b.listing_id.clone(),
            variant_id: mf_b.variant_id.clone(),
            observed_at: t4,
            observed_seq: s4,
        },
        expected_revision: rev_b,
    };

    // Delayed older MadeToOrder webhook runs before catalog write locks mapping.
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive delayed older mto");
    let mto_mid: bool = sqlx::query_scalar(
        "SELECT made_to_order FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("read mid mto");
    assert!(mto_mid);

    // Authoritative catalog read (counted stock 7, s4 > s3) rebases and turns
    // made_to_order back off with stock 7!
    let outcome_b = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 7, &catalog_fence_b)
        .await
        .expect("catalog write B");
    assert!(
        matches!(
            outcome_b,
            StockOutcome::Switched {
                made_to_order: false
            }
        ),
        "catalog read MUST rebase over delayed older MadeToOrder webhook, got {outcome_b:?}"
    );
    let mto_after_b: bool = sqlx::query_scalar(
        "SELECT made_to_order FROM listings WHERE seller_pubky = $1 AND listing_id = 'boots_01'",
    )
    .bind(&s.seller.pubky)
    .fetch_one(&s.app.pool)
    .await
    .expect("read after B mto");
    assert!(!mto_after_b);
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 7);

    // Also verify reverse: in-flight MadeToOrder catalog read (seq=s6) rebases
    // over delayed older StockLevel(88, seq=s5 < s6)!
    s.app.clock.advance_seconds(5);
    webhook(
        &s.app,
        SHOP,
        "evt-race-older-stock-88",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 88 }),
    )
    .await;
    s.app.clock.advance_seconds(5);
    let t6 = s.app.clock.now();
    let s6 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s6");
    let fences_c =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot C");
    let mf_c = fences_c
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf C");
    let rev_c = *fences_c.listing_revisions.get("boots_01").expect("rev C");
    let catalog_fence_c = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences_c.walk_generation.expect("gen C"),
            mapping_id: mf_c.mapping_id,
            stock_epoch: mf_c.stock_epoch,
            webhook_revision_bumps: mf_c.webhook_revision_bumps,
            listing_id: mf_c.listing_id.clone(),
            variant_id: mf_c.variant_id.clone(),
            observed_at: t6,
            observed_seq: s6,
        },
        expected_revision: rev_c,
    };
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive delayed older stock 88");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 88);

    let outcome_c = apply_made_to_order_fenced(&s.app.state, &conn, &mapping, &catalog_fence_c)
        .await
        .expect("catalog mto write C");
    assert!(
        matches!(
            outcome_c,
            StockOutcome::Switched {
                made_to_order: true
            }
        ),
        "in-flight MadeToOrder catalog read MUST rebase over delayed older stock webhook, got {outcome_c:?}"
    );

    // === Part C: Contrast: genuinely NEWER webhook (s8 > s7) MUST still supersede older catalog read (s7) ===
    // Switch back to counted 10 first via a fresh webhook.
    s.app.clock.advance_seconds(5);
    webhook(
        &s.app,
        SHOP,
        "evt-seed-counted-10",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 10 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("seed counted 10");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 10);

    // Older catalog read snapshots at s7 (stock=50).
    let t7 = s.app.clock.now();
    let s7 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s7");
    let fences_d =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot D");
    let mf_d = fences_d
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf D");
    let rev_d = *fences_d.listing_revisions.get("boots_01").expect("rev D");
    let catalog_fence_d = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences_d.walk_generation.expect("gen D"),
            mapping_id: mf_d.mapping_id,
            stock_epoch: mf_d.stock_epoch,
            webhook_revision_bumps: mf_d.webhook_revision_bumps,
            listing_id: mf_d.listing_id.clone(),
            variant_id: mf_d.variant_id.clone(),
            observed_at: t7,
            observed_seq: s7,
        },
        expected_revision: rev_d,
    };

    // Genuinely newer webhook arrives at s8 > s7 with stock=10 (no-op delta=0 so
    // listing server_revision stays rev_d, isolating the stock_epoch check!).
    webhook(
        &s.app,
        SHOP,
        "evt-newer-noop-10",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 10 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive newer noop webhook");

    // Older catalog read (s7 < s8) MUST be rejected as Ignored("catalog_fence_stale")!
    let outcome_d = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 50, &catalog_fence_d)
        .await
        .expect("older catalog write D");
    assert_eq!(
        outcome_d,
        StockOutcome::Ignored("catalog_fence_stale"),
        "older catalog read must yield to genuinely newer webhook (s8 > s7)"
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 10);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn equal_timestamp_frozen_webhook_before_catalog_read_is_fenced_by_shared_sequence_while_after_applies(
    pool: PgPool,
) {
    let s = shop(pool).await;
    let frozen_t = s.app.clock.now();

    // 1. Record frozen StockLevel(100) webhook at exact timestamp `frozen_t`
    //    (arrival_seq = s1) and defer it WITHOUT advancing the clock!
    webhook(
        &s.app,
        SHOP,
        "evt-same-tick-before-100",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 100 }),
    )
    .await;
    sqlx::query(
        "UPDATE connector_inbound_events SET next_attempt_at = $1 \
         WHERE provider_event_id = 'evt-same-tick-before-100'",
    )
    .bind(frozen_t + chrono::Duration::seconds(30))
    .execute(&s.app.pool)
    .await
    .expect("defer same-tick before webhook");

    // 2. Catalog read runs at the EXACT SAME `frozen_t` (observed_seq = s2 > s1),
    //    applies live stock 5, and stamps `last_catalog_observed_at = frozen_t`,
    //    `last_catalog_observed_seq = s2`.
    s.store.set_catalog(vec![CatalogProduct {
        provider_product_id: "prod-1".to_string(),
        handle: Some("boots".to_string()),
        title: "Boots".to_string(),
        description: None,
        url: None,
        options: Vec::<CatalogOption>::new(),
        image_urls: vec![],
        categories: vec![],
        attributes: vec![],
        variants: vec![CatalogVariant {
            provider_variant_id: "var-1".to_string(),
            title: None,
            sku: None,
            option_values: vec![],
            price: Price {
                amount_minor: 1_000,
                currency: "USD".to_string(),
                exponent: 2,
            },
            stock: Some(5),
            made_to_order: false,
            image_url: None,
        }],
    }]);
    worker::poll_stock(&s.app.state)
        .await
        .expect("same-tick catalog poll");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 5);

    // 3. Make deferred webhook due at the EXACT SAME `frozen_t` and drive inbound:
    //    MUST be rejected as `superseded_stock_webhook` by `last_catalog_observed_seq > event_seq`!
    sqlx::query(
        "UPDATE connector_inbound_events SET next_attempt_at = $1 \
         WHERE provider_event_id = 'evt-same-tick-before-100'",
    )
    .bind(frozen_t)
    .execute(&s.app.pool)
    .await
    .expect("make deferred webhook due at same tick");
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive deferred same-tick webhook");
    assert_eq!(
        inbound(&s.app, "evt-same-tick-before-100").await,
        (
            "ignored".to_string(),
            Some("superseded_stock_webhook".to_string())
        ),
        "equal-timestamp frozen webhook recorded before catalog read MUST be fenced"
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 5);

    // 4. Contrast: a fresh webhook recorded AFTER the catalog read at the EXACT
    //    SAME `frozen_t` (`arrival_seq = s3 > s2`) MUST apply cleanly!
    webhook(
        &s.app,
        SHOP,
        "evt-same-tick-after-12",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 12 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive fresh same-tick after webhook");
    assert_eq!(inbound(&s.app, "evt-same-tick-after-12").await.0, "applied");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 12);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn overlapping_same_generation_catalog_workers_fence_older_write_after_newer_zero_delta_and_repair_reverse_order(
    pool: PgPool,
) {
    use marketplace_service::connectors::stock::{
        apply_stock_level_fenced, CatalogStockWriteFence, StockOutcome,
    };
    use marketplace_service::connectors::store;
    use marketplace_service::inventory::CatalogStockFence;

    let s = shop(pool).await;
    let conn = store::get(&s.app.pool, s.connection)
        .await
        .expect("load conn")
        .expect("conn");
    let mapping = store::mapping_for_provider_variant(&s.app.pool, s.connection, "prod-1", "var-1")
        .await
        .expect("load mapping")
        .expect("mapping");

    // Seed local stock = 10.
    webhook(
        &s.app,
        SHOP,
        "evt-seed-overlap-10",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 10 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("seed stock 10");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 10);

    // === Part A: Worker B (newer, zero-delta=10) commits first -> fences older Worker A (15) ===
    let t = s.app.clock.now();
    let fences =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("shared snapshot");
    let mf = fences
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf");
    let rev = *fences.listing_revisions.get("boots_01").expect("rev");
    let gen = fences.walk_generation.expect("gen");

    // Worker A starts first (seq_a), sees 15; Worker B starts second (seq_b > seq_a), sees 10.
    let seq_a = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq_a");
    let seq_b = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq_b");
    let fence_a = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: gen,
            mapping_id: mf.mapping_id,
            stock_epoch: mf.stock_epoch,
            webhook_revision_bumps: mf.webhook_revision_bumps,
            listing_id: mf.listing_id.clone(),
            variant_id: mf.variant_id.clone(),
            observed_at: t,
            observed_seq: seq_a,
        },
        expected_revision: rev,
    };
    let fence_b = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            observed_seq: seq_b,
            ..fence_a.catalog_fence.clone()
        },
        expected_revision: rev,
    };

    // Worker B runs zero-delta confirmation (stock=10 -> Unchanged) and stamps seq_b.
    let out_b = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 10, &fence_b)
        .await
        .expect("worker B zero-delta");
    assert_eq!(out_b, StockOutcome::Unchanged);

    // Older Worker A resumes with stale 15: MUST be fenced as CatalogStale!
    let out_a = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 15, &fence_a)
        .await
        .expect("worker A stale 15");
    assert_eq!(
        out_a,
        StockOutcome::Ignored("catalog_fence_stale"),
        "older overlapping catalog worker MUST be fenced after newer zero-delta confirmation"
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 10);

    // === Part B: Reverse order: older Worker C writes 15 first, then newer Worker D (delta==0 on old 10) repairs back to 10 ===
    let fences2 =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("shared snapshot 2");
    let mf2 = fences2
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf2");
    let rev2 = *fences2.listing_revisions.get("boots_01").expect("rev2");
    let seq_c = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq_c");
    let seq_d = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq_d");
    let fence_c = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences2.walk_generation.expect("gen2"),
            mapping_id: mf2.mapping_id,
            stock_epoch: mf2.stock_epoch,
            webhook_revision_bumps: mf2.webhook_revision_bumps,
            listing_id: mf2.listing_id.clone(),
            variant_id: mf2.variant_id.clone(),
            observed_at: t,
            observed_seq: seq_c,
        },
        expected_revision: rev2,
    };
    let fence_d = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            observed_seq: seq_d,
            ..fence_c.catalog_fence.clone()
        },
        expected_revision: rev2,
    };

    // Older Worker C writes 15 first (advancing listing revision from rev2 -> rev2 + 1).
    let out_c = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 15, &fence_c)
        .await
        .expect("worker C writes 15");
    assert!(matches!(out_c, StockOutcome::Applied { delta: 5 }));
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 15);

    // Newer Worker D directly verifies `record_catalog_observation_if_live`
    // catches `expected_revision (rev2) != current_revision (rev2 + 1)` and
    // refuses to stamp `seq_d` as a no-op (returning CatalogRebaseRequired)!
    let direct_check = marketplace_service::inventory::record_catalog_observation_if_live(
        &s.app.pool,
        &fence_d.catalog_fence,
        &s.seller.pubky,
        rev2,
    )
    .await
    .expect("direct expected_revision check");
    assert_eq!(
        direct_check,
        marketplace_service::inventory::ConnectorFenceOutcome::RevisionConflict,
        "zero-delta catalog observation MUST verify expected_revision under listings FOR UPDATE"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn catalog_rebase_epoch_aba_cannot_overwrite_newer_webhook_on_counted_or_mto_stock(
    pool: PgPool,
) {
    use marketplace_service::connectors::stock::{
        apply_made_to_order_fenced, apply_stock_level_fenced, CatalogStockWriteFence, StockOutcome,
    };
    use marketplace_service::connectors::store;
    use marketplace_service::inventory::CatalogStockFence;

    let s = shop(pool).await;
    let conn = store::get(&s.app.pool, s.connection)
        .await
        .expect("load conn")
        .expect("conn");
    let mapping = store::mapping_for_provider_variant(&s.app.pool, s.connection, "prod-1", "var-1")
        .await
        .expect("load mapping")
        .expect("mapping");

    // 1. Delayed older webhook W10 arrives at T1 (seq = s1) carrying stock 100.
    webhook(
        &s.app,
        SHOP,
        "evt-aba-w10",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 100 }),
    )
    .await;

    // 2. Catalog C starts at T2 > T1 (seq = s2 > s1) reading stock 50 at (e0, r0).
    s.app.clock.advance_seconds(5);
    let t2 = s.app.clock.now();
    let s2 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s2");
    let fences0 =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot 0");
    let mf0 = fences0
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf0");
    let rev0 = *fences0.listing_revisions.get("boots_01").expect("rev0");
    let orig_fence = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences0.walk_generation.expect("gen0"),
            mapping_id: mf0.mapping_id,
            stock_epoch: mf0.stock_epoch,
            webhook_revision_bumps: mf0.webhook_revision_bumps,
            listing_id: mf0.listing_id.clone(),
            variant_id: mf0.variant_id.clone(),
            observed_at: t2,
            observed_seq: s2,
        },
        expected_revision: rev0,
    };

    // 3. W10 runs (stock = 100, epoch = e1, rev = r1).
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive W10");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 100);

    // 4. Newer webhook W30 arrives at T3 > T2 (seq = s3 > s2) and applies stock 7
    //    (advancing to epoch = e2, rev = r2).
    s.app.clock.advance_seconds(5);
    webhook(
        &s.app,
        SHOP,
        "evt-aba-w30",
        "inventory_levels/update",
        &json!({ "type": "stock", "product": "prod-1", "variant": "var-1", "available": 7 }),
    )
    .await;
    worker::drive_inbound(&s.app.state, 10)
        .await
        .expect("drive W30");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 7);

    // 5a. Original fence (e0, r0) MUST be rejected as stale (never rebasing over W30).
    let out_orig = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 50, &orig_fence)
        .await
        .expect("apply orig fence");
    assert_eq!(
        out_orig,
        StockOutcome::Ignored("catalog_fence_stale"),
        "catalog read older than W30 must be rejected as stale"
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 7);

    // 5b. Direct rebase epoch ABA: simulate rebase having ALREADY adopted W30's
    //     live (stock_epoch = e2, server_revision = r2) while keeping C's original
    //     (observed_at = T2, observed_seq = s2 < s3).
    let fences2 =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot 2");
    let mf2 = fences2
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf2");
    let rev2 = *fences2.listing_revisions.get("boots_01").expect("rev2");
    let aba_rebased_fence = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            stock_epoch: mf2.stock_epoch,
            webhook_revision_bumps: mf2.webhook_revision_bumps,
            ..orig_fence.catalog_fence.clone()
        },
        expected_revision: rev2,
    };

    // Counted stock write with ABA rebased epoch MUST STILL be rejected unconditionally!
    let out_aba_stock =
        apply_stock_level_fenced(&s.app.state, &conn, &mapping, 50, &aba_rebased_fence)
            .await
            .expect("apply ABA stock");
    assert_eq!(
        out_aba_stock,
        StockOutcome::Ignored("catalog_fence_stale"),
        "rebase epoch ABA MUST NOT overwrite newer webhook W30 counted stock"
    );
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        7,
        "W30 stock 7 must remain intact after ABA counted catalog attempt"
    );

    // Zero-delta catalog observation with ABA rebased epoch MUST ALSO be rejected!
    let out_aba_noop = marketplace_service::inventory::record_catalog_observation_if_live(
        &s.app.pool,
        &aba_rebased_fence.catalog_fence,
        &s.seller.pubky,
        rev2,
    )
    .await
    .expect("ABA noop");
    assert_eq!(
        out_aba_noop,
        marketplace_service::inventory::ConnectorFenceOutcome::CatalogStale,
        "rebase epoch ABA MUST NOT stamp catalog watermark over newer webhook W30"
    );

    // Made-to-order switch with ABA rebased epoch MUST ALSO be rejected!
    let out_aba_mto = apply_made_to_order_fenced(&s.app.state, &conn, &mapping, &aba_rebased_fence)
        .await
        .expect("apply ABA mto");
    assert_eq!(
        out_aba_mto,
        StockOutcome::Ignored("catalog_fence_stale"),
        "rebase epoch ABA MUST NOT overwrite newer webhook W30 with made_to_order"
    );
    let mto: bool = sqlx::query_scalar(
        "SELECT made_to_order FROM listing_variant_inventory \
         WHERE listing_aggregate_id = $1 AND variant_id = ''",
    )
    .bind(marketplace_domain::ids::listing_aggregate_id(
        &s.seller.pubky,
        "boots_01",
    ))
    .fetch_one(&s.app.pool)
    .await
    .expect("read mto");
    assert!(!mto, "listing must remain counted after ABA mto rejection");
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 7);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn webhook_watermark_advances_atomically_as_observed_tuple_without_synthesizing_unobserved_seq(
    pool: PgPool,
) {
    use chrono::Duration;
    use marketplace_service::connectors::stock::{
        apply_stock_level_for_webhook_event, StockOutcome,
    };
    use marketplace_service::connectors::store;

    let s = shop(pool).await;
    let conn = store::get(&s.app.pool, s.connection)
        .await
        .expect("load conn")
        .expect("conn");
    let live =
        store::live_mapping_for_provider_variant(&s.app.pool, s.connection, "prod-1", "var-1")
            .await
            .expect("load live mapping")
            .expect("live mapping");

    let t1200 = s.app.clock.now();
    let t1205 = t1200 + Duration::minutes(5);
    let t1206 = t1200 + Duration::minutes(6);

    // 1. Webhook A applies from a fast-clock replica with (ts = 12:05, seq = 10) -> stock = 25.
    let out_a = apply_stock_level_for_webhook_event(
        &s.app.state,
        &conn,
        &live,
        25,
        Some("wh-tuple-a"),
        Some((t1205, 10)),
    )
    .await
    .expect("apply A");
    assert!(matches!(out_a, StockOutcome::Applied { .. }));
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 25);

    // 2. Webhook B arrives from a slow-clock replica with (ts = 12:00, seq = 20):
    //    both sequences are positive and 20 > 10, so B is strictly newer under
    //    the shared sequence total order, applies stock = 10, and MUST atomically
    //    advance BOTH columns to the exact observed pair (12:00, 20) -- never
    //    synthesizing a hybrid (12:05, 20) or staying stuck at (12:05, 10)!
    let out_b = apply_stock_level_for_webhook_event(
        &s.app.state,
        &conn,
        &live,
        10,
        Some("wh-tuple-b"),
        Some((t1200, 20)),
    )
    .await
    .expect("apply B");
    assert!(matches!(out_b, StockOutcome::Applied { .. }));
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 10);

    let (wm_at, wm_seq): (Option<chrono::DateTime<chrono::Utc>>, Option<i64>) = sqlx::query_as(
        "SELECT last_webhook_received_at, last_webhook_arrival_seq \
         FROM connector_variant_map WHERE id = $1",
    )
    .bind(live.id)
    .fetch_one(&s.app.pool)
    .await
    .expect("load watermark after B");
    assert_eq!(
        wm_at,
        Some(t1200),
        "webhook watermark MUST advance atomically to B's exact observed ts=12:00 without hybridizing"
    );
    assert_eq!(
        wm_seq,
        Some(20),
        "webhook watermark MUST store B's exact observed seq=20"
    );

    // 3. Newer slow-clock Webhook C (ts = 12:00, seq = 25) carrying stock 0
    //    MUST apply cleanly (25 > 20).
    let out_c = apply_stock_level_for_webhook_event(
        &s.app.state,
        &conn,
        &live,
        0,
        Some("wh-tuple-c"),
        Some((t1200, 25)),
    )
    .await
    .expect("apply C");
    assert!(
        matches!(out_c, StockOutcome::Applied { delta: -10 }),
        "newer webhook C (12:00, 25) MUST apply after B (12:00, 20), got {out_c:?}"
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 0);

    // 4. Delayed fast-clock Webhook D with (ts = 12:06, seq = 15) MUST be rejected
    //    because 15 < 25 even though 12:06 > 12:00!
    let out_d = apply_stock_level_for_webhook_event(
        &s.app.state,
        &conn,
        &live,
        99,
        Some("wh-tuple-d"),
        Some((t1206, 15)),
    )
    .await
    .expect("apply D");
    assert_eq!(out_d, StockOutcome::Ignored("superseded_stock_webhook"));
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 0);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn shared_sequence_overrides_wall_clock_skew_for_both_catalog_and_webhook_fences(
    pool: PgPool,
) {
    use chrono::Duration;
    use marketplace_service::connectors::stock::{
        apply_stock_level_fenced, apply_stock_level_for_webhook_event, CatalogStockWriteFence,
        StockOutcome,
    };
    use marketplace_service::connectors::store;
    use marketplace_service::inventory::CatalogStockFence;

    let s = shop(pool).await;
    let conn = store::get(&s.app.pool, s.connection)
        .await
        .expect("load conn")
        .expect("conn");
    let mapping = store::mapping_for_provider_variant(&s.app.pool, s.connection, "prod-1", "var-1")
        .await
        .expect("load mapping")
        .expect("mapping");
    let live =
        store::live_mapping_for_provider_variant(&s.app.pool, s.connection, "prod-1", "var-1")
            .await
            .expect("load live mapping")
            .expect("live mapping");

    let t_1200 = s.app.clock.now();
    let t_1205 = t_1200 + Duration::minutes(5);
    let t_120005 = t_1200 + Duration::seconds(5);
    let t_120010 = t_1200 + Duration::seconds(10);

    // === Direction A (Pass 1 P1): Older webhook (fast_ts=12:05, seq=s1) MUST NOT veto
    //     newer catalog read (slow_ts=12:00, seq=s2 > s1); catalog must rebase cleanly. ===
    let s1 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s1");
    let s2 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s2");
    assert!(s2 > s1);

    let fences_a =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot A");
    let mf_a = fences_a
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf A");
    let rev_a = *fences_a.listing_revisions.get("boots_01").expect("rev A");
    let catalog_fence_a = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences_a.walk_generation.expect("gen A"),
            mapping_id: mf_a.mapping_id,
            stock_epoch: mf_a.stock_epoch,
            webhook_revision_bumps: mf_a.webhook_revision_bumps,
            listing_id: mf_a.listing_id.clone(),
            variant_id: mf_a.variant_id.clone(),
            observed_at: t_1200,
            observed_seq: s2,
        },
        expected_revision: rev_a,
    };

    // Delayed older webhook W applies with fast clock 12:05 > 12:00, seq s1 < s2 -> stock 100.
    let out_w1 = apply_stock_level_for_webhook_event(
        &s.app.state,
        &conn,
        &live,
        100,
        Some("wh-skew-older-fast"),
        Some((t_1205, s1)),
    )
    .await
    .expect("apply W1");
    assert!(matches!(out_w1, StockOutcome::Applied { .. }));
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 100);

    // Newer catalog C (slow clock 12:00 < 12:05, seq s2 > s1) MUST rebase and apply stock 0!
    let out_c1 = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 0, &catalog_fence_a)
        .await
        .expect("apply catalog C1");
    assert!(
        matches!(out_c1, StockOutcome::Applied { .. }),
        "newer catalog (slow ts 12:00, seq s2 > s1) MUST rebase over fast-clock older webhook, got {out_c1:?}"
    );
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        0,
        "authoritative catalog stock 0 must win over older fast-clock webhook"
    );

    // === Direction B (Pass 2 P1-2): Newer webhook (slow_ts=12:00:05, seq=s4) MUST NOT be
    //     rejected by older catalog (fast_ts=12:00:10, seq=s3 < s4). ===
    let s3 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s3");
    let s4 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s4");
    assert!(s4 > s3);

    let fences_b =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot B");
    let mf_b = fences_b
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf B");
    let rev_b = *fences_b.listing_revisions.get("boots_01").expect("rev B");
    let catalog_fence_b = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences_b.walk_generation.expect("gen B"),
            mapping_id: mf_b.mapping_id,
            stock_epoch: mf_b.stock_epoch,
            webhook_revision_bumps: mf_b.webhook_revision_bumps,
            listing_id: mf_b.listing_id.clone(),
            variant_id: mf_b.variant_id.clone(),
            observed_at: t_120010,
            observed_seq: s3,
        },
        expected_revision: rev_b,
    };

    // Catalog B stamps fast clock (12:00:10, s3) with stock 50.
    let out_c2 = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 50, &catalog_fence_b)
        .await
        .expect("apply catalog C2");
    assert!(matches!(out_c2, StockOutcome::Applied { .. }));
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 50);

    // Newer webhook (slow clock 12:00:05 < 12:00:10, seq s4 > s3) carrying stock 0 MUST apply!
    let out_w2 = apply_stock_level_for_webhook_event(
        &s.app.state,
        &conn,
        &live,
        0,
        Some("wh-skew-newer-slow"),
        Some((t_120005, s4)),
    )
    .await
    .expect("apply W2");
    assert!(
        matches!(out_w2, StockOutcome::Applied { delta: -50 }),
        "newer webhook (slow ts 12:00:05, seq s4 > s3) MUST apply over fast-clock older catalog, got {out_w2:?}"
    );
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        0,
        "newer slow-clock webhook must update stock to 0"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn catalog_rebase_never_overwrites_unrelated_seller_inventory_adjustment_in_either_ordering(
    pool: PgPool,
) {
    use axum::body::Bytes;
    use axum::http::StatusCode;
    use marketplace_service::auth::{Actor, AuthSession, INVENTORY_SERVICE_SCOPE};
    use marketplace_service::connectors::stock::{
        apply_made_to_order_fenced, apply_stock_level_fenced, apply_stock_level_for_webhook_event,
        CatalogStockWriteFence, StockOutcome,
    };
    use marketplace_service::connectors::store;
    use marketplace_service::inventory::CatalogStockFence;
    use sha2::{Digest, Sha256};

    let s = shop(pool).await;
    let conn = store::get(&s.app.pool, s.connection)
        .await
        .expect("load conn")
        .expect("conn");
    let mapping = store::mapping_for_provider_variant(&s.app.pool, s.connection, "prod-1", "var-1")
        .await
        .expect("load mapping")
        .expect("mapping");
    let live =
        store::live_mapping_for_provider_variant(&s.app.pool, s.connection, "prod-1", "var-1")
            .await
            .expect("load live mapping")
            .expect("live mapping");
    let agg = marketplace_domain::ids::listing_aggregate_id(&s.seller.pubky, "boots_01");
    let seller_session = AuthSession {
        actor: Actor(s.seller.pubky.clone()),
        capabilities: format!("{INVENTORY_SERVICE_SCOPE}:rw"),
        token_hash: Sha256::digest(format!("seller-rebase-guard|{}", s.seller.pubky).as_bytes())
            .to_vec(),
    };

    let seller_adjust = |expected_rev: i64, delta: i64| {
        let req = json!({
            "schema_version": 1,
            "kind": "inventory.adjust",
            "aggregate_id": agg,
            "listing_id": "boots_01",
            "expected_revision": expected_rev,
            "delta": delta,
            "idempotency_key": Uuid::new_v4(),
        });
        let state = s.app.state.clone();
        let sess = seller_session.clone();
        async move {
            let resp = marketplace_service::inventory::adjust_inventory_for(
                &state,
                &sess,
                Ok(Bytes::from(serde_json::to_vec(&req).expect("json"))),
                false,
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK, "seller adjust must succeed");
        }
    };

    // === Case A: Older webhook (r0 -> r1) THEN seller adjustment (r1 -> r2) ===
    //     Catalog C MUST NOT rebase over the seller's r1 -> r2 reduction!
    let t_a1 = s.app.clock.now();
    let s1 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s1");
    s.app.clock.advance_seconds(5);
    let t_a2 = s.app.clock.now();
    let s2 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s2");

    let fences_a =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot A");
    let mf_a = fences_a
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf A");
    let rev_a0 = *fences_a.listing_revisions.get("boots_01").expect("rev A0");
    let fence_a = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences_a.walk_generation.expect("gen A"),
            mapping_id: mf_a.mapping_id,
            stock_epoch: mf_a.stock_epoch,
            webhook_revision_bumps: mf_a.webhook_revision_bumps,
            listing_id: mf_a.listing_id.clone(),
            variant_id: mf_a.variant_id.clone(),
            observed_at: t_a2,
            observed_seq: s2,
        },
        expected_revision: rev_a0,
    };

    // Step 1: older delayed webhook sets stock 100 (r0 -> r1, w0 -> w1, e0 -> e1).
    let out_w1 = apply_stock_level_for_webhook_event(
        &s.app.state,
        &conn,
        &live,
        100,
        Some("wh-seller-a"),
        Some((t_a1, s1)),
    )
    .await
    .expect("apply W1");
    assert!(matches!(out_w1, StockOutcome::Applied { .. }));
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 100);

    // Step 2: seller reduces stock from 100 down to 3 (r1 -> r2; w1 unchanged).
    let rev_a1: i64 =
        sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
            .bind(&agg)
            .fetch_one(&s.app.pool)
            .await
            .expect("rev A1");
    seller_adjust(rev_a1, -97).await;
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 3);

    // Step 3: catalog write (stock 50) AND made_to_order MUST fail closed as revision_conflict!
    let out_ca = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 50, &fence_a)
        .await
        .expect("catalog A stock");
    assert_eq!(
        out_ca,
        StockOutcome::Retry("revision_conflict".to_string()),
        "catalog rebase MUST NOT overwrite seller stock adjustment after older webhook, got {out_ca:?}"
    );
    assert_eq!(
        listing_available(&s.app, &s.seller.pubky).await.0,
        3,
        "seller reduction to 3 must remain intact"
    );

    let out_ca_mto = apply_made_to_order_fenced(&s.app.state, &conn, &mapping, &fence_a)
        .await
        .expect("catalog A mto");
    assert_eq!(
        out_ca_mto,
        StockOutcome::Retry("revision_conflict".to_string()),
        "made_to_order rebase MUST NOT overwrite seller stock adjustment, got {out_ca_mto:?}"
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 3);

    // === Case B: Seller adjustment FIRST (r0 -> r1), THEN older webhook (r1 -> r2) ===
    //     Catalog C MUST NOT rebase over the seller's earlier r0 -> r1 adjustment!
    s.app.clock.advance_seconds(5);
    let t_b1 = s.app.clock.now();
    let s3 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s3");
    s.app.clock.advance_seconds(5);
    let t_b2 = s.app.clock.now();
    let s4 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s4");

    let fences_b =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot B");
    let mf_b = fences_b
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf B");
    let rev_b0 = *fences_b.listing_revisions.get("boots_01").expect("rev B0");
    let fence_b = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences_b.walk_generation.expect("gen B"),
            mapping_id: mf_b.mapping_id,
            stock_epoch: mf_b.stock_epoch,
            webhook_revision_bumps: mf_b.webhook_revision_bumps,
            listing_id: mf_b.listing_id.clone(),
            variant_id: mf_b.variant_id.clone(),
            observed_at: t_b2,
            observed_seq: s4,
        },
        expected_revision: rev_b0,
    };

    // Step 1: seller reduces stock 3 -> 1 (r0 -> r1; w unchanged).
    seller_adjust(rev_b0, -2).await;
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 1);

    // Step 2: older delayed webhook sets stock 9 (r1 -> r2, w -> w+1, e -> e+1).
    let out_w2 = apply_stock_level_for_webhook_event(
        &s.app.state,
        &conn,
        &live,
        9,
        Some("wh-seller-b"),
        Some((t_b1, s3)),
    )
    .await
    .expect("apply W2");
    assert!(matches!(out_w2, StockOutcome::Applied { .. }));
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 9);

    // Step 3: catalog write (stock 50) sees rev_delta=2 != wh_delta=1 -> revision_conflict!
    let out_cb = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 50, &fence_b)
        .await
        .expect("catalog B stock");
    assert_eq!(
        out_cb,
        StockOutcome::Retry("revision_conflict".to_string()),
        "catalog rebase MUST NOT overwrite when seller edited before older webhook, got {out_cb:?}"
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 9);

    // === Case C: Double older webhooks ONLY (r0 -> r1 -> r2, w0 -> w1 -> w2), NO seller edit ===
    //     Catalog C MUST still rebase cleanly and apply authoritative stock 4!
    s.app.clock.advance_seconds(5);
    let t_c1 = s.app.clock.now();
    let s5 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s5");
    s.app.clock.advance_seconds(5);
    let t_c2 = s.app.clock.now();
    let s6 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s6");
    s.app.clock.advance_seconds(5);
    let t_c3 = s.app.clock.now();
    let s7 = store::next_stock_observation_seq(&s.app.pool)
        .await
        .expect("seq s7");

    let fences_c =
        store::snapshot_connection_stock_fences(&s.app.pool, s.connection, &s.seller.pubky)
            .await
            .expect("snapshot C");
    let mf_c = fences_c
        .mappings
        .get(&("prod-1".to_string(), "var-1".to_string()))
        .expect("mf C");
    let rev_c0 = *fences_c.listing_revisions.get("boots_01").expect("rev C0");
    let fence_c = CatalogStockWriteFence {
        catalog_fence: CatalogStockFence {
            connection_id: s.connection,
            walk_generation: fences_c.walk_generation.expect("gen C"),
            mapping_id: mf_c.mapping_id,
            stock_epoch: mf_c.stock_epoch,
            webhook_revision_bumps: mf_c.webhook_revision_bumps,
            listing_id: mf_c.listing_id.clone(),
            variant_id: mf_c.variant_id.clone(),
            observed_at: t_c3,
            observed_seq: s7,
        },
        expected_revision: rev_c0,
    };

    // Two older delayed webhooks (20 then 12) with zero seller edits -> rev_delta == wh_delta == 2!
    let out_w3 = apply_stock_level_for_webhook_event(
        &s.app.state,
        &conn,
        &live,
        20,
        Some("wh-double-1"),
        Some((t_c1, s5)),
    )
    .await
    .expect("apply W3");
    assert!(matches!(out_w3, StockOutcome::Applied { .. }));
    let out_w4 = apply_stock_level_for_webhook_event(
        &s.app.state,
        &conn,
        &live,
        12,
        Some("wh-double-2"),
        Some((t_c2, s6)),
    )
    .await
    .expect("apply W4");
    assert!(matches!(out_w4, StockOutcome::Applied { .. }));
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 12);

    let out_cc = apply_stock_level_fenced(&s.app.state, &conn, &mapping, 4, &fence_c)
        .await
        .expect("catalog C stock");
    assert!(
        matches!(out_cc, StockOutcome::Applied { .. }),
        "catalog MUST rebase cleanly when all intervening revision bumps came from older webhooks, got {out_cc:?}"
    );
    assert_eq!(listing_available(&s.app, &s.seller.pubky).await.0, 4);
}
