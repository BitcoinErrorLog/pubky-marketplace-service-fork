//! An auction winner's order after its winning reservation lapses: the
//! expiry sweep returns the unit and the order sweep cancels the unpaid
//! order, but money can still arrive, either after the cancel (late money)
//! or on time and first seen after the reservation sweep. Either way the item
//! is sold exactly once and a payment that cannot complete the order carries a
//! named reason.

mod common;

use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use common::paykit_review::{
    auction_winning_order, confirm_call, enable_bitcoin, poll_now, resolve_call,
    status_confirmed as shared_status_confirmed, OBSERVED_TXID,
};
use common::*;
use marketplace_service::clock::Clock;
use marketplace_service::expiry::expire_due_reservations;
use marketplace_service::payments::attempt_reference;
use marketplace_service::workers::{drain_outbox, expire_due_payment_windows};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

/// An auction winner's bind carries a sealed shipping address, which an
/// auction order cannot choose a payment method without.
fn winner_bind_body(method: &str) -> serde_json::Value {
    json!({
        "method": method,
        "delivery_address_envelope": {
            "key_id": TEST_DELIVERY_KEY_ID,
            "envelope": test_envelope(1),
        },
    })
}

struct Auction {
    order_id: Uuid,
    aggregate: String,
    seller: TestActor,
    winner: TestActor,
}

/// A SAT auction winner who bound bitcoin on the fork Paykit double and
/// whose request activated. Returns the order and its Paykit reference.
async fn bound_bitcoin_auction(app: &TestApp, paykit: &FakePaykit) -> (Auction, String) {
    let seller = new_actor(app).await;
    let winner = new_actor(app).await;
    let (order_id, aggregate) = auction_winning_order(app, &seller, &winner, 1).await;
    paykit.set_allocation_mode("exclusive");
    enable_bitcoin(app, paykit, &seller).await;
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&winner.token),
        &winner_bind_body("bitcoin"),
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
    let order_id = Uuid::parse_str(&order_id).expect("order id");
    let reference = attempt_reference(order_id, 1);
    (
        Auction {
            order_id,
            aggregate,
            seller,
            winner,
        },
        reference,
    )
}

async fn reservation_expiry(pool: &PgPool, auction: &Auction) -> DateTime<Utc> {
    sqlx::query_scalar(
        "SELECT expires_at FROM reservations \
         WHERE listing_aggregate_id = $1 AND buyer_pubky = $2",
    )
    .bind(&auction.aggregate)
    .bind(&auction.winner.pubky)
    .fetch_one(pool)
    .await
    .expect("reservation row")
}

async fn reservation_status(pool: &PgPool, auction: &Auction) -> String {
    sqlx::query_scalar(
        "SELECT status FROM reservations \
         WHERE listing_aggregate_id = $1 AND buyer_pubky = $2",
    )
    .bind(&auction.aggregate)
    .bind(&auction.winner.pubky)
    .fetch_one(pool)
    .await
    .expect("reservation row")
}

async fn listing_quantities(pool: &PgPool, auction: &Auction) -> (i64, i64, i64) {
    sqlx::query_as(
        "SELECT available_quantity, reserved_quantity, sold_quantity \
         FROM listings WHERE aggregate_id = $1",
    )
    .bind(&auction.aggregate)
    .fetch_one(pool)
    .await
    .expect("listing row")
}

async fn order_payment(
    pool: &PgPool,
    auction: &Auction,
) -> (String, Option<String>, String, Option<String>) {
    sqlx::query_as(
        "SELECT o.state, o.cancellation_reason, p.state, p.review_reason \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(auction.order_id)
    .fetch_one(pool)
    .await
    .expect("order and payment")
}

async fn receipts(pool: &PgPool, auction: &Auction) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM receipts WHERE order_id = $1")
        .bind(auction.order_id)
        .fetch_one(pool)
        .await
        .expect("receipt count")
}

fn paid_once_assertions(
    facts: &(String, Option<String>, String, Option<String>),
    quantities: (i64, i64, i64),
    reservation: &str,
    receipts: i64,
) {
    assert_eq!(facts.0, "paid", "the order completes: {facts:?}");
    assert_eq!(facts.2, "confirmed", "the payment confirms: {facts:?}");
    assert!(facts.3.is_none(), "no review reason: {facts:?}");
    assert_eq!(quantities, (0, 0, 1), "the unit is sold exactly once");
    assert_eq!(reservation, "converted");
    assert_eq!(receipts, 1, "one receipt");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_money_after_the_cancel_completes_the_auction_order_once(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let (auction, reference) = bound_bitcoin_auction(&app, &paykit).await;
    let after = reservation_expiry(&pool, &auction).await + chrono::Duration::seconds(1);

    assert_eq!(expire_due_reservations(&pool, after).await.unwrap(), 1);
    assert_eq!(
        expire_due_payment_windows(&app.state, after).await.unwrap(),
        1
    );
    assert_eq!(
        order_payment(&pool, &auction).await,
        (
            "cancelled".to_string(),
            Some("payment window elapsed".to_string()),
            "expired".to_string(),
            None
        )
    );
    assert_eq!(listing_quantities(&pool, &auction).await, (1, 0, 0));

    let mut late = shared_status_confirmed("exclusive", true, 2);
    late["late_settlement"] = json!(true);
    paykit.set_status(&reference, late);
    assert!(poll_now(&app, after + chrono::Duration::seconds(60)).await >= 1);
    paid_once_assertions(
        &order_payment(&pool, &auction).await,
        listing_quantities(&pool, &auction).await,
        &reservation_status(&pool, &auction).await,
        receipts(&pool, &auction).await,
    );

    assert_eq!(
        poll_now(&app, after + chrono::Duration::seconds(600)).await,
        0,
        "a settled payment is not polled again"
    );
    assert_eq!(listing_quantities(&pool, &auction).await, (0, 0, 1));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn on_time_bitcoin_money_seen_after_the_reservation_sweep_keeps_the_unit(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let (auction, reference) = bound_bitcoin_auction(&app, &paykit).await;
    let after = reservation_expiry(&pool, &auction).await + chrono::Duration::seconds(1);

    // The reservation sweep runs before the worker first sees the payment.
    assert_eq!(expire_due_reservations(&pool, after).await.unwrap(), 1);
    assert_eq!(listing_quantities(&pool, &auction).await, (1, 0, 0));

    paykit.set_status(&reference, shared_status_confirmed("exclusive", true, 2));
    assert!(poll_now(&app, after + chrono::Duration::seconds(10)).await >= 1);
    paid_once_assertions(
        &order_payment(&pool, &auction).await,
        listing_quantities(&pool, &auction).await,
        &reservation_status(&pool, &auction).await,
        receipts(&pool, &auction).await,
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn on_time_bitcoin_money_for_a_unit_that_was_re_listed_names_refund_required(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let (auction, reference) = bound_bitcoin_auction(&app, &paykit).await;
    let after = reservation_expiry(&pool, &auction).await + chrono::Duration::seconds(1);
    assert_eq!(expire_due_reservations(&pool, after).await.unwrap(), 1);

    take_the_returned_unit(&pool, &auction).await;

    let total_sats: i64 = sqlx::query_scalar("SELECT paykit_total_sats FROM orders WHERE id = $1")
        .bind(auction.order_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    paykit.set_status(
        &reference,
        bitcoin_status_v2(
            "confirmed",
            true,
            "exclusive",
            Some(OBSERVED_TXID),
            Some(total_sats as u64),
            Some(2),
        ),
    );
    assert!(poll_now(&app, after + chrono::Duration::seconds(10)).await >= 1);
    let (order_state, _reason, payment_state, review_reason) = order_payment(&pool, &auction).await;
    assert_eq!(order_state, "cancelled");
    assert_eq!(payment_state, "manual_review");
    assert_eq!(
        review_reason.as_deref(),
        Some("refund_required"),
        "the review carries a reason"
    );
    assert_eq!(
        listing_quantities(&pool, &auction).await,
        (0, 1, 0),
        "the other buyer's unit is untouched"
    );
    assert_eq!(receipts(&pool, &auction).await, 0);
    assert_no_reservation_left_over(&pool, &auction, after).await;

    // Recording the refund ends the review; the reservation sweep still
    // never returns the other buyer's unit.
    let (status, body) = resolve_call(
        &app,
        &auction.seller.token,
        &auction.order_id.to_string(),
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": "tx-refund-1" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "refund resolution: {body}");
    assert_no_reservation_left_over(&pool, &auction, after).await;
}

/// Another buyer took the unit the reservation sweep returned.
async fn take_the_returned_unit(pool: &PgPool, auction: &Auction) {
    sqlx::query(
        "UPDATE listings SET available_quantity = 0, reserved_quantity = 1, state = 'reserved' \
         WHERE aggregate_id = $1",
    )
    .bind(&auction.aggregate)
    .execute(pool)
    .await
    .unwrap();
}

/// A `refund_required` outcome re-takes nothing: the winning reservation
/// stays `expired`, so no later reservation sweep can return the other
/// buyer's unit.
async fn assert_no_reservation_left_over(pool: &PgPool, auction: &Auction, after: DateTime<Utc>) {
    assert_eq!(
        reservation_status(pool, auction).await,
        "expired",
        "refund_required leaves no reservation behind"
    );
    assert_eq!(
        expire_due_reservations(pool, after + chrono::Duration::hours(2))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        listing_quantities(pool, auction).await,
        (0, 1, 0),
        "the other buyer's unit is still held"
    );
}

fn ipn_body(order_id: Uuid, gross: &str) -> Vec<u8> {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (name, value) in [
        ("payment_status", "Completed"),
        ("receiver_email", "merchant@example.com"),
        ("business", "merchant@example.com"),
        ("mc_gross", gross),
        ("mc_currency", "USD"),
        ("custom", &order_id.to_string()),
        ("txn_id", "7XP31449AB123456C"),
    ] {
        serializer.append_pair(name, value);
    }
    serializer.finish().into_bytes()
}

/// A USD auction winner who bound PayPal. Returns the order and the IPN
/// gross amount in major units.
async fn bound_paypal_auction(app: &TestApp) -> (Auction, String) {
    let seller = new_actor(app).await;
    let winner = new_actor(app).await;
    let runner_up = new_actor(app).await;
    execute(app, &seller.token, &register_auction_command(&seller.pubky)).await;
    execute(
        app,
        &winner.token,
        &place_bid_command(&seller.pubky, 1, 10_000, 1),
    )
    .await;
    execute(
        app,
        &runner_up.token,
        &place_bid_command(&seller.pubky, 2, 8_000, 2),
    )
    .await;
    app.clock.advance_seconds(11 * 60);
    let (status, closed) = execute(
        app,
        &seller.token,
        &close_auction_command(&seller.pubky, 3, 951),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "close failed: {closed}");
    let (status, body) = send(
        app.router.clone(),
        "PUT",
        "/v0/sellers/me/payment-config",
        Some(&seller.token),
        &json!({ "bitcoin_enabled": false, "paypal_merchant_email": "merchant@example.com" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "config failed: {body}");
    let aggregate = listing_aggregate(&seller.pubky);
    let (order_id, total_minor): (Uuid, i64) = sqlx::query_as(
        "SELECT id, total_minor FROM orders WHERE auction_aggregate_id = $1 AND buyer_pubky = $2",
    )
    .bind(&aggregate)
    .bind(&winner.pubky)
    .fetch_one(&app.pool)
    .await
    .expect("winning order");
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&winner.token),
        &winner_bind_body("paypal"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "paypal bind failed: {body}");
    let gross = format!("{}.{:02}", total_minor / 100, total_minor % 100);
    (
        Auction {
            order_id,
            aggregate,
            seller,
            winner,
        },
        gross,
    )
}

const PAYPAL_TXN_ID: &str = "7XP31449AB123456C";

async fn post_ipn(app: &TestApp, auction: &Auction, gross: &str) {
    let (status, _) = send_bytes(
        app.router.clone(),
        "POST",
        "/v0/paypal/ipn",
        ipn_body(auction.order_id, gross),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

async fn assert_gateway_fiat_provenance(app: &TestApp, auction: &Auction, expected_txn_id: &str) {
    let (paypal_txn_id, fiat_ref, verified_by): (Option<String>, Option<String>, Option<String>) =
        sqlx::query_as(
            "SELECT paypal_txn_id, fiat_transaction_ref, fiat_verified_by \
             FROM orders WHERE id = $1",
        )
        .bind(auction.order_id)
        .fetch_one(&app.pool)
        .await
        .expect("fiat provenance columns");
    assert_eq!(paypal_txn_id.as_deref(), Some(expected_txn_id));
    assert_eq!(fiat_ref.as_deref(), Some(expected_txn_id));
    assert_eq!(verified_by.as_deref(), Some("gateway"));

    let (status, view) = send(
        app.router.clone(),
        "GET",
        &format!("/v1/orders/{}", auction.order_id),
        Some(&auction.winner.token),
        &serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "order projection failed: {view}");
    assert_eq!(view["fiat_verification"], json!("gateway-notified"));
    assert_eq!(view["fiat_transaction_ref"], json!(expected_txn_id));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn paypal_money_after_the_cancel_completes_the_auction_order_once(pool: PgPool) {
    let (app, _paykit, _ipn) = test_app_with_payments_and_ipn(pool.clone()).await;
    let (auction, gross) = bound_paypal_auction(&app).await;
    let after = reservation_expiry(&pool, &auction).await + chrono::Duration::seconds(1);
    assert_eq!(expire_due_reservations(&pool, after).await.unwrap(), 1);
    assert_eq!(
        expire_due_payment_windows(&app.state, after).await.unwrap(),
        1
    );
    let facts = order_payment(&pool, &auction).await;
    assert_eq!(
        (facts.0.as_str(), facts.2.as_str()),
        ("cancelled", "expired")
    );
    assert_eq!(listing_quantities(&pool, &auction).await, (1, 0, 0));

    post_ipn(&app, &auction, &gross).await;
    paid_once_assertions(
        &order_payment(&pool, &auction).await,
        listing_quantities(&pool, &auction).await,
        &reservation_status(&pool, &auction).await,
        receipts(&pool, &auction).await,
    );
    assert_gateway_fiat_provenance(&app, &auction, PAYPAL_TXN_ID).await;

    post_ipn(&app, &auction, &gross).await;
    assert_eq!(
        listing_quantities(&pool, &auction).await,
        (0, 0, 1),
        "a repeated IPN does not sell the unit again"
    );
    assert_eq!(receipts(&pool, &auction).await, 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn on_time_paypal_money_seen_after_the_reservation_sweep_keeps_the_unit(pool: PgPool) {
    let (app, _paykit, _ipn) = test_app_with_payments_and_ipn(pool.clone()).await;
    let (auction, gross) = bound_paypal_auction(&app).await;
    let after = reservation_expiry(&pool, &auction).await + chrono::Duration::seconds(1);
    assert_eq!(expire_due_reservations(&pool, after).await.unwrap(), 1);
    assert_eq!(listing_quantities(&pool, &auction).await, (1, 0, 0));

    post_ipn(&app, &auction, &gross).await;
    paid_once_assertions(
        &order_payment(&pool, &auction).await,
        listing_quantities(&pool, &auction).await,
        &reservation_status(&pool, &auction).await,
        receipts(&pool, &auction).await,
    );
    assert_gateway_fiat_provenance(&app, &auction, PAYPAL_TXN_ID).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn on_time_paypal_money_for_a_unit_that_was_re_listed_names_refund_required(pool: PgPool) {
    let (app, _paykit, _ipn) = test_app_with_payments_and_ipn(pool.clone()).await;
    let (auction, gross) = bound_paypal_auction(&app).await;
    let after = reservation_expiry(&pool, &auction).await + chrono::Duration::seconds(1);
    assert_eq!(expire_due_reservations(&pool, after).await.unwrap(), 1);
    take_the_returned_unit(&pool, &auction).await;

    post_ipn(&app, &auction, &gross).await;
    let (order_state, _reason, payment_state, review_reason) = order_payment(&pool, &auction).await;
    assert_eq!(order_state, "cancelled");
    assert_eq!(payment_state, "manual_review");
    assert_eq!(review_reason.as_deref(), Some("refund_required"));
    assert_eq!(receipts(&pool, &auction).await, 0);
    assert_no_reservation_left_over(&pool, &auction, after).await;
    assert_gateway_fiat_provenance(&app, &auction, PAYPAL_TXN_ID).await;

    post_ipn(&app, &auction, &gross).await;
    assert_eq!(
        listing_quantities(&pool, &auction).await,
        (0, 1, 0),
        "a repeated IPN does not take the unit"
    );
}

async fn wait_for_auction_lock_waiter(pool: &PgPool) {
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
            "timed out waiting for confirmation to block on reservation lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

async fn bound_shared_manual_bitcoin_auction(
    app: &TestApp,
    paykit: &FakePaykit,
) -> (Auction, String) {
    let seller = new_actor(app).await;
    let winner = new_actor(app).await;
    let (order_id, aggregate) = auction_winning_order(app, &seller, &winner, 1).await;
    paykit.set_allocation_mode("shared_manual");
    enable_bitcoin(app, paykit, &seller).await;
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&winner.token),
        &winner_bind_body("bitcoin"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "shared_manual bind failed: {body}");
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&app.pool, client, app.clock.now(), 30)
        .await
        .expect("activation delivers");
    let order_id = Uuid::parse_str(&order_id).expect("order id");
    let reference = attempt_reference(order_id, 1);
    (
        Auction {
            order_id,
            aggregate,
            seller,
            winner,
        },
        reference,
    )
}

async fn reservation_expired_event_count(pool: &PgPool, aggregate: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM events \
         WHERE aggregate_id = $1 AND kind = 'inventory.reservation_expired'",
    )
    .bind(aggregate)
    .fetch_one(pool)
    .await
    .expect("reservation_expired event count")
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn expired_unswept_reacquirable_auction_reservation_routes_bitcoin_through_late_money_to_paid(
    pool: PgPool,
) {
    // Verified Paykit Bitcoin settlement arriving after `expires_at` while
    // `expire_due_reservations` has not run yet must materialize the overdue
    // reservation lapse once (`inventory.reservation_expired`) and route
    // through `apply_late_money` identically to a swept reservation,
    // reacquiring the free unit and confirming the order once.
    let (btc_app, paykit) = test_app_with_payments(pool.clone()).await;
    let (btc_auction, reference) = bound_bitcoin_auction(&btc_app, &paykit).await;
    let btc_expiry = reservation_expiry(&pool, &btc_auction).await;
    let total_sats: i64 = sqlx::query_scalar("SELECT paykit_total_sats FROM orders WHERE id = $1")
        .bind(btc_auction.order_id)
        .fetch_one(&pool)
        .await
        .expect("paykit_total_sats");
    let btc_after = btc_expiry + chrono::Duration::seconds(1);
    btc_app.clock.set(btc_after);

    paykit.set_status(
        &reference,
        bitcoin_status_v2(
            "confirmed",
            true,
            "exclusive",
            Some(OBSERVED_TXID),
            Some(total_sats as u64),
            Some(2),
        ),
    );
    assert!(poll_now(&btc_app, btc_after).await >= 1);

    paid_once_assertions(
        &order_payment(&pool, &btc_auction).await,
        listing_quantities(&pool, &btc_auction).await,
        &reservation_status(&pool, &btc_auction).await,
        receipts(&pool, &btc_auction).await,
    );
    assert_eq!(
        reservation_expired_event_count(&pool, &btc_auction.aggregate).await,
        1,
        "expired-unswept reservation must record lapse before late-money reacquire"
    );
    assert_eq!(
        expire_due_reservations(&pool, btc_after + chrono::Duration::hours(2))
            .await
            .expect("subsequent sweep"),
        0
    );
    let (req_state, observed_sats, has_obs): (Option<String>, Option<i64>, bool) = sqlx::query_as(
        "SELECT paykit_request_state, paykit_observed_sats, paykit_observation IS NOT NULL \
         FROM orders WHERE id = $1",
    )
    .bind(btc_auction.order_id)
    .fetch_one(&pool)
    .await
    .expect("durable observation");
    assert_eq!(req_state.as_deref(), Some("confirmed"));
    assert_eq!(observed_sats, Some(total_sats));
    assert!(has_obs);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn expired_unswept_reacquirable_auction_reservation_routes_paypal_through_late_money_to_paid(
    pool: PgPool,
) {
    // Verified PayPal IPN arriving after `expires_at` while unswept must
    // materialize the overdue lapse once and route through `apply_late_money`
    // identically to a swept reservation, confirming the order once and
    // keeping durable gateway facts.
    let (fiat_app, _paykit, _ipn) = test_app_with_payments_and_ipn(pool.clone()).await;
    let (fiat_auction, gross) = bound_paypal_auction(&fiat_app).await;
    let fiat_expiry = reservation_expiry(&pool, &fiat_auction).await;
    let fiat_after = fiat_expiry + chrono::Duration::seconds(1);
    fiat_app.clock.set(fiat_after);

    post_ipn(&fiat_app, &fiat_auction, &gross).await;
    paid_once_assertions(
        &order_payment(&pool, &fiat_auction).await,
        listing_quantities(&pool, &fiat_auction).await,
        &reservation_status(&pool, &fiat_auction).await,
        receipts(&pool, &fiat_auction).await,
    );
    assert_eq!(
        reservation_expired_event_count(&pool, &fiat_auction.aggregate).await,
        1
    );
    assert_eq!(
        expire_due_reservations(&pool, fiat_after + chrono::Duration::hours(2))
            .await
            .expect("subsequent sweep"),
        0
    );
    assert_gateway_fiat_provenance(&fiat_app, &fiat_auction, PAYPAL_TXN_ID).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn expired_unswept_unreacquirable_auction_reservation_routes_bitcoin_to_refund_required(
    pool: PgPool,
) {
    // Verified Paykit Bitcoin settlement arriving after `expires_at` while
    // unswept when the listing can no longer be reacquired (recreated after order)
    // must materialize the lapse once, return the held unit, preserve durable
    // payment observation, and route to `refund_required`.
    let (btc_app, paykit) = test_app_with_payments(pool.clone()).await;
    let (btc_auction, reference) = bound_bitcoin_auction(&btc_app, &paykit).await;
    let btc_expiry = reservation_expiry(&pool, &btc_auction).await;
    let total_sats: i64 = sqlx::query_scalar("SELECT paykit_total_sats FROM orders WHERE id = $1")
        .bind(btc_auction.order_id)
        .fetch_one(&pool)
        .await
        .expect("paykit_total_sats");
    let btc_after = btc_expiry + chrono::Duration::seconds(1);
    btc_app.clock.set(btc_after);

    sqlx::query("UPDATE listings SET recreated_at = $2 WHERE aggregate_id = $1")
        .bind(&btc_auction.aggregate)
        .bind(btc_after)
        .execute(&pool)
        .await
        .expect("mark listing recreated so reacquire fails");

    paykit.set_status(
        &reference,
        bitcoin_status_v2(
            "confirmed",
            true,
            "exclusive",
            Some(OBSERVED_TXID),
            Some(total_sats as u64),
            Some(2),
        ),
    );
    assert!(poll_now(&btc_app, btc_after).await >= 1);

    let (o_state, cancel_reason, p_state, review_reason) = order_payment(&pool, &btc_auction).await;
    assert_eq!(o_state, "cancelled");
    assert_eq!(cancel_reason.as_deref(), Some("payment window elapsed"));
    assert_eq!(p_state, "manual_review");
    assert_eq!(review_reason.as_deref(), Some("refund_required"));
    assert_eq!(receipts(&pool, &btc_auction).await, 0);
    assert_eq!(
        reservation_status(&pool, &btc_auction).await,
        "expired",
        "expired-unswept reservation must be marked expired, not converted"
    );
    assert_eq!(
        listing_quantities(&pool, &btc_auction).await,
        (1, 0, 0),
        "held unit returned to available once"
    );
    assert_eq!(
        expire_due_reservations(&pool, btc_after + chrono::Duration::hours(2))
            .await
            .expect("subsequent sweep"),
        0,
        "subsequent reservation sweep must be a safe no-op"
    );
    assert_eq!(listing_quantities(&pool, &btc_auction).await, (1, 0, 0));

    let (req_state, observed_sats, has_obs): (Option<String>, Option<i64>, bool) = sqlx::query_as(
        "SELECT paykit_request_state, paykit_observed_sats, paykit_observation IS NOT NULL \
             FROM orders WHERE id = $1",
    )
    .bind(btc_auction.order_id)
    .fetch_one(&pool)
    .await
    .expect("durable observation");
    assert_eq!(req_state.as_deref(), Some("confirmed"));
    assert_eq!(observed_sats, Some(total_sats));
    assert!(has_obs, "durable paykit_observation must not be discarded");
    let entered_at: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT manual_review_entered_at FROM payments WHERE order_id = $1")
            .bind(btc_auction.order_id)
            .fetch_one(&pool)
            .await
            .expect("manual_review_entered_at");
    assert_eq!(entered_at, Some(btc_after));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn expired_unswept_unreacquirable_auction_reservation_routes_paypal_to_refund_required(
    pool: PgPool,
) {
    // Verified PayPal IPN arriving after `expires_at` while unswept when the
    // listing can no longer be reacquired must expire the reservation once,
    // keep durable gateway txn, and enter `refund_required`.
    let (fiat_app, _paykit, _ipn) = test_app_with_payments_and_ipn(pool.clone()).await;
    let (fiat_auction, gross) = bound_paypal_auction(&fiat_app).await;
    let fiat_expiry = reservation_expiry(&pool, &fiat_auction).await;
    let fiat_after = fiat_expiry + chrono::Duration::seconds(1);
    fiat_app.clock.set(fiat_after);

    sqlx::query("UPDATE listings SET recreated_at = $2 WHERE aggregate_id = $1")
        .bind(&fiat_auction.aggregate)
        .bind(fiat_after)
        .execute(&pool)
        .await
        .expect("mark listing recreated so reacquire fails");

    post_ipn(&fiat_app, &fiat_auction, &gross).await;
    let (o_state, cancel_reason, p_state, review_reason) =
        order_payment(&pool, &fiat_auction).await;
    assert_eq!(o_state, "cancelled");
    assert_eq!(cancel_reason.as_deref(), Some("payment window elapsed"));
    assert_eq!(p_state, "manual_review");
    assert_eq!(review_reason.as_deref(), Some("refund_required"));
    assert_eq!(receipts(&pool, &fiat_auction).await, 0);
    assert_eq!(reservation_status(&pool, &fiat_auction).await, "expired");
    assert_eq!(listing_quantities(&pool, &fiat_auction).await, (1, 0, 0));
    assert_eq!(
        expire_due_reservations(&pool, fiat_after + chrono::Duration::hours(2))
            .await
            .expect("subsequent sweep"),
        0
    );
    let entered_at: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT manual_review_entered_at FROM payments WHERE order_id = $1")
            .bind(fiat_auction.order_id)
            .fetch_one(&pool)
            .await
            .expect("fiat manual_review_entered_at");
    assert_eq!(entered_at, Some(fiat_after));
    assert_gateway_fiat_provenance(&fiat_app, &fiat_auction, PAYPAL_TXN_ID).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn expired_unswept_auction_underpayment_materializes_lapse_without_trapping_reservation(
    pool: PgPool,
) {
    // A 1-sat underpayment arriving after `expires_at` while unswept must
    // materialize the overdue reservation lapse BEFORE entering `manual_review`
    // (`amount_mismatch`) so `expiry.rs`'s manual_review exclusion cannot trap
    // an already-expired reservation active.
    let (btc_app, paykit) = test_app_with_payments(pool.clone()).await;
    let (btc_auction, reference) = bound_bitcoin_auction(&btc_app, &paykit).await;
    let btc_expiry = reservation_expiry(&pool, &btc_auction).await;
    let btc_after = btc_expiry + chrono::Duration::seconds(1);
    btc_app.clock.set(btc_after);

    paykit.set_status(
        &reference,
        bitcoin_status_v2(
            "confirmed",
            false,
            "exclusive",
            Some(OBSERVED_TXID),
            Some(1),
            Some(2),
        ),
    );
    assert!(poll_now(&btc_app, btc_after).await >= 1);

    let (_o_state, _reason, p_state, review_reason) = order_payment(&pool, &btc_auction).await;
    assert_eq!(p_state, "manual_review");
    assert_eq!(review_reason.as_deref(), Some("amount_mismatch"));
    assert_eq!(receipts(&pool, &btc_auction).await, 0);
    assert_eq!(
        reservation_status(&pool, &btc_auction).await,
        "expired",
        "underpayment after expiry must not trap an active reservation"
    );
    assert_eq!(listing_quantities(&pool, &btc_auction).await, (1, 0, 0));
    assert_eq!(
        expire_due_reservations(&pool, btc_after + chrono::Duration::hours(2))
            .await
            .expect("subsequent sweep"),
        0
    );
    let (observed_sats, has_obs, entered_at): (Option<i64>, bool, Option<DateTime<Utc>>) =
        sqlx::query_as(
            "SELECT o.paykit_observed_sats, o.paykit_observation IS NOT NULL, \
                    p.manual_review_entered_at \
             FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
        )
        .bind(btc_auction.order_id)
        .fetch_one(&pool)
        .await
        .expect("underpayment facts");
    assert_eq!(observed_sats, Some(1));
    assert!(has_obs);
    assert_eq!(entered_at, Some(btc_after));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn expired_unswept_auction_reservation_rejects_unverified_sandbox_advance(pool: PgPool) {
    // Unverified sandbox `payment.sandbox_advance` on an expired-unswept
    // auction order must reject direct conversion with `auction_window_ended`
    // and commit zero state changes.
    let sandbox_app = test_app(pool.clone()).await;
    let sb_seller = new_actor(&sandbox_app).await;
    let sb_winner = new_actor(&sandbox_app).await;
    let (sb_order_id, sb_agg) =
        auction_winning_order(&sandbox_app, &sb_seller, &sb_winner, 7).await;
    let sb_order_uuid = Uuid::parse_str(&sb_order_id).expect("uuid");
    let sb_payment_id: Uuid = sqlx::query_scalar("SELECT id FROM payments WHERE order_id = $1")
        .bind(sb_order_uuid)
        .fetch_one(&pool)
        .await
        .expect("sb payment id");
    let sb_expiry: DateTime<Utc> = sqlx::query_scalar(
        "SELECT expires_at FROM reservations WHERE listing_aggregate_id = $1 AND buyer_pubky = $2",
    )
    .bind(&sb_agg)
    .bind(&sb_winner.pubky)
    .fetch_one(&pool)
    .await
    .expect("sb expiry");
    sandbox_app
        .clock
        .set(sb_expiry + chrono::Duration::seconds(1));

    let (status, body) = execute(
        &sandbox_app,
        &sb_winner.token,
        &payment_command(&sb_payment_id.to_string(), 1, "confirmed", 1, 91_001),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "sandbox confirm: {body}");
    assert_eq!(body["error"]["reason"], json!("auction_window_ended"));
    let sb_res_status: String = sqlx::query_scalar(
        "SELECT status FROM reservations WHERE listing_aggregate_id = $1 AND buyer_pubky = $2",
    )
    .bind(&sb_agg)
    .bind(&sb_winner.pubky)
    .fetch_one(&pool)
    .await
    .expect("sb reservation status");
    assert_eq!(sb_res_status, "active");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn auction_reservation_lock_wait_crossing_expiry_routes_reacquirable_bitcoin_to_paid(
    pool: PgPool,
) {
    // Paykit Bitcoin settlement starting before `expires_at` and blocking on
    // `reservations FOR UPDATE` while the injected clock crosses `expires_at`
    // must materialize the lapse (`inventory.reservation_expired`) and route
    // through `apply_late_money` to reacquire the free unit once at post-lock time.
    let (btc_app, paykit) = test_app_with_payments(pool.clone()).await;
    let (btc_auction, reference) = bound_bitcoin_auction(&btc_app, &paykit).await;
    let btc_expiry = reservation_expiry(&pool, &btc_auction).await;
    assert!(btc_app.clock.now() < btc_expiry);
    let total_sats: i64 = sqlx::query_scalar("SELECT paykit_total_sats FROM orders WHERE id = $1")
        .bind(btc_auction.order_id)
        .fetch_one(&pool)
        .await
        .expect("paykit_total_sats");
    paykit.set_status(
        &reference,
        bitcoin_status_v2(
            "confirmed",
            true,
            "exclusive",
            Some(OBSERVED_TXID),
            Some(total_sats as u64),
            Some(2),
        ),
    );

    let mut blocker_tx = pool.begin().await.expect("btc reservation lock tx");
    let _: Uuid = sqlx::query_scalar(
        "SELECT id FROM reservations \
         WHERE listing_aggregate_id = $1 AND buyer_pubky = $2 AND status = 'active' FOR UPDATE",
    )
    .bind(&btc_auction.aggregate)
    .bind(&btc_auction.winner.pubky)
    .fetch_one(&mut *blocker_tx)
    .await
    .expect("lock active reservation");

    let poll_state = btc_app.state.clone();
    let pre_lock_now = btc_app.clock.now();
    let poll_task = tokio::spawn(async move {
        let client = poll_state
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref())
            .expect("paykit client");
        marketplace_service::workers::verify_due_paykit_payments(&poll_state, client, pre_lock_now)
            .await
            .expect("paykit poll runs")
    });

    wait_for_auction_lock_waiter(&pool).await;
    let btc_post_lock_now = btc_expiry + chrono::Duration::seconds(60);
    btc_app.clock.set(btc_post_lock_now);
    blocker_tx
        .rollback()
        .await
        .expect("release reservation lock");

    assert!(poll_task.await.expect("poll task joins") >= 1);
    paid_once_assertions(
        &order_payment(&pool, &btc_auction).await,
        listing_quantities(&pool, &btc_auction).await,
        &reservation_status(&pool, &btc_auction).await,
        receipts(&pool, &btc_auction).await,
    );
    assert_eq!(
        reservation_expired_event_count(&pool, &btc_auction.aggregate).await,
        1
    );
    assert_eq!(
        expire_due_reservations(&pool, btc_post_lock_now + chrono::Duration::hours(2))
            .await
            .expect("sweep after lock-crossing late confirm"),
        0
    );
    let payment_updated_at: DateTime<Utc> =
        sqlx::query_scalar("SELECT updated_at FROM payments WHERE order_id = $1")
            .bind(btc_auction.order_id)
            .fetch_one(&pool)
            .await
            .expect("payment updated_at");
    assert_eq!(payment_updated_at, btc_post_lock_now);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn auction_reservation_lock_wait_crossing_expiry_routes_unreacquirable_bitcoin_to_refund_required(
    pool: PgPool,
) {
    // Paykit Bitcoin settlement starting before `expires_at` and blocking on
    // `reservations FOR UPDATE` while the injected clock crosses `expires_at`
    // and the listing was recreated must reject direct conversion, expire the
    // reservation once, preserve durable observation, and enter `refund_required`.
    let (btc_app, paykit) = test_app_with_payments(pool.clone()).await;
    let (btc_auction, reference) = bound_bitcoin_auction(&btc_app, &paykit).await;
    let btc_expiry = reservation_expiry(&pool, &btc_auction).await;
    assert!(btc_app.clock.now() < btc_expiry);
    let total_sats: i64 = sqlx::query_scalar("SELECT paykit_total_sats FROM orders WHERE id = $1")
        .bind(btc_auction.order_id)
        .fetch_one(&pool)
        .await
        .expect("paykit_total_sats");
    paykit.set_status(
        &reference,
        bitcoin_status_v2(
            "confirmed",
            true,
            "exclusive",
            Some(OBSERVED_TXID),
            Some(total_sats as u64),
            Some(2),
        ),
    );

    let mut blocker_tx = pool.begin().await.expect("btc reservation lock tx");
    let _: Uuid = sqlx::query_scalar(
        "SELECT id FROM reservations \
         WHERE listing_aggregate_id = $1 AND buyer_pubky = $2 AND status = 'active' FOR UPDATE",
    )
    .bind(&btc_auction.aggregate)
    .bind(&btc_auction.winner.pubky)
    .fetch_one(&mut *blocker_tx)
    .await
    .expect("lock active reservation");

    let poll_state = btc_app.state.clone();
    let pre_lock_now = btc_app.clock.now();
    let poll_task = tokio::spawn(async move {
        let client = poll_state
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref())
            .expect("paykit client");
        marketplace_service::workers::verify_due_paykit_payments(&poll_state, client, pre_lock_now)
            .await
            .expect("paykit poll runs")
    });

    wait_for_auction_lock_waiter(&pool).await;
    let btc_post_lock_now = btc_expiry + chrono::Duration::seconds(60);
    sqlx::query("UPDATE listings SET recreated_at = $2 WHERE aggregate_id = $1")
        .bind(&btc_auction.aggregate)
        .bind(btc_post_lock_now)
        .execute(&mut *blocker_tx)
        .await
        .expect("mark listing recreated before releasing reservation lock");
    btc_app.clock.set(btc_post_lock_now);
    blocker_tx
        .commit()
        .await
        .expect("commit listing delete and release reservation lock");

    assert!(poll_task.await.expect("poll task joins") >= 1);
    let (o_state, _, p_state, review_reason) = order_payment(&pool, &btc_auction).await;
    assert_eq!(o_state, "cancelled");
    assert_eq!(p_state, "manual_review");
    assert_eq!(review_reason.as_deref(), Some("refund_required"));
    assert_eq!(receipts(&pool, &btc_auction).await, 0);
    assert_eq!(reservation_status(&pool, &btc_auction).await, "expired");
    assert_eq!(listing_quantities(&pool, &btc_auction).await, (1, 0, 0));
    assert_eq!(
        expire_due_reservations(&pool, btc_post_lock_now + chrono::Duration::hours(2))
            .await
            .expect("sweep after lock-crossing expiry"),
        0
    );
    let (obs_sats, has_obs, entered_at): (Option<i64>, bool, Option<DateTime<Utc>>) =
        sqlx::query_as(
            "SELECT o.paykit_observed_sats, o.paykit_observation IS NOT NULL, \
                    p.manual_review_entered_at \
             FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
        )
        .bind(btc_auction.order_id)
        .fetch_one(&pool)
        .await
        .expect("btc post-lock observation");
    assert_eq!(obs_sats, Some(total_sats));
    assert!(has_obs);
    assert_eq!(entered_at, Some(btc_post_lock_now));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn auction_reservation_lock_wait_crossing_expiry_routes_reacquirable_paypal_to_paid(
    pool: PgPool,
) {
    // Verified PayPal IPN starting before `expires_at` and blocking on
    // `reservations FOR UPDATE` while the injected clock crosses `expires_at`
    // must materialize the lapse and confirm once via `apply_late_money`.
    let (fiat_app, _paykit, _ipn) = test_app_with_payments_and_ipn(pool.clone()).await;
    let (fiat_auction, gross) = bound_paypal_auction(&fiat_app).await;
    let fiat_expiry = reservation_expiry(&pool, &fiat_auction).await;
    assert!(fiat_app.clock.now() < fiat_expiry);

    let mut blocker_tx = pool.begin().await.expect("fiat reservation lock tx");
    let _: Uuid = sqlx::query_scalar(
        "SELECT id FROM reservations \
         WHERE listing_aggregate_id = $1 AND buyer_pubky = $2 AND status = 'active' FOR UPDATE",
    )
    .bind(&fiat_auction.aggregate)
    .bind(&fiat_auction.winner.pubky)
    .fetch_one(&mut *blocker_tx)
    .await
    .expect("lock fiat active reservation");

    let fiat_router = fiat_app.router.clone();
    let fiat_body = ipn_body(fiat_auction.order_id, &gross);
    let ipn_task =
        tokio::spawn(
            async move { send_bytes(fiat_router, "POST", "/v0/paypal/ipn", fiat_body).await },
        );

    wait_for_auction_lock_waiter(&pool).await;
    let fiat_post_lock_now = fiat_expiry + chrono::Duration::seconds(60);
    fiat_app.clock.set(fiat_post_lock_now);
    blocker_tx
        .rollback()
        .await
        .expect("release fiat reservation lock");

    let (status, _) = ipn_task.await.expect("fiat ipn task joins");
    assert_eq!(status, StatusCode::OK);
    paid_once_assertions(
        &order_payment(&pool, &fiat_auction).await,
        listing_quantities(&pool, &fiat_auction).await,
        &reservation_status(&pool, &fiat_auction).await,
        receipts(&pool, &fiat_auction).await,
    );
    assert_eq!(
        reservation_expired_event_count(&pool, &fiat_auction.aggregate).await,
        1
    );
    assert_eq!(
        expire_due_reservations(&pool, fiat_post_lock_now + chrono::Duration::hours(2))
            .await
            .expect("sweep after fiat lock-crossing late confirm"),
        0
    );
    let payment_updated_at: DateTime<Utc> =
        sqlx::query_scalar("SELECT updated_at FROM payments WHERE order_id = $1")
            .bind(fiat_auction.order_id)
            .fetch_one(&pool)
            .await
            .expect("fiat payment updated_at");
    assert_eq!(payment_updated_at, fiat_post_lock_now);
    assert_gateway_fiat_provenance(&fiat_app, &fiat_auction, PAYPAL_TXN_ID).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn auction_reservation_lock_wait_crossing_expiry_routes_unreacquirable_paypal_to_refund_required(
    pool: PgPool,
) {
    // Verified PayPal IPN starting before `expires_at` and blocking on
    // `reservations FOR UPDATE` while the injected clock crosses `expires_at`
    // and the listing was recreated must enter `refund_required` at post-lock time.
    let (fiat_app, _paykit, _ipn) = test_app_with_payments_and_ipn(pool.clone()).await;
    let (fiat_auction, gross) = bound_paypal_auction(&fiat_app).await;
    let fiat_expiry = reservation_expiry(&pool, &fiat_auction).await;
    assert!(fiat_app.clock.now() < fiat_expiry);

    let mut blocker_tx = pool.begin().await.expect("fiat reservation lock tx");
    let _: Uuid = sqlx::query_scalar(
        "SELECT id FROM reservations \
         WHERE listing_aggregate_id = $1 AND buyer_pubky = $2 AND status = 'active' FOR UPDATE",
    )
    .bind(&fiat_auction.aggregate)
    .bind(&fiat_auction.winner.pubky)
    .fetch_one(&mut *blocker_tx)
    .await
    .expect("lock fiat active reservation");

    let fiat_router = fiat_app.router.clone();
    let fiat_body = ipn_body(fiat_auction.order_id, &gross);
    let ipn_task =
        tokio::spawn(
            async move { send_bytes(fiat_router, "POST", "/v0/paypal/ipn", fiat_body).await },
        );

    wait_for_auction_lock_waiter(&pool).await;
    let fiat_post_lock_now = fiat_expiry + chrono::Duration::seconds(60);
    sqlx::query("UPDATE listings SET recreated_at = $2 WHERE aggregate_id = $1")
        .bind(&fiat_auction.aggregate)
        .bind(fiat_post_lock_now)
        .execute(&mut *blocker_tx)
        .await
        .expect("mark listing recreated before releasing reservation lock");
    fiat_app.clock.set(fiat_post_lock_now);
    blocker_tx
        .commit()
        .await
        .expect("commit listing delete and release fiat reservation lock");

    let (status, _) = ipn_task.await.expect("fiat ipn task joins");
    assert_eq!(status, StatusCode::OK);
    let (o_state, _, p_state, review_reason) = order_payment(&pool, &fiat_auction).await;
    assert_eq!(o_state, "cancelled");
    assert_eq!(p_state, "manual_review");
    assert_eq!(review_reason.as_deref(), Some("refund_required"));
    assert_eq!(receipts(&pool, &fiat_auction).await, 0);
    assert_eq!(reservation_status(&pool, &fiat_auction).await, "expired");
    assert_eq!(listing_quantities(&pool, &fiat_auction).await, (1, 0, 0));
    assert_eq!(
        expire_due_reservations(&pool, fiat_post_lock_now + chrono::Duration::hours(2))
            .await
            .expect("sweep after fiat lock-crossing expiry"),
        0
    );
    let entered_at: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT manual_review_entered_at FROM payments WHERE order_id = $1")
            .bind(fiat_auction.order_id)
            .fetch_one(&pool)
            .await
            .expect("fiat post-lock manual_review_entered_at");
    assert_eq!(entered_at, Some(fiat_post_lock_now));
    assert_gateway_fiat_provenance(&fiat_app, &fiat_auction, PAYPAL_TXN_ID).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn shared_manual_late_detection_on_expired_unswept_auction_persists_observation_and_allows_sweep(
    pool: PgPool,
) {
    // Unconfirmed `detected` observation on a `shared_manual` auction order
    // whose reservation is expired-but-unswept must persist `detected` display
    // state and durable observation facts (`txid`, `observed_sats`,
    // `observed_at`) without entering `awaiting_seller_confirmation` and
    // without extending or blocking `expire_due_reservations`.
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let (auction, reference) = bound_shared_manual_bitcoin_auction(&app, &paykit).await;
    let expiry = reservation_expiry(&pool, &auction).await;
    let total_sats: i64 = sqlx::query_scalar("SELECT paykit_total_sats FROM orders WHERE id = $1")
        .bind(auction.order_id)
        .fetch_one(&pool)
        .await
        .expect("paykit_total_sats");
    let after = expiry + chrono::Duration::seconds(5);
    app.clock.set(after);

    paykit.set_status(
        &reference,
        bitcoin_status_v2(
            "detected",
            true,
            "shared_manual",
            Some(OBSERVED_TXID),
            Some(total_sats as u64),
            Some(0),
        ),
    );
    let _ = poll_now(&app, after).await;

    let (req_state, seller_entered, obs): (
        Option<String>,
        Option<DateTime<Utc>>,
        Option<serde_json::Value>,
    ) = sqlx::query_as(
        "SELECT paykit_request_state, paykit_seller_confirmation_entered_at, paykit_observation \
         FROM orders WHERE id = $1",
    )
    .bind(auction.order_id)
    .fetch_one(&pool)
    .await
    .expect("order detected observation");
    assert_eq!(req_state.as_deref(), Some("detected"));
    assert!(
        seller_entered.is_none(),
        "late detection must not enter awaiting_seller_confirmation"
    );
    let obs = obs.expect("late detection observation must be persisted");
    assert_eq!(obs["state"], json!("detected"));
    assert_eq!(obs["txid"], json!(OBSERVED_TXID));
    assert_eq!(obs["observed_sats"], json!(total_sats));
    assert_eq!(
        reservation_expiry(&pool, &auction).await,
        expiry,
        "expired reservation must not be extended by late detection"
    );
    assert_eq!(reservation_status(&pool, &auction).await, "active");

    assert_eq!(
        expire_due_reservations(&pool, after)
            .await
            .expect("sweep expires overdue reservation"),
        1
    );
    assert_eq!(reservation_status(&pool, &auction).await, "expired");
    assert_eq!(listing_quantities(&pool, &auction).await, (1, 0, 0));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn shared_manual_auction_seller_confirm_succeeds_in_pre_reaper_gap(pool: PgPool) {
    // An auction order that validly entered `awaiting_seller_confirmation`
    // in-window has its active winning reservation preserved by `expiry.rs`.
    // If seller confirmation arrives after the 24-hour seller deadline before
    // `route_due_seller_confirmation_windows` runs, winning the CAS completes
    // the order cleanly rather than failing with `auction_window_ended`.
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let (auction, reference) = bound_shared_manual_bitcoin_auction(&app, &paykit).await;
    let total_sats: i64 = sqlx::query_scalar("SELECT paykit_total_sats FROM orders WHERE id = $1")
        .bind(auction.order_id)
        .fetch_one(&pool)
        .await
        .expect("paykit_total_sats");
    paykit.set_status(
        &reference,
        bitcoin_status_v2(
            "detected",
            true,
            "shared_manual",
            Some(OBSERVED_TXID),
            Some(total_sats as u64),
            Some(0),
        ),
    );
    let entry_now = app.clock.now();
    assert!(poll_now(&app, entry_now).await >= 1);

    let deadline: DateTime<Utc> =
        sqlx::query_scalar("SELECT paykit_seller_confirmation_deadline FROM orders WHERE id = $1")
            .bind(auction.order_id)
            .fetch_one(&pool)
            .await
            .expect("seller deadline");
    let pre_reaper_now = deadline + chrono::Duration::seconds(60);
    app.clock.set(pre_reaper_now);
    assert_eq!(
        expire_due_reservations(&pool, pre_reaper_now)
            .await
            .expect("expiry preserves awaiting_seller_confirmation reservation"),
        0
    );

    let (status, body) = confirm_call(
        &app,
        &auction.seller.token,
        &auction.order_id.to_string(),
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "pre-reaper seller confirm: {body}");
    paid_once_assertions(
        &order_payment(&pool, &auction).await,
        listing_quantities(&pool, &auction).await,
        &reservation_status(&pool, &auction).await,
        receipts(&pool, &auction).await,
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn refunding_lapsed_auction_leaves_same_buyers_second_reservation_active(pool: PgPool) {
    // Once a winning auction hold expires and is swept, the same buyer can
    // create a separate `inventory.reserve` on the same listing (also with
    // `offer_award_id IS NULL`). Late-money `refund_required` and refund
    // resolution on the old auction order must bind strictly to the auction
    // close's reservation ID (`events.command_id` on `order.created`), leaving
    // the second reservation active and its unit held (not returned to
    // available stock) and not shielding it from its own expiry sweep.
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let (auction, reference) = bound_bitcoin_auction(&app, &paykit).await;

    let first_res_id: Uuid = sqlx::query_scalar(
        "SELECT command_id FROM events \
         WHERE aggregate_id = $1 AND revision = 1 AND kind = 'order.created'",
    )
    .bind(format!("order:{}", auction.order_id))
    .fetch_one(&pool)
    .await
    .expect("auction order.created command_id");
    let first_expiry: DateTime<Utc> =
        sqlx::query_scalar("SELECT expires_at FROM reservations WHERE id = $1")
            .bind(first_res_id)
            .fetch_one(&pool)
            .await
            .expect("first reservation expiry");
    let after_first = first_expiry + chrono::Duration::seconds(1);
    app.clock.set(after_first);
    assert_eq!(
        expire_due_reservations(&pool, after_first).await.unwrap(),
        1
    );
    assert_eq!(listing_quantities(&pool, &auction).await, (1, 0, 0));

    // Same buyer creates a separate `inventory.reserve` on the same listing.
    let listing_rev: i64 =
        sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
            .bind(&auction.aggregate)
            .fetch_one(&pool)
            .await
            .expect("listing server_revision");
    let mut reserve_cmd = reserve_command(&auction.seller.pubky, 77, 1, listing_rev);
    reserve_cmd["aggregate_id"] = json!(auction.aggregate);
    let second_res_id = Uuid::parse_str(
        reserve_cmd["command_id"]
            .as_str()
            .expect("reserve command_id"),
    )
    .expect("uuid");
    assert_ne!(second_res_id, first_res_id);
    let (status, body) = execute(&app, &auction.winner.token, &reserve_cmd).await;
    assert_eq!(status, StatusCode::OK, "second reserve failed: {body}");
    assert_eq!(listing_quantities(&pool, &auction).await, (0, 1, 0));

    // Late Bitcoin payment arrives for the old auction order: the unit is held
    // by the second reservation, so the old auction enters `refund_required`
    // without touching the second reservation.
    let total_sats: i64 = sqlx::query_scalar("SELECT paykit_total_sats FROM orders WHERE id = $1")
        .bind(auction.order_id)
        .fetch_one(&pool)
        .await
        .expect("paykit_total_sats");
    paykit.set_status(
        &reference,
        bitcoin_status_v2(
            "confirmed",
            true,
            "exclusive",
            Some(OBSERVED_TXID),
            Some(total_sats as u64),
            Some(2),
        ),
    );
    let poll_at = after_first + chrono::Duration::seconds(10);
    app.clock.set(poll_at);
    assert!(poll_now(&app, poll_at).await >= 1);

    let (o_state, _reason, p_state, review_reason) = order_payment(&pool, &auction).await;
    assert_eq!(o_state, "cancelled");
    assert_eq!(p_state, "manual_review");
    assert_eq!(review_reason.as_deref(), Some("refund_required"));
    assert_eq!(receipts(&pool, &auction).await, 0);

    let first_status: String = sqlx::query_scalar("SELECT status FROM reservations WHERE id = $1")
        .bind(first_res_id)
        .fetch_one(&pool)
        .await
        .expect("first reservation status");
    let second_status: String = sqlx::query_scalar("SELECT status FROM reservations WHERE id = $1")
        .bind(second_res_id)
        .fetch_one(&pool)
        .await
        .expect("second reservation status");
    assert_eq!(first_status, "expired");
    assert_eq!(
        second_status, "active",
        "refund_required on old auction must leave same buyer's second reservation active"
    );
    assert_eq!(
        listing_quantities(&pool, &auction).await,
        (0, 1, 0),
        "second reservation's unit must remain reserved"
    );

    // Resolving the old auction's manual review as refunded also leaves the
    // second reservation untouched.
    let (status, body) = resolve_call(
        &app,
        &auction.seller.token,
        &auction.order_id.to_string(),
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": "tx-refund-second-res" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "refund resolution: {body}");
    let second_status_after_refund: String =
        sqlx::query_scalar("SELECT status FROM reservations WHERE id = $1")
            .bind(second_res_id)
            .fetch_one(&pool)
            .await
            .expect("second reservation status after refund");
    assert_eq!(
        second_status_after_refund, "active",
        "refunding old auction must leave same buyer's second reservation active"
    );
    assert_eq!(listing_quantities(&pool, &auction).await, (0, 1, 0));

    // When the second reservation's own TTL expires, `expire_due_reservations`
    // sweeps it cleanly (never shielded by the old auction order).
    let second_expiry: DateTime<Utc> =
        sqlx::query_scalar("SELECT expires_at FROM reservations WHERE id = $1")
            .bind(second_res_id)
            .fetch_one(&pool)
            .await
            .expect("second reservation expiry");
    assert_eq!(
        expire_due_reservations(&pool, second_expiry + chrono::Duration::seconds(1))
            .await
            .expect("second reservation expires on its own TTL"),
        1
    );
    assert_eq!(listing_quantities(&pool, &auction).await, (1, 0, 0));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn lapsed_auction_bind_confirm_and_expiry_never_substitute_same_buyers_second_reservation(
    pool: PgPool,
) {
    // After a winning auction reservation expires and is swept and the same
    // buyer creates a new active `inventory.reserve` on the listing, neither
    // payment-method bind, nor sandbox confirmation, nor payment-window expiry
    // may bind to or disturb the second reservation.
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let winner = new_actor(&app).await;
    let (order_id_str, aggregate) = auction_winning_order(&app, &seller, &winner, 9).await;
    let order_id = Uuid::parse_str(&order_id_str).expect("order uuid");
    enable_bitcoin(&app, &paykit, &seller).await;

    let first_res_id: Uuid = sqlx::query_scalar(
        "SELECT command_id FROM events \
         WHERE aggregate_id = $1 AND revision = 1 AND kind = 'order.created'",
    )
    .bind(format!("order:{order_id}"))
    .fetch_one(&pool)
    .await
    .expect("auction order.created command_id");
    let first_expiry: DateTime<Utc> =
        sqlx::query_scalar("SELECT expires_at FROM reservations WHERE id = $1")
            .bind(first_res_id)
            .fetch_one(&pool)
            .await
            .expect("first reservation expiry");
    let after_first = first_expiry + chrono::Duration::seconds(1);
    app.clock.set(after_first);
    assert_eq!(
        expire_due_reservations(&pool, after_first).await.unwrap(),
        1
    );

    let listing_rev: i64 =
        sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
            .bind(&aggregate)
            .fetch_one(&pool)
            .await
            .expect("listing server_revision");
    let mut reserve_cmd = reserve_command(&seller.pubky, 88, 1, listing_rev);
    reserve_cmd["aggregate_id"] = json!(aggregate);
    let second_res_id = Uuid::parse_str(
        reserve_cmd["command_id"]
            .as_str()
            .expect("reserve command_id"),
    )
    .expect("uuid");
    let (status, body) = execute(&app, &winner.token, &reserve_cmd).await;
    assert_eq!(status, StatusCode::OK, "second reserve failed: {body}");

    // 1. Binding a payment method on the old auction order must fail with
    //    `auction_window_ended` rather than accepting the second reservation.
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&winner.token),
        &winner_bind_body("bitcoin"),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "bind should fail: {body}");
    assert_eq!(body["error"]["reason"], json!("auction_window_ended"));

    // 2. Sandbox confirmation on the old auction order must also fail closed
    //    without converting the second reservation.
    let payment_id: Uuid = sqlx::query_scalar("SELECT id FROM payments WHERE order_id = $1")
        .bind(order_id)
        .fetch_one(&pool)
        .await
        .expect("payment id");
    let (status, body) = execute(
        &app,
        &winner.token,
        &payment_command(&payment_id.to_string(), 1, "confirmed", 1, 91_009),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "sandbox confirm: {body}");

    // 3. Payment-window expiry sweeps the old auction order even while the
    //    same buyer holds the second active reservation, and leaves the second
    //    reservation active with its unit reserved.
    assert_eq!(
        expire_due_payment_windows(&app.state, after_first)
            .await
            .expect("expire old auction order"),
        1
    );
    let (order_state, payment_state): (String, String) = sqlx::query_as(
        "SELECT o.state, p.state FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .expect("old order state");
    assert_eq!(order_state, "cancelled");
    assert_eq!(payment_state, "expired");

    let second_status: String = sqlx::query_scalar("SELECT status FROM reservations WHERE id = $1")
        .bind(second_res_id)
        .fetch_one(&pool)
        .await
        .expect("second reservation status");
    assert_eq!(second_status, "active");
    let quantities: (i64, i64, i64) = sqlx::query_as(
        "SELECT available_quantity, reserved_quantity, sold_quantity \
         FROM listings WHERE aggregate_id = $1",
    )
    .bind(&aggregate)
    .fetch_one(&pool)
    .await
    .expect("listing quantities");
    assert_eq!(quantities, (0, 1, 0));
}
