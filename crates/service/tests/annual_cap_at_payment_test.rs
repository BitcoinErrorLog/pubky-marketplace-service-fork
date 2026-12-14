//! The EU seller's annual limit where money is taken (legal launch plan C4,
//! LG15). Only paid orders count, so nothing reserves a slot before payment;
//! a Bitcoin payment that would cross 29 sales is refused at payment start,
//! and one already in flight when the last slot goes is sent to manual review
//! at confirmation instead of being marked paid.

mod common;

use axum::http::StatusCode;
use chrono::{DateTime, Duration, Utc};
use common::paykit_review::{enable_bitcoin, poll_now, resolve_call, status_confirmed};
use common::{
    checkout_command_with_id, execute, indexed_command_id, listing_aggregate, new_actor,
    payment_command, register_sat_command, send, spawn_fake_homeserver,
    test_app_with_payments_config, with_shop_homeserver, FakeHomeserver, FakePaykit, TestActor,
    TestApp,
};
use marketplace_service::clock::Clock;
use marketplace_service::config::Config;
use marketplace_service::payments::attempt_reference;
use marketplace_service::workers::drain_outbox;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

struct Placed {
    buyer: TestActor,
    order_id: String,
    payment_id: String,
}

struct Fixture {
    app: TestApp,
    paykit: FakePaykit,
    seller: TestActor,
    buyer_country: &'static str,
    homeserver: FakeHomeserver,
    shop_country: &'static str,
}

async fn seed_eur(pool: &PgPool, now: DateTime<Utc>) {
    for (currency, rate) in [("EUR", "90000"), ("USD", "100000")] {
        for back in 0..3 {
            let accepted = now - Duration::seconds(60 * back);
            let bucket_ts = accepted.timestamp() - accepted.timestamp().rem_euclid(60);
            let bucket = DateTime::from_timestamp(bucket_ts, 0).expect("valid bucket");
            sqlx::query(
                "INSERT INTO fx_rate_samples \
                 (currency, rate, fetched_at, accepted_at, sample_bucket, source) \
                 VALUES ($1, $2::numeric, $3, $3, $4, 'blocktank') \
                 ON CONFLICT DO NOTHING",
            )
            .bind(currency)
            .bind(rate)
            .bind(accepted)
            .bind(bucket)
            .execute(pool)
            .await
            .expect("seed fx sample");
        }
    }
}

async fn fixture(pool: PgPool, country: &'static str, buyer_country: &'static str) -> Fixture {
    let mut config = Config::for_tests();
    config.eu_fence_enabled = true;
    let (app, paykit, _ipn) = test_app_with_payments_config(pool, config).await;
    let homeserver = spawn_fake_homeserver().await;
    let app = with_shop_homeserver(app, &homeserver);
    seed_eur(&app.pool, app.clock.now()).await;
    let seller = new_actor(&app).await;
    homeserver.put_shop_record(&seller.pubky, shop_record(&seller, country, None));
    let (status, body) = execute(
        &app,
        &seller.token,
        &register_sat_command(&seller.pubky, 100),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "register failed: {body}");
    enable_bitcoin(&app, &paykit, &seller).await;
    paykit.set_allocation_mode("exclusive");
    Fixture {
        app,
        paykit,
        seller,
        buyer_country,
        homeserver,
        shop_country: country,
    }
}

fn shop_record(seller: &TestActor, country: &str, confirmed_at: Option<String>) -> Value {
    let mut record = json!({
        "schemaVersion": 1,
        "recordType": "shop",
        "ownerPubky": seller.pubky,
        "name": "Cap Shop",
        "sellerStatus": "private",
        "location": { "countryCode": country },
    });
    if let Some(confirmed_at) = confirmed_at {
        record["sellerStatusConfirmedAt"] = json!(confirmed_at);
    }
    record
}

impl Fixture {
    /// The seller's shop record, with `sellerStatusConfirmedAt` when given.
    fn put_record(&self, confirmed_at: Option<String>) {
        self.homeserver.put_shop_record(
            &self.seller.pubky,
            shop_record(&self.seller, self.shop_country, confirmed_at),
        );
    }

    /// The seller re-confirms now: later than every sale so far, and not in the future.
    fn reconfirm(&self) {
        self.app.clock.advance_seconds(60);
        self.put_record(Some(self.app.clock.now().to_rfc3339()));
        self.app.clock.advance_seconds(60);
    }
}

async fn place(fx: &Fixture, number: u64) -> (StatusCode, Value, Option<Placed>) {
    let buyer = new_actor(&fx.app).await;
    let revision: i64 =
        sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
            .bind(listing_aggregate(&fx.seller.pubky))
            .fetch_one(&fx.app.pool)
            .await
            .expect("listing revision");
    let mut command =
        checkout_command_with_id(&fx.seller.pubky, &indexed_command_id(0x9100, number));
    command["payload"]["lines"][0]["expected_revision"] = json!(revision);
    command["payload"]["buyer_country"] = json!(fx.buyer_country);
    let (status, body) = execute(&fx.app, &buyer.token, &command).await;
    let placed = (status == StatusCode::OK).then(|| Placed {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string(),
        buyer,
    });
    (status, body, placed)
}

async fn placed(fx: &Fixture, number: u64) -> Placed {
    let (status, body, placed) = place(fx, number).await;
    assert_eq!(status, StatusCode::OK, "checkout {number} failed: {body}");
    placed.expect("order placed")
}

/// Brings the seller to `n` paid sales on the sandbox.
async fn paid_sales(fx: &Fixture, n: u64) {
    for number in 1..=n {
        let order = placed(fx, number).await;
        let (code, body) = execute(
            &fx.app,
            &order.buyer.token,
            &payment_command(&order.payment_id, 1, "confirmed", 1, 70_000 + number),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "paying {number}: {body}");
    }
}

async fn bind(fx: &Fixture, order: &Placed) -> (StatusCode, Value) {
    send(
        fx.app.router.clone(),
        "POST",
        &format!("/v0/orders/{}/payment-method", order.order_id),
        Some(&order.buyer.token),
        &json!({ "method": "bitcoin" }),
    )
    .await
}

async fn bind_ok(fx: &Fixture, order: &Placed) -> String {
    let (status, body) = bind(fx, order).await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let client = fx
        .app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&fx.app.pool, client, fx.app.clock.now(), 30)
        .await
        .expect("activation delivers");
    // A refused bind spends its attempt number, so the reference is the latest.
    let order_uuid = Uuid::parse_str(&order.order_id).expect("order uuid");
    let attempt: i32 = sqlx::query_scalar("SELECT paykit_bind_attempt FROM orders WHERE id = $1")
        .bind(order_uuid)
        .fetch_one(&fx.app.pool)
        .await
        .expect("bind attempt");
    attempt_reference(order_uuid, attempt)
}

async fn paid_events(fx: &Fixture) -> i64 {
    common::count(
        &fx.app.pool,
        "SELECT COUNT(*) FROM events WHERE kind = 'payment.confirmed'",
    )
    .await
}

async fn states(fx: &Fixture, order: &Placed) -> (String, String) {
    sqlx::query_as(
        "SELECT o.state, p.state FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(Uuid::parse_str(&order.order_id).expect("order uuid"))
    .fetch_one(&fx.app.pool)
    .await
    .expect("order and payment")
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_payment_that_would_cross_the_limit_goes_to_manual_review_not_to_paid(
    pool: PgPool,
) {
    let fx = fixture(pool, "DE", "DE").await;
    paid_sales(&fx, 27).await;
    // Three orders are open when the last slots go: each passed the order-time
    // check and each can start paying, because only paid sales count.
    let first = placed(&fx, 101).await;
    let second = placed(&fx, 102).await;
    let third = placed(&fx, 103).await;
    let first_reference = bind_ok(&fx, &first).await;
    let second_reference = bind_ok(&fx, &second).await;
    let third_reference = bind_ok(&fx, &third).await;

    // The 28th and 29th payments fit.
    for reference in [&first_reference, &second_reference] {
        fx.paykit
            .set_status(reference, status_confirmed("exclusive", true, 2));
    }
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 2);
    assert_eq!(states(&fx, &first).await.0, "paid");
    assert_eq!(states(&fx, &second).await.0, "paid");
    assert_eq!(paid_events(&fx).await, 29);

    // The third settles on chain after the last slot is gone: the money is
    // real, so the payment is held for review and nothing is marked paid.
    fx.app.clock.advance_seconds(60);
    fx.paykit
        .set_status(&third_reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    let (order_state, payment_state) = states(&fx, &third).await;
    assert_eq!(order_state, "pending_payment");
    assert_eq!(payment_state, "manual_review");
    assert_eq!(paid_events(&fx).await, 29, "no payment.confirmed for it");
    assert_eq!(
        common::count(&fx.app.pool, "SELECT COUNT(*) FROM receipts").await,
        29,
        "no receipt for it"
    );

    // The seller cannot resolve it into a sale: the funds go back.
    let (code, body) = resolve_call(
        &fx.app,
        &fx.seller.token,
        &third.order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(code, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("refund_required"), "{body}");
    assert_eq!(states(&fx, &third).await.1, "manual_review");
    assert_eq!(paid_events(&fx).await, 29);

    // Refunding it is open, and it takes no slot.
    let (code, body) = resolve_call(
        &fx.app,
        &fx.seller.token,
        &third.order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": "refund-0001" }),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(paid_events(&fx).await, 29);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_buyer_is_not_asked_to_pay_a_seller_at_the_limit(pool: PgPool) {
    let fx = fixture(pool, "DE", "DE").await;
    paid_sales(&fx, 28).await;
    let early = placed(&fx, 101).await;
    let late = placed(&fx, 102).await;

    // One more sale reaches the limit; the other order, placed earlier,
    // cannot start a Bitcoin payment any more.
    let reference = bind_ok(&fx, &early).await;
    fx.paykit
        .set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(paid_events(&fx).await, 29);

    let (status, body) = bind(&fx, &late).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["code"],
        json!("SELLER_ANNUAL_LIMIT_REACHED"),
        "{body}"
    );
    assert_eq!(
        body["error"]["reason"],
        json!("annual_sales_limit"),
        "{body}"
    );
    // Nothing was taken or held: the order is still unpaid and unbound.
    let (order_state, payment_state) = states(&fx, &late).await;
    assert_eq!(
        (order_state.as_str(), payment_state.as_str()),
        ("pending_payment", "awaiting_entitlement")
    );
    let method: Option<String> =
        sqlx::query_scalar("SELECT payment_method FROM orders WHERE id = $1")
            .bind(Uuid::parse_str(&late.order_id).expect("order uuid"))
            .fetch_one(&fx.app.pool)
            .await
            .expect("payment method");
    assert_eq!(method, None);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seller_outside_the_eu_has_no_cap_at_payment(pool: PgPool) {
    let fx = fixture(pool, "CH", "US").await;
    paid_sales(&fx, 29).await;
    let thirtieth = placed(&fx, 101).await;
    let reference = bind_ok(&fx, &thirtieth).await;
    fx.paykit
        .set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(states(&fx, &thirtieth).await.0, "paid");
    assert_eq!(paid_events(&fx).await, 30);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_polls_of_two_settled_payments_take_one_last_slot(pool: PgPool) {
    let fx = fixture(pool, "DE", "DE").await;
    paid_sales(&fx, 28).await;
    let first = placed(&fx, 101).await;
    let second = placed(&fx, 102).await;
    let first_reference = bind_ok(&fx, &first).await;
    let second_reference = bind_ok(&fx, &second).await;
    for reference in [&first_reference, &second_reference] {
        fx.paykit
            .set_status(reference, status_confirmed("exclusive", true, 2));
    }

    // Two polls run at the same moment over the same two settled payments.
    let now = fx.app.clock.now();
    let (a, b) = tokio::join!(poll_now(&fx.app, now), poll_now(&fx.app, now));
    assert!(a + b >= 2, "both payments were looked at ({a}, {b})");

    assert_eq!(
        paid_events(&fx).await,
        29,
        "exactly one takes the 29th slot"
    );
    let mut outcomes = vec![states(&fx, &first).await, states(&fx, &second).await];
    outcomes.sort();
    assert_eq!(
        outcomes,
        vec![
            ("paid".to_string(), "confirmed".to_string()),
            ("pending_payment".to_string(), "manual_review".to_string()),
        ]
    );
}

// --- LG18: the private seller's re-confirmation point at payment ------------

async fn confirmed_at_of(fx: &Fixture, order: &Placed) -> Option<DateTime<Utc>> {
    sqlx::query_scalar("SELECT seller_status_confirmed_at FROM orders WHERE id = $1")
        .bind(Uuid::parse_str(&order.order_id).expect("order uuid"))
        .fetch_one(&fx.app.pool)
        .await
        .expect("order row")
}

fn is_reconfirmation_refusal(body: &Value) -> bool {
    body["error"]["code"] == json!("SELLER_UNAVAILABLE_IN_REGION")
        && body["error"]["reason"] == json!("private_seller_reconfirmation_required")
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_confirmation_date_freezes_on_the_order_at_its_payment_start(pool: PgPool) {
    let fx = fixture(pool, "CH", "DE").await;
    let confirmed = fx.app.clock.now() - Duration::days(3);
    fx.put_record(Some(confirmed.to_rfc3339()));
    let first = placed(&fx, 1).await;
    // Not frozen before the payment starts.
    assert_eq!(confirmed_at_of(&fx, &first).await, None);
    bind_ok(&fx, &first).await;
    assert_eq!(confirmed_at_of(&fx, &first).await, Some(confirmed));

    // A later change to the record never moves an order whose payment started.
    fx.put_record(Some((fx.app.clock.now() - Duration::days(1)).to_rfc3339()));
    assert_eq!(confirmed_at_of(&fx, &first).await, Some(confirmed));

    // A date in the future, or none, freezes as none.
    fx.put_record(Some((fx.app.clock.now() + Duration::days(1)).to_rfc3339()));
    let future = placed(&fx, 2).await;
    bind_ok(&fx, &future).await;
    assert_eq!(confirmed_at_of(&fx, &future).await, None);
    fx.put_record(None);
    let none = placed(&fx, 3).await;
    bind_ok(&fx, &none).await;
    assert_eq!(confirmed_at_of(&fx, &none).await, None);

    // An unreadable record freezes none, and the payment still starts.
    let unreadable = placed(&fx, 4).await;
    fx.homeserver.fail_shop_record(&fx.seller.pubky);
    let (status, body) = bind(&fx, &unreadable).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(confirmed_at_of(&fx, &unreadable).await, None);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_buyer_is_not_asked_to_pay_a_private_seller_past_the_reconfirmation_point(pool: PgPool) {
    let fx = fixture(pool, "CH", "DE").await;
    paid_sales(&fx, 28).await;
    let early = placed(&fx, 101).await;
    let late = placed(&fx, 102).await;

    // One more EU sale reaches the point; the order placed earlier cannot
    // start a Bitcoin payment any more.
    let reference = bind_ok(&fx, &early).await;
    fx.paykit
        .set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(paid_events(&fx).await, 29);

    let (status, body) = bind(&fx, &late).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(is_reconfirmation_refusal(&body), "{body}");
    let (order_state, payment_state) = states(&fx, &late).await;
    assert_eq!(
        (order_state.as_str(), payment_state.as_str()),
        ("pending_payment", "awaiting_entitlement")
    );

    // The seller re-confirms: the same order can now start paying, from the
    // new date.
    fx.reconfirm();
    let reference = bind_ok(&fx, &late).await;
    assert!(confirmed_at_of(&fx, &late).await.is_some());
    fx.paykit
        .set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(states(&fx, &late).await.0, "paid");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_already_on_chain_past_the_reconfirmation_point_goes_to_manual_review(pool: PgPool) {
    let fx = fixture(pool, "CH", "DE").await;
    paid_sales(&fx, 27).await;
    let orders = [
        placed(&fx, 101).await,
        placed(&fx, 102).await,
        placed(&fx, 103).await,
    ];
    let mut references = Vec::new();
    for order in &orders {
        references.push(bind_ok(&fx, order).await);
    }
    for reference in &references[..2] {
        fx.paykit
            .set_status(reference, status_confirmed("exclusive", true, 2));
    }
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 2);
    assert_eq!(paid_events(&fx).await, 29);

    // The third settles after the point: real money, so review, not paid.
    fx.app.clock.advance_seconds(60);
    fx.paykit
        .set_status(&references[2], status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(
        states(&fx, &orders[2]).await,
        ("pending_payment".to_string(), "manual_review".to_string())
    );
    assert_eq!(paid_events(&fx).await, 29);
    assert_eq!(
        common::count(&fx.app.pool, "SELECT COUNT(*) FROM receipts").await,
        29
    );

    // The seller cannot resolve it into a sale, even after re-confirming:
    // the date frozen on the order is the one the payment started with.
    fx.reconfirm();
    let (code, body) = resolve_call(
        &fx.app,
        &fx.seller.token,
        &orders[2].order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(code, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("refund_required"), "{body}");
    assert_eq!(paid_events(&fx).await, 29);
    let (code, body) = resolve_call(
        &fx.app,
        &fx.seller.token,
        &orders[2].order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": "refund-0002" }),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_reconfirmation_after_the_payment_started_does_not_release_it(pool: PgPool) {
    let fx = fixture(pool, "CH", "DE").await;
    paid_sales(&fx, 28).await;
    let first = placed(&fx, 101).await;
    let second = placed(&fx, 102).await;
    let first_reference = bind_ok(&fx, &first).await;
    let second_reference = bind_ok(&fx, &second).await;
    fx.paykit
        .set_status(&first_reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(paid_events(&fx).await, 29);

    // The seller re-confirms while the second payment is in flight.
    fx.reconfirm();
    fx.paykit
        .set_status(&second_reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(
        states(&fx, &second).await,
        ("pending_payment".to_string(), "manual_review".to_string())
    );

    // A new order's payment starts from the new date and is taken.
    let fresh = placed(&fx, 103).await;
    let reference = bind_ok(&fx, &fresh).await;
    fx.paykit
        .set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(states(&fx, &fresh).await.0, "paid");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_reconfirmation_point_only_applies_to_sales_to_eu_buyers(pool: PgPool) {
    let fx = fixture(pool, "CH", "US").await;
    paid_sales(&fx, 29).await;
    let thirtieth = placed(&fx, 101).await;
    let reference = bind_ok(&fx, &thirtieth).await;
    fx.paykit
        .set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(states(&fx, &thirtieth).await.0, "paid");
    assert_eq!(paid_events(&fx).await, 30);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_reconfirmation_point_leaves_a_gb_buyers_payment_alone(pool: PgPool) {
    // C3 now covers GB, but the re-confirmation point is part of the DAC7
    // guard (EU-only): the seller's 29 paid sales to EU buyers do not stop a
    // GB buyer from starting or completing a payment.
    let mut fx = fixture(pool, "CH", "DE").await;
    paid_sales(&fx, 28).await;
    let early = placed(&fx, 100).await;
    let late = placed(&fx, 101).await;
    fx.buyer_country = "GB";
    let gb_buyer = placed(&fx, 102).await;

    // One more EU sale reaches the point.
    let reference = bind_ok(&fx, &early).await;
    fx.paykit
        .set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(paid_events(&fx).await, 29);

    let (status, body) = bind(&fx, &late).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(is_reconfirmation_refusal(&body), "{body}");

    let reference = bind_ok(&fx, &gb_buyer).await;
    fx.paykit
        .set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(states(&fx, &gb_buyer).await.0, "paid");
    assert_eq!(paid_events(&fx).await, 30);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn sales_to_gb_buyers_do_not_bring_a_private_seller_to_the_reconfirmation_point(
    pool: PgPool,
) {
    let fx = fixture(pool, "CH", "GB").await;
    paid_sales(&fx, 29).await;
    let thirtieth = placed(&fx, 101).await;
    let reference = bind_ok(&fx, &thirtieth).await;
    fx.paykit
        .set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(states(&fx, &thirtieth).await.0, "paid");
    assert_eq!(paid_events(&fx).await, 30);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_eu_resident_sellers_annual_limit_at_payment_still_covers_a_gb_buyer(pool: PgPool) {
    let fx = fixture(pool, "DE", "GB").await;
    paid_sales(&fx, 28).await;
    let early = placed(&fx, 101).await;
    let late = placed(&fx, 102).await;
    let reference = bind_ok(&fx, &early).await;
    fx.paykit
        .set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(paid_events(&fx).await, 29);

    let (status, body) = bind(&fx, &late).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["code"],
        json!("SELLER_ANNUAL_LIMIT_REACHED"),
        "{body}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_polls_of_two_settled_payments_take_one_reconfirmation_slot(pool: PgPool) {
    let fx = fixture(pool, "CH", "DE").await;
    paid_sales(&fx, 28).await;
    let first = placed(&fx, 101).await;
    let second = placed(&fx, 102).await;
    let first_reference = bind_ok(&fx, &first).await;
    let second_reference = bind_ok(&fx, &second).await;
    for reference in [&first_reference, &second_reference] {
        fx.paykit
            .set_status(reference, status_confirmed("exclusive", true, 2));
    }
    let now = fx.app.clock.now();
    let (a, b) = tokio::join!(poll_now(&fx.app, now), poll_now(&fx.app, now));
    assert!(a + b >= 2, "both payments were looked at ({a}, {b})");

    assert_eq!(
        paid_events(&fx).await,
        29,
        "exactly one takes the last slot"
    );
    let mut outcomes = vec![states(&fx, &first).await, states(&fx, &second).await];
    outcomes.sort();
    assert_eq!(
        outcomes,
        vec![
            ("paid".to_string(), "confirmed".to_string()),
            ("pending_payment".to_string(), "manual_review".to_string()),
        ]
    );
}

async fn wait_for_advisory_lock_waiter(pool: &PgPool) {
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
        .expect("query pg_stat_activity for advisory lock waiter");
        if waiting > 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for transaction to block on seller advisory lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bind_waiting_on_seller_advisory_lock_across_year_boundary_uses_post_lock_year_start(
    pool: PgPool,
) {
    let fx = fixture(pool.clone(), "DE", "DE").await;
    // Fill all 29 paid sales in calendar year 2026 (hitting both the annual
    // limit and EU private-seller reconfirmation threshold) while leaving a
    // 30th order open for payment.
    paid_sales(&fx, 28).await;
    let twenty_ninth = placed(&fx, 101).await;
    let thirtieth = placed(&fx, 102).await;
    let reference = bind_ok(&fx, &twenty_ninth).await;
    fx.paykit
        .set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(paid_events(&fx).await, 29);

    // Keep the buyer's session valid across the Dec 31 to Jan 1 year boundary.
    let dec_31: DateTime<Utc> = "2026-12-31T23:59:30Z".parse().expect("valid dec 31");
    let jan_1: DateTime<Utc> = "2027-01-01T01:30:00Z".parse().expect("valid jan 1");
    let session_valid_until: DateTime<Utc> = "2027-01-02T00:00:00Z"
        .parse()
        .expect("valid session expiry");
    sqlx::query("UPDATE auth_sessions SET expires_at = $1 WHERE pubky = $2")
        .bind(session_valid_until)
        .bind(&thirtieth.buyer.pubky)
        .execute(&pool)
        .await
        .expect("extend test session across year boundary");

    fx.app.clock.set(dec_31);
    seed_eur(&fx.app.pool, dec_31).await;

    // Hold the seller's region-fence advisory lock (seed 6381) while the 30th
    // order starts binding on Dec 31, 2026. Without post-lock clock sampling
    // inside `recheck_at_payment`, the waiter would evaluate `year_start` and
    // usage cutoffs against stale Dec 31 time and refuse with
    // `SELLER_ANNUAL_LIMIT_REACHED`.
    let mut blocker_tx = pool.begin().await.expect("seller advisory lock tx");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 6381))")
        .bind(&fx.seller.pubky)
        .execute(&mut *blocker_tx)
        .await
        .expect("acquire seller advisory lock");

    let router = fx.app.router.clone();
    let token = thirtieth.buyer.token.clone();
    let order_id = thirtieth.order_id.clone();
    let bind_task = tokio::spawn(async move {
        send(
            router,
            "POST",
            &format!("/v0/orders/{order_id}/payment-method"),
            Some(&token),
            &json!({ "method": "bitcoin" }),
        )
        .await
    });

    wait_for_advisory_lock_waiter(&pool).await;

    // Cross into calendar year 2027 (more than 1 hour past the 2026 FX samples
    // so only 2027 FX reference samples are valid at post-lock time) before
    // releasing the advisory lock.
    fx.app.clock.set(jan_1);
    seed_eur(&fx.app.pool, jan_1).await;
    blocker_tx.rollback().await.expect("release seller lock");

    let (status, body) = bind_task.await.expect("bind task");
    assert_eq!(
        status,
        StatusCode::OK,
        "post-advisory-lock evaluation in 2027 must use Jan 1 year_start and succeed: {body}"
    );
    assert_eq!(body["order"]["payment_method"], json!("bitcoin"));
}

async fn place_at_valid_session(
    fx: &Fixture,
    number: u64,
    session_valid_until: DateTime<Utc>,
) -> Placed {
    let buyer = new_actor(&fx.app).await;
    sqlx::query("UPDATE auth_sessions SET expires_at = $1 WHERE pubky = $2")
        .bind(session_valid_until)
        .bind(&buyer.pubky)
        .execute(&fx.app.pool)
        .await
        .expect("extend buyer session into 2027");
    let revision: i64 =
        sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
            .bind(listing_aggregate(&fx.seller.pubky))
            .fetch_one(&fx.app.pool)
            .await
            .expect("listing revision");
    let mut command =
        checkout_command_with_id(&fx.seller.pubky, &indexed_command_id(0x9200, number));
    command["payload"]["lines"][0]["expected_revision"] = json!(revision);
    command["payload"]["buyer_country"] = json!(fx.buyer_country);
    let (status, body) = execute(&fx.app, &buyer.token, &command).await;
    assert_eq!(status, StatusCode::OK, "checkout {number} failed: {body}");
    Placed {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string(),
        buyer,
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn paid_resolution_blocked_on_advisory_lock_across_year_boundary_stamps_and_counts_in_new_year(
    pool: PgPool,
) {
    let fx = fixture(pool.clone(), "DE", "DE").await;
    // Fill all 29 paid sales in 2026 while a 30th settled Bitcoin payment
    // enters `manual_review` on the 2026 cap.
    paid_sales(&fx, 27).await;
    let first = placed(&fx, 101).await;
    let second = placed(&fx, 102).await;
    let third = placed(&fx, 103).await;
    let first_ref = bind_ok(&fx, &first).await;
    let second_ref = bind_ok(&fx, &second).await;
    let third_ref = bind_ok(&fx, &third).await;

    for reference in [&first_ref, &second_ref] {
        fx.paykit
            .set_status(reference, status_confirmed("exclusive", true, 2));
    }
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 2);
    assert_eq!(paid_events(&fx).await, 29);

    fx.app.clock.advance_seconds(60);
    fx.paykit
        .set_status(&third_ref, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(states(&fx, &third).await.1, "manual_review");

    let dec_31: DateTime<Utc> = "2026-12-31T23:59:30Z".parse().expect("valid dec 31");
    let jan_1_midnight: DateTime<Utc> = "2027-01-01T00:00:00Z".parse().expect("valid jan 1");
    let jan_1: DateTime<Utc> = "2027-01-01T00:05:00Z".parse().expect("valid jan 1 00:05");
    let session_valid_until: DateTime<Utc> = "2027-01-02T00:00:00Z"
        .parse()
        .expect("valid session expiry");
    sqlx::query("UPDATE auth_sessions SET expires_at = $1 WHERE pubky = $2")
        .bind(session_valid_until)
        .bind(&fx.seller.pubky)
        .execute(&pool)
        .await
        .expect("extend seller session across year boundary");

    fx.app.clock.set(dec_31);
    seed_eur(&fx.app.pool, dec_31).await;

    // Hold the seller's advisory lock (seed 6381) while the seller starts
    // resolving `third` as paid on Dec 31, 2026.
    let mut blocker_tx = pool.begin().await.expect("seller advisory lock tx");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 6381))")
        .bind(&fx.seller.pubky)
        .execute(&mut *blocker_tx)
        .await
        .expect("acquire seller advisory lock");

    let router = fx.app.router.clone();
    let seller_token = fx.seller.token.clone();
    let third_order_id = third.order_id.clone();
    let resolution_id = Uuid::new_v4();
    let resolve_task = tokio::spawn(async move {
        use axum::body::{to_bytes, Body};
        use axum::http::Request;
        use tower::ServiceExt;

        let request = Request::builder()
            .method("POST")
            .uri(format!("/v0/orders/{third_order_id}/bitcoin/resolve"))
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {seller_token}"))
            .header("Idempotency-Key", resolution_id.to_string())
            .body(Body::from(
                serde_json::to_vec(&json!({ "outcome": "paid" })).expect("body serializes"),
            ))
            .expect("request builds");
        let response = router.oneshot(request).await.expect("request executes");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body reads");
        let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, body)
    });

    wait_for_advisory_lock_waiter(&pool).await;

    // Advance across midnight into 2027 before releasing the advisory lock.
    fx.app.clock.set(jan_1);
    seed_eur(&fx.app.pool, jan_1).await;
    blocker_tx.rollback().await.expect("release seller lock");

    let (status, body) = resolve_task.await.expect("resolve task");
    assert_eq!(
        status,
        StatusCode::OK,
        "resolution admitted in 2027 must succeed: {body}"
    );
    assert_eq!(states(&fx, &third).await.0, "paid");

    // (a) Persisted `payment.confirmed` occurred_at must land in 2027, matching
    //     the post-advisory-lock policy window that admitted the sale.
    let confirmed_at: DateTime<Utc> = sqlx::query_scalar(
        "SELECT occurred_at FROM events \
         WHERE aggregate_id = $1 AND kind = 'payment.confirmed'",
    )
    .bind(format!("payment:{}", third.payment_id))
    .fetch_one(&pool)
    .await
    .expect("persisted payment.confirmed event");
    assert!(
        confirmed_at >= jan_1_midnight,
        "payment.confirmed occurred_at ({confirmed_at}) must be in 2027 (>= {jan_1_midnight})"
    );
    assert_eq!(confirmed_at, jan_1);

    // (b) That sale MUST count toward the 2027 29-sale cap: 27 more sandbox
    //     sales plus a 29th sale fill 2027 to 29, so a 30th 2027 order is
    //     refused at bind with SELLER_ANNUAL_LIMIT_REACHED.
    for number in 1..=27_u64 {
        let order = place_at_valid_session(&fx, number, session_valid_until).await;
        let (code, body) = execute(
            &fx.app,
            &order.buyer.token,
            &payment_command(&order.payment_id, 1, "confirmed", 1, 80_000 + number),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "2027 paying {number}: {body}");
    }
    let twenty_ninth_2027 = place_at_valid_session(&fx, 28, session_valid_until).await;
    let thirtieth_2027 = place_at_valid_session(&fx, 29, session_valid_until).await;
    let (code, body) = execute(
        &fx.app,
        &twenty_ninth_2027.buyer.token,
        &payment_command(&twenty_ninth_2027.payment_id, 1, "confirmed", 1, 80_028),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "29th 2027 sale must fit: {body}");

    let (status, body) = bind(&fx, &thirtieth_2027).await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "30th 2027 sale must be refused at the 29-sale annual cap: {body}"
    );
    assert_eq!(
        body["error"]["code"],
        json!("SELLER_ANNUAL_LIMIT_REACHED"),
        "{body}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn late_money_non_completion_after_advisory_lock_propagates_post_lock_timestamp(
    pool: PgPool,
) {
    use marketplace_service::workers::expire_due_payment_windows;

    let mut config = Config::for_tests();
    config.eu_fence_enabled = true;
    let (app, paykit, _ipn) = test_app_with_payments_config(pool.clone(), config).await;
    let homeserver = spawn_fake_homeserver().await;
    let app = with_shop_homeserver(app, &homeserver);
    seed_eur(&app.pool, app.clock.now()).await;
    let seller = new_actor(&app).await;
    homeserver.put_shop_record(&seller.pubky, shop_record(&seller, "DE", None));

    // Register both the SAT listing (for 29 cap-filling sales + released Paykit
    // attempt) and a USD listing (`boots_usd`, total 137.00 USD matching
    // `completed.ipn`) on the same EU seller.
    let (status, body) = execute(
        &app,
        &seller.token,
        &register_sat_command(&seller.pubky, 100),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "register sat: {body}");
    let mut reg_usd = common::register_command(&seller.pubky, 5);
    reg_usd["command_id"] = json!(Uuid::new_v4().to_string());
    reg_usd["aggregate_id"] = json!(format!("listing:{}_boots_usd", seller.pubky));
    reg_usd["payload"]["listing_id"] = json!("boots_usd");
    let (status, body) = execute(&app, &seller.token, &reg_usd).await;
    assert_eq!(status, StatusCode::OK, "register usd: {body}");

    let (status, body) = send(
        app.router.clone(),
        "PUT",
        "/v0/sellers/me/payment-config",
        Some(&seller.token),
        &json!({ "bitcoin_enabled": true, "paypal_merchant_email": "merchant@example.com" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "payment config: {body}");
    paykit.set_claimed(&seller.pubky);
    paykit.set_allocation_mode("exclusive");

    let fx = Fixture {
        app,
        paykit,
        seller,
        buyer_country: "DE",
        homeserver,
        shop_country: "DE",
    };

    // Bring seller to 28 paid sales, then place the 29th SAT order, a USD
    // PayPal order (for late fiat settlement), and a SAT order whose first
    // Bitcoin attempt will be superseded and later settle late.
    paid_sales(&fx, 28).await;
    let twenty_ninth = placed(&fx, 201).await;
    let released_order = placed(&fx, 202).await;

    let paypal_buyer = new_actor(&fx.app).await;
    let mut usd_checkout =
        checkout_command_with_id(&fx.seller.pubky, &indexed_command_id(0x9300, 1));
    usd_checkout["payload"]["lines"][0]["listing_aggregate_id"] =
        json!(format!("listing:{}_boots_usd", fx.seller.pubky));
    usd_checkout["payload"]["lines"][0]["expected_revision"] = json!(1);
    usd_checkout["payload"]["buyer_country"] = json!("DE");
    let (status, body) = execute(&fx.app, &paypal_buyer.token, &usd_checkout).await;
    assert_eq!(status, StatusCode::OK, "usd checkout: {body}");
    let paypal_order_id = body["result"]["orders"][0]["id"]
        .as_str()
        .expect("paypal order id")
        .to_string();
    let paypal_payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("paypal payment id")
        .to_string();

    // Bind PayPal order and Bitcoin released_order before the 29th confirms.
    let (status, body) = send(
        fx.app.router.clone(),
        "POST",
        &format!("/v0/orders/{paypal_order_id}/payment-method"),
        Some(&paypal_buyer.token),
        &json!({ "method": "paypal" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "paypal bind: {body}");

    let released_ref = bind_ok(&fx, &released_order).await;
    // Supersede `released_order`'s first Bitcoin attempt by voiding/expiring
    // and recording it in `paykit_superseded_attempts` via a second bind after
    // clearing payment_method, then expire both orders.
    let released_order_uuid = Uuid::parse_str(&released_order.order_id).expect("uuid");
    let first_invoice_id: Uuid =
        sqlx::query_scalar("SELECT paykit_invoice_id FROM orders WHERE id = $1")
            .bind(released_order_uuid)
            .fetch_one(&pool)
            .await
            .expect("first invoice id");
    sqlx::query("UPDATE orders SET payment_method = NULL WHERE id = $1")
        .bind(released_order_uuid)
        .execute(&pool)
        .await
        .expect("unbind to trigger superseded attempt");
    let _second_ref = bind_ok(&fx, &released_order).await;

    // Confirm the 29th sale so the seller is now AT the 29-sale annual limit.
    let twenty_ninth_ref = bind_ok(&fx, &twenty_ninth).await;
    fx.paykit
        .set_status(&twenty_ninth_ref, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(paid_events(&fx).await, 29);

    // Expire both `paypal_order` and `released_order` so arriving settlements
    // enter `apply_late_money`, hit `recheck_at_payment`, and return
    // `LateMoneyOutcome::RefundRequired`.
    fx.app.clock.advance_seconds(7_300);
    seed_eur(&pool, fx.app.clock.now()).await;
    let expired = expire_due_payment_windows(&fx.app.state, fx.app.clock.now())
        .await
        .expect("expire due windows");
    assert!(expired >= 2, "both late orders expired: {expired}");

    // Seed an out-of-order refund IPN for `paypal_order`'s `txn_id` so
    // `gateway_refund_inbox` holds an `unknown_parent` row that `settle_gateway`
    // will resolve with `outcome.processed_at()`.
    let load_ipn = |name: &str, order_id: &str| -> Vec<u8> {
        let path = format!(
            "{}/tests/fixtures/paypal_ipn/{name}",
            env!("CARGO_MANIFEST_DIR")
        );
        let text = std::fs::read_to_string(&path).expect("fixture reads");
        let mut ser = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in url::form_urlencoded::parse(text.trim_end().as_bytes()) {
            let value = if v == "{{ORDER_ID}}" {
                order_id.to_string()
            } else {
                v.into_owned()
            };
            ser.append_pair(&k, &value);
        }
        ser.finish().into_bytes()
    };
    let (status, _) = common::send_bytes(
        fx.app.router.clone(),
        "POST",
        "/v0/paypal/ipn",
        load_ipn("refund-full.ipn", &paypal_order_id),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "pre-arrival refund IPN accepted");
    let held_inbox: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM gateway_refund_inbox \
         WHERE parent_txn_id = '7XP31449AB123456C' AND reason = 'unknown_parent' \
           AND resolved_at IS NULL",
    )
    .fetch_one(&pool)
    .await
    .expect("held inbox row");
    assert_eq!(held_inbox, 1);

    // --- Path 1: Fiat / PayPal late settlement blocked on seller advisory lock ---
    let mut blocker_tx = pool.begin().await.expect("fiat advisory lock tx");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 6381))")
        .bind(&fx.seller.pubky)
        .execute(&mut *blocker_tx)
        .await
        .expect("lock seller advisory lock");

    let ipn_router = fx.app.router.clone();
    let completed_body = load_ipn("completed.ipn", &paypal_order_id);
    let ipn_task = tokio::spawn(async move {
        common::send_bytes(ipn_router, "POST", "/v0/paypal/ipn", completed_body).await
    });

    wait_for_advisory_lock_waiter(&pool).await;
    fx.app.clock.advance_seconds(300);
    let fiat_post_lock_now = fx.app.clock.now();
    seed_eur(&pool, fiat_post_lock_now).await;
    blocker_tx.rollback().await.expect("release fiat lock");

    let (status, _) = ipn_task.await.expect("ipn task joins");
    assert_eq!(status, StatusCode::OK, "late fiat IPN handled");
    let (p_state, review_reason): (String, Option<String>) =
        sqlx::query_as("SELECT state, review_reason FROM payments WHERE id = $1::uuid")
            .bind(&paypal_payment_id)
            .fetch_one(&pool)
            .await
            .expect("paypal payment row");
    assert_eq!(p_state, "manual_review");
    assert_eq!(review_reason.as_deref(), Some("refund_required"));
    let refund_event_at: DateTime<Utc> = sqlx::query_scalar(
        "SELECT occurred_at FROM events \
         WHERE aggregate_id = $1 AND kind = 'payment.manual_review' \
         ORDER BY occurred_at DESC LIMIT 1",
    )
    .bind(format!("payment:{paypal_payment_id}"))
    .fetch_one(&pool)
    .await
    .expect("fiat manual_review event");
    let inbox_resolved_at: Option<DateTime<Utc>> = sqlx::query_scalar(
        "SELECT resolved_at FROM gateway_refund_inbox \
         WHERE parent_txn_id = '7XP31449AB123456C'",
    )
    .fetch_one(&pool)
    .await
    .expect("inbox resolved_at");
    assert_eq!(refund_event_at, fiat_post_lock_now);
    assert_eq!(
        inbox_resolved_at,
        Some(fiat_post_lock_now),
        "gateway settlement must use LateMoneyOutcome::processed_at matching refund_required"
    );

    // --- Path 2: Released Paykit attempt blocked on seller advisory lock ---
    let mut late_status = status_confirmed("exclusive", true, 2);
    late_status["late_settlement"] = json!(true);
    fx.paykit.set_status(&released_ref, late_status);

    let mut blocker_tx2 = pool.begin().await.expect("attempt advisory lock tx");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 6381))")
        .bind(&fx.seller.pubky)
        .execute(&mut *blocker_tx2)
        .await
        .expect("lock seller advisory lock for released attempt");

    let poll_state = fx.app.state.clone();
    let pre_lock_poll_now = fx.app.clock.now();
    let attempt_task = tokio::spawn(async move {
        let client = poll_state
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref())
            .expect("paykit client");
        marketplace_service::workers::verify_due_paykit_payments(
            &poll_state,
            client,
            pre_lock_poll_now,
        )
        .await
        .expect("released attempt poll")
    });

    wait_for_advisory_lock_waiter(&pool).await;
    fx.app.clock.advance_seconds(300);
    let attempt_post_lock_now = fx.app.clock.now();
    seed_eur(&pool, attempt_post_lock_now).await;
    blocker_tx2.rollback().await.expect("release attempt lock");

    assert!(attempt_task.await.expect("attempt task joins") >= 1);
    let (att_state, att_closed_at): (String, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT state, closed_at FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(released_order_uuid)
    .bind(first_invoice_id)
    .fetch_one(&pool)
    .await
    .expect("closed released attempt");
    let attempt_event_at: DateTime<Utc> = sqlx::query_scalar(
        "SELECT occurred_at FROM events \
         WHERE aggregate_id = $1 AND kind = 'payment.manual_review' \
         ORDER BY occurred_at DESC LIMIT 1",
    )
    .bind(format!("payment:{}", released_order.payment_id))
    .fetch_one(&pool)
    .await
    .expect("attempt manual_review event");
    assert_eq!(att_state, "late_money");
    assert_eq!(attempt_event_at, attempt_post_lock_now);
    assert_eq!(
        att_closed_at,
        Some(attempt_post_lock_now),
        "released attempt closure must use LateMoneyOutcome::processed_at matching refund_required"
    );
}

async fn wait_for_advisory_waiter_blocked_by(pool: &PgPool, blocker_pid: i32) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND $1 = ANY(pg_blocking_pids(pid)) \
               AND wait_event_type = 'Lock' \
               AND wait_event = 'advisory'",
        )
        .bind(blocker_pid)
        .fetch_one(pool)
        .await
        .expect("query pg_stat_activity blocking pids");
        if waiting > 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for advisory lock waiter blocked by pid {blocker_pid}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

async fn setup_paypal_order_at_annual_cap(
    pool: PgPool,
) -> (
    Fixture,
    common::FakePaypalIpn,
    TestActor,
    String,
    String,
    Vec<u8>,
) {
    let mut config = Config::for_tests();
    config.eu_fence_enabled = true;
    let (app, paykit, ipn) = test_app_with_payments_config(pool.clone(), config).await;
    let homeserver = spawn_fake_homeserver().await;
    let app = with_shop_homeserver(app, &homeserver);
    seed_eur(&app.pool, app.clock.now()).await;
    let seller = new_actor(&app).await;
    homeserver.put_shop_record(&seller.pubky, shop_record(&seller, "DE", None));

    let (status, body) = execute(
        &app,
        &seller.token,
        &register_sat_command(&seller.pubky, 100),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "register sat: {body}");
    let mut reg_usd = common::register_command(&seller.pubky, 5);
    reg_usd["command_id"] = json!(Uuid::new_v4().to_string());
    reg_usd["aggregate_id"] = json!(format!("listing:{}_boots_usd", seller.pubky));
    reg_usd["payload"]["listing_id"] = json!("boots_usd");
    let (status, body) = execute(&app, &seller.token, &reg_usd).await;
    assert_eq!(status, StatusCode::OK, "register usd: {body}");

    let (status, body) = send(
        app.router.clone(),
        "PUT",
        "/v0/sellers/me/payment-config",
        Some(&seller.token),
        &json!({ "bitcoin_enabled": true, "paypal_merchant_email": "merchant@example.com" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "payment config: {body}");
    paykit.set_claimed(&seller.pubky);
    paykit.set_allocation_mode("exclusive");

    let fx = Fixture {
        app,
        paykit,
        seller,
        buyer_country: "DE",
        homeserver,
        shop_country: "DE",
    };

    paid_sales(&fx, 28).await;
    let twenty_ninth = placed(&fx, 301).await;

    let paypal_buyer = new_actor(&fx.app).await;
    let mut usd_checkout =
        checkout_command_with_id(&fx.seller.pubky, &indexed_command_id(0x9400, 1));
    usd_checkout["payload"]["lines"][0]["listing_aggregate_id"] =
        json!(format!("listing:{}_boots_usd", fx.seller.pubky));
    usd_checkout["payload"]["lines"][0]["expected_revision"] = json!(1);
    usd_checkout["payload"]["buyer_country"] = json!("DE");
    let (status, body) = execute(&fx.app, &paypal_buyer.token, &usd_checkout).await;
    assert_eq!(status, StatusCode::OK, "usd checkout: {body}");
    let paypal_order_id = body["result"]["orders"][0]["id"]
        .as_str()
        .expect("paypal order id")
        .to_string();
    let paypal_payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("paypal payment id")
        .to_string();

    let (status, body) = send(
        fx.app.router.clone(),
        "POST",
        &format!("/v0/orders/{paypal_order_id}/payment-method"),
        Some(&paypal_buyer.token),
        &json!({ "method": "paypal" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "paypal bind: {body}");

    // Confirm the 29th sale so the seller is now AT the 29-sale annual limit
    // while `paypal_order_id` remains `awaiting_entitlement` / `pending_payment`.
    let twenty_ninth_ref = bind_ok(&fx, &twenty_ninth).await;
    fx.paykit
        .set_status(&twenty_ninth_ref, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&fx.app, fx.app.clock.now()).await >= 1);
    assert_eq!(paid_events(&fx).await, 29);

    let path = format!(
        "{}/tests/fixtures/paypal_ipn/completed.ipn",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(&path).expect("completed.ipn reads");
    let mut ser = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in url::form_urlencoded::parse(text.trim_end().as_bytes()) {
        let value = if v == "{{ORDER_ID}}" {
            paypal_order_id.clone()
        } else {
            v.into_owned()
        };
        ser.append_pair(&k, &value);
    }
    let completed_body = ser.finish().into_bytes();
    (
        fx,
        ipn,
        paypal_buyer,
        paypal_order_id,
        paypal_payment_id,
        completed_body,
    )
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn fiat_fallback_routes_inter_tx_expired_payment_through_late_money_and_preserves_provenance(
    pool: PgPool,
) {
    use marketplace_service::workers::expire_due_payment_windows;
    // Deterministically race `expire_due_payment_windows` between `apply_fiat_paid`'s
    // initial confirmation rollback (annual-cap refusal) and its fallback
    // transaction acquiring locks:
    // 1. Hold seller advisory lock 6381 so Tx 1 locks PayPal 6361 + payment +
    //    order and blocks inside `recheck_at_payment`.
    // 2. Queue `inter_tx_gate` behind Tx 1 on PayPal advisory lock 6361.
    // 3. Release 6381 so Tx 1 hits annual cap and rolls back; `inter_tx_gate`
    //    immediately wins 6361, deterministically pausing Tx 2 before it locks
    //    `payments`.
    // 4. Run `expire_due_payment_windows` to commit `awaiting_entitlement` to
    //    `expired` plus order cancellation.
    // 5. Advance the clock and release `inter_tx_gate`: Tx 2 must inspect the
    //    fresh `expired` state, route through `apply_late_money` (still
    //    enforcing the annual cap into `refund_required`), persist
    //    `fiat_transaction_ref`, `fiat_verified_by = 'gateway'`, `paypal_txn_id`,
    //    events, and notifications at post-lock time, and project `gateway-notified`.
    let (fx, _ipn, paypal_buyer, paypal_order_id, paypal_payment_id, completed_body) =
        setup_paypal_order_at_annual_cap(pool.clone()).await;

    // Advance past `hold_expires_at` without sweeping yet so Tx 1 sees
    // `awaiting_entitlement` while `expire_due_payment_windows` is ready to fire.
    fx.app.clock.advance_seconds(7_300);
    seed_eur(&pool, fx.app.clock.now()).await;

    let mut cap_blocker = pool.begin().await.expect("cap blocker tx");
    let cap_blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *cap_blocker)
        .await
        .expect("cap blocker pid");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 6381))")
        .bind(&fx.seller.pubky)
        .execute(&mut *cap_blocker)
        .await
        .expect("lock seller advisory lock 6381");

    let ipn_router = fx.app.router.clone();
    let ipn_task = tokio::spawn(async move {
        common::send_bytes(ipn_router, "POST", "/v0/paypal/ipn", completed_body).await
    });

    // Wait until Tx 1 holds PayPal 6361 + payment + order and blocks on 6381.
    wait_for_advisory_waiter_blocked_by(&pool, cap_blocker_pid).await;

    // Queue `inter_tx_gate` directly behind Tx 1 on PayPal advisory lock 6361.
    let gate_pool = pool.clone();
    let (gate_ready_tx, gate_ready_rx) = tokio::sync::oneshot::channel::<i32>();
    let (gate_release_tx, gate_release_rx) = tokio::sync::oneshot::channel::<()>();
    let gate_task = tokio::spawn(async move {
        let mut gate_tx = gate_pool.begin().await.expect("gate tx");
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *gate_tx)
            .await
            .expect("gate pid");
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 6361))")
            .bind("7XP31449AB123456C")
            .execute(&mut *gate_tx)
            .await
            .expect("gate acquires paypal advisory lock 6361");
        let _ = gate_ready_tx.send(gate_pid);
        let _ = gate_release_rx.await;
        gate_tx.rollback().await.expect("gate releases 6361");
    });

    // Wait until `inter_tx_gate` is queued behind Tx 1 on PayPal 6361.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let queued: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND wait_event_type = 'Lock' \
               AND wait_event = 'advisory' \
               AND query LIKE '%6361%'",
        )
        .fetch_one(&pool)
        .await
        .expect("check gate queued on 6361");
        if queued > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for gate to queue on 6361"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    // Release seller lock 6381: Tx 1 fails annual cap, rolls back, and hands
    // 6361 directly to `inter_tx_gate`; Tx 2 then blocks on `inter_tx_gate`.
    cap_blocker.rollback().await.expect("release seller 6381");
    let gate_pid = gate_ready_rx.await.expect("gate acquired 6361");
    wait_for_advisory_waiter_blocked_by(&pool, gate_pid).await;

    // Expire the payment and cancel the order right in the inter-tx window.
    let expired = expire_due_payment_windows(&fx.app.state, fx.app.clock.now())
        .await
        .expect("expire_due_payment_windows runs");
    assert_eq!(expired, 1);
    let pre_fallback_state: (String, String) = sqlx::query_as(
        "SELECT o.state, p.state FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
    )
    .bind(&paypal_order_id)
    .fetch_one(&pool)
    .await
    .expect("expired state before fallback");
    assert_eq!(pre_fallback_state, ("cancelled".into(), "expired".into()));

    // Advance clock before unblocking Tx 2 so post-lock timestamps are distinct.
    fx.app.clock.advance_seconds(300);
    let post_fallback_now = fx.app.clock.now();
    seed_eur(&pool, post_fallback_now).await;
    let _ = gate_release_tx.send(());
    gate_task.await.expect("gate task joins");

    let (status, _) = ipn_task.await.expect("ipn task joins");
    assert_eq!(status, StatusCode::OK, "fallback IPN handled cleanly");

    #[derive(sqlx::FromRow)]
    struct FallbackFiatState {
        order_state: String,
        payment_state: String,
        review_reason: Option<String>,
        manual_review_entered_at: Option<DateTime<Utc>>,
        paypal_txn_id: Option<String>,
        fiat_transaction_ref: Option<String>,
        fiat_verified_by: Option<String>,
    }
    let state_row: FallbackFiatState = sqlx::query_as(
        "SELECT o.state AS order_state, p.state AS payment_state, \
                p.review_reason, p.manual_review_entered_at, \
                o.paypal_txn_id, o.fiat_transaction_ref, o.fiat_verified_by \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
    )
    .bind(&paypal_order_id)
    .fetch_one(&pool)
    .await
    .expect("fallback late-money state");
    assert_eq!(state_row.order_state, "cancelled");
    assert_eq!(state_row.payment_state, "manual_review");
    assert_eq!(state_row.review_reason.as_deref(), Some("refund_required"));
    assert_eq!(state_row.manual_review_entered_at, Some(post_fallback_now));
    assert_eq!(
        state_row.paypal_txn_id.as_deref(),
        Some("7XP31449AB123456C")
    );
    assert_eq!(
        state_row.fiat_transaction_ref.as_deref(),
        Some("7XP31449AB123456C")
    );
    assert_eq!(state_row.fiat_verified_by.as_deref(), Some("gateway"));

    let receipt_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM receipts WHERE order_id = $1::uuid")
            .bind(&paypal_order_id)
            .fetch_one(&pool)
            .await
            .expect("receipt count");
    assert_eq!(receipt_count, 0, "annual cap must not be bypassed");

    let review_event_at: DateTime<Utc> = sqlx::query_scalar(
        "SELECT occurred_at FROM events \
         WHERE aggregate_id = $1 AND kind = 'payment.manual_review' \
         ORDER BY occurred_at DESC LIMIT 1",
    )
    .bind(format!("payment:{paypal_payment_id}"))
    .fetch_one(&pool)
    .await
    .expect("payment.manual_review event");
    assert_eq!(review_event_at, post_fallback_now);

    let notif_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM outbox \
         WHERE kind = 'notification.payment_refund_required' \
           AND payload->>'aggregate_id' = $1 \
           AND created_at = $2",
    )
    .bind(format!("order:{paypal_order_id}"))
    .bind(post_fallback_now)
    .fetch_one(&pool)
    .await
    .expect("refund notification count");
    assert_eq!(notif_count, 2, "buyer and seller both notified");

    let (view_status, view) = send(
        fx.app.router.clone(),
        "GET",
        &format!("/v1/orders/{paypal_order_id}"),
        Some(&paypal_buyer.token),
        &Value::Null,
    )
    .await;
    assert_eq!(view_status, StatusCode::OK, "order projection: {view}");
    assert_eq!(view["fiat_verification"], json!("gateway-notified"));
    assert_eq!(view["fiat_transaction_ref"], json!("7XP31449AB123456C"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn fiat_fallback_concurrent_seller_confirmation_preserves_seller_provenance(pool: PgPool) {
    // Pause IPN Tx 2 on PayPal advisory lock 6361 after Tx 1 rolls back on the
    // annual cap, roll into the next calendar year so seller confirmation can
    // legitimately win `awaiting_entitlement` to `confirmed`, then unblock IPN
    // Tx 2: it must settle `paypal_txn_id` idempotently WITHOUT overwriting
    // `fiat_verified_by = 'seller'` or `fiat_verification = 'seller-attested'`.
    let (fx, _ipn, paypal_buyer, paypal_order_id, _paypal_payment_id, completed_body) =
        setup_paypal_order_at_annual_cap(pool.clone()).await;

    let mut cap_blocker = pool.begin().await.expect("cap blocker tx");
    let cap_blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *cap_blocker)
        .await
        .expect("cap blocker pid");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 6381))")
        .bind(&fx.seller.pubky)
        .execute(&mut *cap_blocker)
        .await
        .expect("lock seller advisory lock 6381");

    let ipn_router = fx.app.router.clone();
    let ipn_task = tokio::spawn(async move {
        common::send_bytes(ipn_router, "POST", "/v0/paypal/ipn", completed_body).await
    });

    wait_for_advisory_waiter_blocked_by(&pool, cap_blocker_pid).await;

    let gate_pool = pool.clone();
    let (gate_ready_tx, gate_ready_rx) = tokio::sync::oneshot::channel::<i32>();
    let (gate_release_tx, gate_release_rx) = tokio::sync::oneshot::channel::<()>();
    let gate_task = tokio::spawn(async move {
        let mut gate_tx = gate_pool.begin().await.expect("gate tx");
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *gate_tx)
            .await
            .expect("gate pid");
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 6361))")
            .bind("7XP31449AB123456C")
            .execute(&mut *gate_tx)
            .await
            .expect("gate acquires paypal advisory lock 6361");
        let _ = gate_ready_tx.send(gate_pid);
        let _ = gate_release_rx.await;
        gate_tx.rollback().await.expect("gate releases 6361");
    });

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let queued: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND wait_event_type = 'Lock' \
               AND wait_event = 'advisory' \
               AND query LIKE '%6361%'",
        )
        .fetch_one(&pool)
        .await
        .expect("check gate queued on 6361");
        if queued > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for gate to queue on 6361"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    cap_blocker.rollback().await.expect("release seller 6381");
    let gate_pid = gate_ready_rx.await.expect("gate acquired 6361");
    wait_for_advisory_waiter_blocked_by(&pool, gate_pid).await;

    // Advance into the next calendar year so the seller's concurrent
    // confirmation succeeds while IPN Tx 2 is paused on PayPal lock 6361.
    let next_year = DateTime::parse_from_rfc3339("2027-01-02T00:00:00Z")
        .expect("next year timestamp")
        .with_timezone(&Utc);
    sqlx::query("UPDATE auth_sessions SET expires_at = $1 WHERE pubky IN ($2, $3)")
        .bind(next_year + chrono::Duration::days(1))
        .bind(&fx.seller.pubky)
        .bind(&paypal_buyer.pubky)
        .execute(&pool)
        .await
        .expect("extend test sessions across year boundary");
    fx.app.clock.set(next_year);
    seed_eur(&pool, next_year).await;

    let (confirm_status, confirm_body) = send(
        fx.app.router.clone(),
        "POST",
        &format!("/v0/orders/{paypal_order_id}/fiat/confirm-received"),
        Some(&fx.seller.token),
        &Value::Null,
    )
    .await;
    assert_eq!(
        confirm_status,
        StatusCode::OK,
        "seller confirm: {confirm_body}"
    );

    let _ = gate_release_tx.send(());
    gate_task.await.expect("gate task joins");
    let (ipn_status, _) = ipn_task.await.expect("ipn task joins");
    assert_eq!(ipn_status, StatusCode::OK, "duplicate IPN handled cleanly");

    let (o_state, p_state, txn_id, verified_by): (String, String, Option<String>, Option<String>) =
        sqlx::query_as(
            "SELECT o.state, p.state, o.paypal_txn_id, o.fiat_verified_by \
             FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1::uuid",
        )
        .bind(&paypal_order_id)
        .fetch_one(&pool)
        .await
        .expect("seller-confirmed order state");
    assert_eq!(o_state, "paid");
    assert_eq!(p_state, "confirmed");
    assert_eq!(txn_id.as_deref(), Some("7XP31449AB123456C"));
    assert_eq!(
        verified_by.as_deref(),
        Some("seller"),
        "fallback duplicate handling must not overwrite seller provenance"
    );

    let receipt_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM receipts WHERE order_id = $1::uuid")
            .bind(&paypal_order_id)
            .fetch_one(&pool)
            .await
            .expect("receipt count");
    assert_eq!(receipt_count, 1);

    let (view_status, view) = send(
        fx.app.router.clone(),
        "GET",
        &format!("/v1/orders/{paypal_order_id}"),
        Some(&paypal_buyer.token),
        &Value::Null,
    )
    .await;
    assert_eq!(view_status, StatusCode::OK, "order projection: {view}");
    assert_eq!(view["fiat_verification"], json!("seller-attested"));
}
