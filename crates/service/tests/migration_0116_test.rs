//! Migration 0116: verifies `orders.paykit_last_check_completed_at` and
//! monotonic `claim_generation` columns on connector queue tables, defaults,
//! and direct rerunnability.

use sqlx::PgPool;

const MIGRATION_0116: &str =
    include_str!("../migrations/0116_paykit_completed_check_and_connector_claim_tokens.sql");

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0116_is_rerunnable_and_adds_completed_check_and_claim_tokens(pool: PgPool) {
    assert!(
        MIGRATION_0116.starts_with("-- no-transaction\n"),
        "0116 must run per-table single-table transactions outside one multi-table tx"
    );
    for pass in 1..=2 {
        sqlx::raw_sql(MIGRATION_0116)
            .execute(&pool)
            .await
            .unwrap_or_else(|error| panic!("0116 replay pass {pass} failed: {error}"));
    }

    let order_col: Option<(String, String)> = sqlx::query_as(
        "SELECT data_type, is_nullable FROM information_schema.columns \
         WHERE table_schema = 'public' AND table_name = 'orders' \
           AND column_name = 'paykit_last_check_completed_at'",
    )
    .fetch_optional(&pool)
    .await
    .expect("orders column lookup");
    assert_eq!(
        order_col,
        Some(("timestamp with time zone".to_string(), "YES".to_string()))
    );

    let fence_col: Option<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT data_type, is_nullable, column_default FROM information_schema.columns \
         WHERE table_schema = 'public' AND table_name = 'orders' \
           AND column_name = 'payment_finality_fence'",
    )
    .fetch_optional(&pool)
    .await
    .expect("orders payment_finality_fence lookup");
    assert_eq!(
        fence_col,
        Some((
            "bigint".to_string(),
            "NO".to_string(),
            Some("0".to_string())
        ))
    );

    for (table, trigger_name) in [
        ("orders", "orders_usdt_payment_finality_fence_guard"),
        ("orders", "orders_paykit_request_state_method_guard"),
        ("payments", "payments_fiat_confirmation_provenance_guard"),
        (
            "connector_order_push",
            "connector_order_push_attempts_monotonic_guard",
        ),
        (
            "connector_order_actions",
            "connector_order_actions_attempts_monotonic_guard",
        ),
    ] {
        let trigger_present: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_trigger \
                 WHERE tgname = $1 \
                   AND tgrelid = $2::regclass \
                   AND NOT tgisinternal \
             )",
        )
        .bind(trigger_name)
        .bind(table)
        .fetch_one(&pool)
        .await
        .expect("trigger lookup");
        assert!(
            trigger_present,
            "migration 0116 must install {trigger_name} on {table}"
        );
    }

    for table in [
        "connector_inbound_events",
        "connector_order_push",
        "connector_order_actions",
    ] {
        let col: Option<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT data_type, is_nullable, column_default FROM information_schema.columns \
             WHERE table_schema = 'public' AND table_name = $1 \
               AND column_name = 'claim_generation'",
        )
        .bind(table)
        .fetch_optional(&pool)
        .await
        .expect("claim_generation column lookup");
        assert_eq!(
            col,
            Some((
                "bigint".to_string(),
                "NO".to_string(),
                Some("0".to_string())
            )),
            "{table}.claim_generation must be BIGINT NOT NULL DEFAULT 0"
        );
        let unstarted_col: Option<(String, String)> = sqlx::query_as(
            "SELECT data_type, is_nullable FROM information_schema.columns \
             WHERE table_schema = 'public' AND table_name = $1 \
               AND column_name = 'unstarted_claim_attempts'",
        )
        .bind(table)
        .fetch_optional(&pool)
        .await
        .expect("unstarted_claim_attempts column lookup");
        assert_eq!(
            unstarted_col,
            Some(("integer".to_string(), "YES".to_string())),
            "{table}.unstarted_claim_attempts must be nullable INTEGER"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0116_is_non_blocking_no_table_rewrite_and_blocks_unfenced_pre_0116_usdt_finality_promotions(
    pool: PgPool,
) {
    use chrono::Utc;
    use uuid::Uuid;

    // Roll back only 0116's additions on this isolated test DB, populate
    // pre-0116 `orders` and `payments` rows, and verify `relfilenode` of BOTH
    // `orders` and `payments` does not change when `0116` runs (zero full-table
    // rewrites on PostgreSQL 16).
    sqlx::query("DROP TRIGGER IF EXISTS orders_usdt_payment_finality_fence_guard ON orders")
        .execute(&pool)
        .await
        .expect("drop 0116 finality trigger");
    sqlx::query("DROP TRIGGER IF EXISTS orders_paykit_request_state_method_guard ON orders")
        .execute(&pool)
        .await
        .expect("drop 0116 paykit method trigger");
    sqlx::query("DROP TRIGGER IF EXISTS payments_fiat_confirmation_provenance_guard ON payments")
        .execute(&pool)
        .await
        .expect("drop 0116 fiat provenance trigger");
    sqlx::query("DROP FUNCTION IF EXISTS guard_usdt_payment_finality_transition()")
        .execute(&pool)
        .await
        .expect("drop 0116 finality function");
    sqlx::query("DROP FUNCTION IF EXISTS guard_orders_paykit_request_state_method()")
        .execute(&pool)
        .await
        .expect("drop 0116 paykit method function");
    sqlx::query("DROP FUNCTION IF EXISTS guard_payments_fiat_confirmation_provenance()")
        .execute(&pool)
        .await
        .expect("drop 0116 fiat provenance function");
    sqlx::query(
        "ALTER TABLE orders \
         DROP COLUMN IF EXISTS paykit_last_check_completed_at, \
         DROP COLUMN IF EXISTS payment_finality_fence",
    )
    .execute(&pool)
    .await
    .expect("drop 0116 order columns");

    let order_id = Uuid::new_v4();
    let payment_id = Uuid::new_v4();
    let null_order_id = Uuid::new_v4();
    let null_order_payment_id = Uuid::new_v4();
    let seller = marketplace_domain::pubky::encode_pubky(&[11; 32]);
    let buyer = marketplace_domain::pubky::encode_pubky(&[22; 32]);
    let t_same = Utc::now();
    sqlx::query(
        "INSERT INTO orders ( \
             id, buyer_pubky, seller_pubky, state, revision, lines, delivery_address, \
             subtotal_minor, shipping_minor, total_minor, currency, exponent, \
             guarantee_policy_version, payment_id, \
             payment_method, payment_asset, payment_network, payment_amount_minor, \
             payment_exponent, payment_quote_basis, payment_finality, payment_finality_at, \
             created_at, updated_at \
         ) VALUES ( \
             $1, $2, $3, 'paid', 2, '[]'::jsonb, '{}'::jsonb, \
             1000, 0, 1000, 'USD', 2, \
             1, $4, \
             'paykit', 'USDT', 'arbitrum-one', 10000000, \
             6, 'usd-parity', 'pending', $5, \
             $5, $5 \
         )",
    )
    .bind(order_id)
    .bind(&buyer)
    .bind(&seller)
    .bind(payment_id)
    .bind(t_same)
    .execute(&pool)
    .await
    .expect("insert pre-0116 populated USDT order");

    sqlx::query(
        "INSERT INTO payments ( \
             id, order_id, buyer_pubky, seller_pubky, revision, adapter, state, \
             confirmations, amount_minor, currency, exponent, created_at, updated_at \
         ) VALUES ( \
             $1, $2, $3, $4, 1, 'paykit', 'confirmed', \
             1, 10000000, 'USDT', 6, $5, $5 \
         )",
    )
    .bind(payment_id)
    .bind(order_id)
    .bind(&buyer)
    .bind(&seller)
    .bind(t_same)
    .execute(&pool)
    .await
    .expect("insert pre-0116 populated payment");

    sqlx::query(
        "INSERT INTO orders ( \
             id, buyer_pubky, seller_pubky, state, revision, lines, delivery_address, \
             subtotal_minor, shipping_minor, total_minor, currency, exponent, \
             guarantee_policy_version, payment_id, payment_method, \
             created_at, updated_at \
         ) VALUES ( \
             $1, $2, $3, 'pending_payment', 1, '[]'::jsonb, '{}'::jsonb, \
             1000, 0, 1000, 'USD', 2, \
             1, $4, 'paykit', $5, $5 \
         )",
    )
    .bind(null_order_id)
    .bind(&buyer)
    .bind(&seller)
    .bind(null_order_payment_id)
    .bind(t_same)
    .execute(&pool)
    .await
    .expect("insert pre-0116 unsettled NULL-finality paykit order");

    let orders_relfilenode_before: i64 = sqlx::query_scalar(
        "SELECT relfilenode::bigint FROM pg_class \
         WHERE relname = 'orders' AND relnamespace = 'public'::regnamespace",
    )
    .fetch_one(&pool)
    .await
    .expect("orders relfilenode before");
    let payments_relfilenode_before: i64 = sqlx::query_scalar(
        "SELECT relfilenode::bigint FROM pg_class \
         WHERE relname = 'payments' AND relnamespace = 'public'::regnamespace",
    )
    .fetch_one(&pool)
    .await
    .expect("payments relfilenode before");

    for pass in 1..=2 {
        sqlx::raw_sql(MIGRATION_0116)
            .execute(&pool)
            .await
            .unwrap_or_else(|error| panic!("0116 pass {pass} failed: {error}"));
    }

    let orders_relfilenode_after: i64 = sqlx::query_scalar(
        "SELECT relfilenode::bigint FROM pg_class \
         WHERE relname = 'orders' AND relnamespace = 'public'::regnamespace",
    )
    .fetch_one(&pool)
    .await
    .expect("orders relfilenode after");
    let payments_relfilenode_after: i64 = sqlx::query_scalar(
        "SELECT relfilenode::bigint FROM pg_class \
         WHERE relname = 'payments' AND relnamespace = 'public'::regnamespace",
    )
    .fetch_one(&pool)
    .await
    .expect("payments relfilenode after");
    assert_eq!(
        orders_relfilenode_after, orders_relfilenode_before,
        "migration 0116 MUST NOT rewrite orders (relfilenode changed)"
    );
    assert_eq!(
        payments_relfilenode_after, payments_relfilenode_before,
        "migration 0116 MUST NOT rewrite payments (relfilenode changed)"
    );

    // 0. Pre-0116 old-binary SQL attempting `NULL -> final` (both single-UPDATE
    //    and two-step payment_asset + payment_finality in either order) without
    //    bumping `payment_finality_fence` MUST be blocked at the DB layer!
    let old_null_to_final_combined = sqlx::query(
        "UPDATE orders SET payment_asset = 'USDT', payment_network = 'arbitrum-one', \
         payment_amount_minor = 10000000, payment_exponent = 6, \
         payment_quote_basis = 'usd-parity', \
         payment_finality = 'final', payment_finality_at = $2, \
         revision = revision + 1, updated_at = $2 \
         WHERE id = $1",
    )
    .bind(null_order_id)
    .bind(t_same)
    .execute(&pool)
    .await
    .expect_err("pre-0116 unfenced combined NULL -> final MUST be refused by 0116 trigger");
    assert!(
        old_null_to_final_combined
            .to_string()
            .contains("unfenced USDT payment_finality"),
        "unexpected error on combined NULL -> final: {old_null_to_final_combined}"
    );

    // Two-step (exact pre-0116 record_settlement_rail sequence):
    // Step 1: PaymentTerms::store sets payment_asset = 'USDT' (payment_finality still NULL).
    // Step 2: pre-0116 set_payment_finality sets payment_finality = 'final' without fence bump.
    let mut tx_two_step = pool.begin().await.expect("begin two-step tx");
    sqlx::query(
        "UPDATE orders SET payment_asset = 'USDT', payment_network = 'arbitrum-one', \
         payment_amount_minor = 10000000, payment_exponent = 6, \
         payment_quote_basis = 'usd-parity' WHERE id = $1",
    )
    .bind(null_order_id)
    .execute(&mut *tx_two_step)
    .await
    .expect("step 1 sets payment_asset = USDT while finality is NULL");
    let step2_err = sqlx::query(
        "UPDATE orders SET payment_finality = 'final', payment_finality_at = $2, \
         revision = revision + 1, updated_at = $2 \
         WHERE id = $1 AND payment_asset = 'USDT' \
           AND payment_finality IS DISTINCT FROM 'final'",
    )
    .bind(null_order_id)
    .bind(t_same)
    .execute(&mut *tx_two_step)
    .await
    .expect_err("pre-0116 unfenced two-step NULL -> final MUST be refused by 0116 trigger");
    assert!(
        step2_err
            .to_string()
            .contains("unfenced USDT payment_finality"),
        "unexpected error on two-step NULL -> final: {step2_err}"
    );
    tx_two_step.rollback().await.expect("rollback two-step tx");

    // Reverse two-step bypass attempt: set payment_finality = 'final' while
    // payment_asset IS NULL, then set payment_asset = 'USDT' without fence bump!
    let mut tx_reverse = pool.begin().await.expect("begin reverse tx");
    sqlx::query(
        "UPDATE orders SET payment_finality = 'final', payment_finality_at = $2 WHERE id = $1",
    )
    .bind(null_order_id)
    .bind(t_same)
    .execute(&mut *tx_reverse)
    .await
    .expect("step 1 sets finality while payment_asset is NULL");
    let reverse_err = sqlx::query(
        "UPDATE orders SET payment_asset = 'USDT', payment_network = 'arbitrum-one', \
         payment_amount_minor = 10000000, payment_exponent = 6, \
         payment_quote_basis = 'usd-parity' WHERE id = $1",
    )
    .bind(null_order_id)
    .execute(&mut *tx_reverse)
    .await
    .expect_err("reverse two-step non-USDT -> USDT while already final MUST be refused");
    assert!(
        reverse_err
            .to_string()
            .contains("unfenced USDT payment_finality"),
        "unexpected error on reverse two-step bypass: {reverse_err}"
    );
    tx_reverse.rollback().await.expect("rollback reverse tx");

    // Fenced 0116+ NULL -> final MUST succeed cleanly.
    let null_promoted_fence: i64 = sqlx::query_scalar(
        "UPDATE orders SET payment_asset = 'USDT', payment_network = 'arbitrum-one', \
         payment_amount_minor = 10000000, payment_exponent = 6, \
         payment_quote_basis = 'usd-parity', \
         payment_finality = 'final', payment_finality_at = $2, \
         payment_finality_fence = payment_finality_fence + 1, \
         revision = revision + 1, updated_at = $2 \
         WHERE id = $1 RETURNING payment_finality_fence",
    )
    .bind(null_order_id)
    .bind(t_same)
    .fetch_one(&pool)
    .await
    .expect("fenced 0116+ NULL -> final must succeed");
    assert_eq!(null_promoted_fence, 1);

    // 1. Pre-0116 old-binary SQL attempting `pending -> final` without bumping
    //    `payment_finality_fence` MUST be blocked at the DB layer.
    let old_pending_to_final = sqlx::query(
        "UPDATE orders SET payment_finality = 'final', payment_finality_at = $2, \
         revision = revision + 1, updated_at = $2 \
         WHERE id = $1 AND payment_asset = 'USDT' \
           AND payment_finality IS DISTINCT FROM 'final' \
           AND payment_finality IS DISTINCT FROM 'final'",
    )
    .bind(order_id)
    .bind(t_same)
    .execute(&pool)
    .await;
    assert!(
        old_pending_to_final.is_err(),
        "pre-0116 unfenced pending -> final MUST be blocked by 0116 DB trigger"
    );

    // 2. New 0116+ worker marks the order `reverted` at `t_same`.
    sqlx::query(
        "UPDATE orders SET payment_finality = 'reverted', payment_finality_at = $2, \
         paykit_last_check_completed_at = GREATEST(COALESCE(paykit_last_check_completed_at, $2), $2), \
         payment_finality_fence = payment_finality_fence + 1, \
         revision = revision + 1, updated_at = $2 \
         WHERE id = $1",
    )
    .bind(order_id)
    .bind(t_same)
    .execute(&pool)
    .await
    .expect("new worker marks reverted");

    // 3. Stale pre-0116 old-binary worker wakes up with a stale finalized (or
    //    included) response and executes the exact pre-0116 `UPDATE orders`:
    //    BOTH `reverted -> final` and `reverted -> pending` MUST be blocked!
    for stale_target in ["final", "pending"] {
        let err = sqlx::query(
            "UPDATE orders SET payment_finality = $2, payment_finality_at = $3, \
             revision = revision + 1, updated_at = $3 \
             WHERE id = $1 AND payment_asset = 'USDT' \
               AND payment_finality IS DISTINCT FROM 'final' \
               AND payment_finality IS DISTINCT FROM $2",
        )
        .bind(order_id)
        .bind(stale_target)
        .bind(t_same)
        .execute(&pool)
        .await
        .expect_err(&format!(
            "pre-0116 unfenced reverted -> {stale_target} MUST be refused by DB trigger"
        ));
        assert!(
            err.to_string().contains("unfenced USDT payment_finality"),
            "unexpected DB error for reverted -> {stale_target}: {err}"
        );
    }

    let current_finality: String =
        sqlx::query_scalar("SELECT payment_finality FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .expect("read finality");
    assert_eq!(current_finality, "reverted");

    // 4. Legitimate 0116+ fenced promotion (`reverted -> final` incrementing
    //    `payment_finality_fence`) MUST SUCCEED EVEN ON THE EXACT SAME TIMESTAMP!
    let promoted_fence: i64 = sqlx::query_scalar(
        "UPDATE orders SET payment_finality = 'final', payment_finality_at = $2, \
         paykit_last_check_completed_at = GREATEST(COALESCE(paykit_last_check_completed_at, $2), $2), \
         payment_finality_fence = payment_finality_fence + 1, \
         revision = revision + 1, updated_at = $2 \
         WHERE id = $1 AND payment_asset = 'USDT' \
           AND payment_finality IS DISTINCT FROM 'final' \
         RETURNING payment_finality_fence",
    )
    .bind(order_id)
    .bind(t_same)
    .fetch_one(&pool)
    .await
    .expect("fenced 0116+ reverted -> final must succeed even on same timestamp");
    assert_eq!(promoted_fence, 2);

    // 5. Terminal `final` cannot be changed back even with a fence increment.
    let demote = sqlx::query(
        "UPDATE orders SET payment_finality = 'reverted', payment_finality_at = $2, \
         payment_finality_fence = payment_finality_fence + 1 \
         WHERE id = $1",
    )
    .bind(order_id)
    .bind(t_same)
    .execute(&pool)
    .await
    .expect_err("terminal final -> reverted must be refused");
    assert!(
        demote
            .to_string()
            .contains("terminal USDT payment_finality"),
        "unexpected terminal error: {demote}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0116_blocks_pre_0116_paykit_confirmation_after_paypal_rebind_and_allows_legitimate_paypal(
    pool: PgPool,
) {
    use chrono::Utc;
    use uuid::Uuid;

    let order_id = Uuid::new_v4();
    let payment_id = Uuid::new_v4();
    let seller = marketplace_domain::pubky::encode_pubky(&[33; 32]);
    let buyer = marketplace_domain::pubky::encode_pubky(&[44; 32]);
    let now = Utc::now();

    // Seed an order rebound from Paykit to PayPal (`orders.payment_method = 'paypal'`,
    // `orders.paykit_request_state = NULL`, `orders.fiat_verified_by = NULL`,
    // `payments.adapter = 'paypal'`, `payments.state = 'awaiting_entitlement'`).
    sqlx::query(
        "INSERT INTO orders ( \
             id, buyer_pubky, seller_pubky, state, revision, lines, delivery_address, \
             subtotal_minor, shipping_minor, total_minor, currency, exponent, \
             guarantee_policy_version, payment_id, payment_method, \
             created_at, updated_at \
         ) VALUES ( \
             $1, $2, $3, 'pending_payment', 2, '[]'::jsonb, '{}'::jsonb, \
             2500, 0, 2500, 'USD', 2, \
             1, $4, 'paypal', $5, $5 \
         )",
    )
    .bind(order_id)
    .bind(&buyer)
    .bind(&seller)
    .bind(payment_id)
    .bind(now)
    .execute(&pool)
    .await
    .expect("insert paypal-rebound order");

    sqlx::query(
        "INSERT INTO payments ( \
             id, order_id, buyer_pubky, seller_pubky, revision, adapter, state, \
             confirmations, amount_minor, currency, exponent, created_at, updated_at \
         ) VALUES ( \
             $1, $2, $3, $4, 2, 'paypal', 'awaiting_entitlement', \
             0, 2500, 'USD', 2, $5, $5 \
         )",
    )
    .bind(payment_id)
    .bind(order_id)
    .bind(&buyer)
    .bind(&seller)
    .bind(now)
    .execute(&pool)
    .await
    .expect("insert paypal-rebound payment");

    // 1. Exact pre-0116 Paykit worker confirmation sequence (`129c37dd:workers.rs:3071-3115`):
    //    confirms order + updates `payments.state = 'confirmed'` + sets `orders.paykit_request_state = 'confirmed'`.
    //    Layer 1 (`orders_paykit_request_state_method_guard`) MUST abort the transaction immediately!
    let mut tx_old_full = pool.begin().await.expect("begin old full tx");
    sqlx::query(
        "UPDATE orders SET state = 'paid', revision = revision + 1, updated_at = $2 WHERE id = $1",
    )
    .bind(order_id)
    .bind(now)
    .execute(&mut *tx_old_full)
    .await
    .expect("old worker order state update");
    sqlx::query(
        "UPDATE payments SET state = 'confirmed', revision = revision + 1, updated_at = $2 WHERE id = $1",
    )
    .bind(payment_id)
    .bind(now)
    .execute(&mut *tx_old_full)
    .await
    .expect("old worker payment confirm before commit");
    let err_layer1 = sqlx::query(
        "UPDATE orders SET paykit_request_state = 'confirmed', \
         paykit_seller_confirmation_entered_at = NULL, \
         paykit_seller_confirmation_deadline = NULL, updated_at = $2 WHERE id = $1",
    )
    .bind(order_id)
    .bind(now)
    .execute(&mut *tx_old_full)
    .await
    .expect_err("setting paykit_request_state on paypal order MUST be refused");
    assert!(
        err_layer1.to_string().contains(
            "paykit_request_state (confirmed) cannot be set on non-paykit payment_method (paypal)"
        ),
        "unexpected layer-1 error: {err_layer1}"
    );
    tx_old_full.rollback().await.expect("rollback old full tx");

    // 2. Layer 2 (`payments_fiat_confirmation_provenance_guard` deferred constraint trigger):
    //    even if a pre-0116 statement updates `payments.state = 'confirmed'` WITHOUT touching
    //    `orders.paykit_request_state`, COMMIT MUST FAIL because `orders.fiat_verified_by IS NULL`!
    let mut tx_old_pay_only = pool.begin().await.expect("begin old pay-only tx");
    sqlx::query(
        "UPDATE payments SET state = 'confirmed', revision = revision + 1, updated_at = $2 WHERE id = $1",
    )
    .bind(payment_id)
    .bind(now)
    .execute(&mut *tx_old_pay_only)
    .await
    .expect("deferred trigger waits until commit");
    let err_layer2 = tx_old_pay_only.commit().await.expect_err(
        "confirming paypal payment without orders.fiat_verified_by MUST fail at commit",
    );
    assert!(
        err_layer2
            .to_string()
            .contains("fiat payment confirmation refused on adapter paypal"),
        "unexpected layer-2 error: {err_layer2}"
    );

    let (o_state, p_state): (String, String) = sqlx::query_as(
        "SELECT o.state, p.state FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .expect("read post-rejection state");
    assert_eq!(o_state, "pending_payment");
    assert_eq!(p_state, "awaiting_entitlement");

    // 3. Legitimate PayPal confirmation (including late fiat order where `record_fiat_provenance`
    //    writes `orders.fiat_verified_by = 'gateway'` AFTER `UPDATE payments SET state = 'confirmed'`
    //    inside the same transaction) MUST SUCCEED cleanly!
    let mut tx_legit = pool.begin().await.expect("begin legit late paypal tx");
    sqlx::query(
        "UPDATE payments SET state = 'confirmed', revision = revision + 1, updated_at = $2 WHERE id = $1",
    )
    .bind(payment_id)
    .bind(now)
    .execute(&mut *tx_legit)
    .await
    .expect("legit paypal payment confirm");
    sqlx::query(
        "UPDATE orders SET state = 'paid', fiat_verified_by = 'gateway', \
         fiat_transaction_ref = 'PAYPAL-TXN-0116', revision = revision + 1, updated_at = $2 \
         WHERE id = $1",
    )
    .bind(order_id)
    .bind(now)
    .execute(&mut *tx_legit)
    .await
    .expect("legit record_fiat_provenance");
    tx_legit
        .commit()
        .await
        .expect("legitimate PayPal confirmation with fiat_verified_by MUST commit");

    let (o_final, p_final): (String, String) = sqlx::query_as(
        "SELECT o.state, p.state FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .expect("read confirmed paypal state");
    assert_eq!(o_final, "paid");
    assert_eq!(p_final, "confirmed");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0116_attempt_floor_is_zero_rewrite_and_rewrites_legacy_retry_attempt_resets(
    pool: PgPool,
) {
    use chrono::Utc;
    use uuid::Uuid;

    for table in ["connector_order_push", "connector_order_actions"] {
        let floor_col: Option<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT data_type, is_nullable, column_default FROM information_schema.columns \
             WHERE table_schema = 'public' AND table_name = $1 \
               AND column_name = 'attempt_floor'",
        )
        .bind(table)
        .fetch_optional(&pool)
        .await
        .expect("attempt_floor column lookup");
        assert_eq!(
            floor_col,
            Some((
                "integer".to_string(),
                "NO".to_string(),
                Some("0".to_string())
            )),
            "{table}.attempt_floor must be INTEGER NOT NULL DEFAULT 0"
        );
    }

    // Verify pre-0116 `retry_push` (`SET attempts = 0`) on BOTH push and action
    // is rewritten atomically by `guard_connector_attempts_monotonic` into a
    // monotonic `attempt_floor` bump while fenced unstarted yields still refund
    // cleanly without dropping below `attempt_floor`.
    let seller = marketplace_domain::pubky::encode_pubky(&[55; 32]);
    let conn_id = Uuid::new_v4();
    let order_id = Uuid::new_v4();
    let push_id = Uuid::new_v4();
    let action_id = Uuid::new_v4();
    let now = Utc::now();

    sqlx::query(
        "INSERT INTO connector_connections \
             (id, seller_pubky, provider, shop, status, connected_at, created_at, updated_at) \
         VALUES ($1, $2, 'shopify', 'aba-0116.myshopify.com', 'connected', $3, $3, $3)",
    )
    .bind(conn_id)
    .bind(&seller)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed connection");

    sqlx::query(
        "INSERT INTO connector_order_push \
             (id, connection_id, seller_pubky, pubky_order_id, provider, state, \
              quarantine_reason, attempts, attempt_floor, claim_generation, \
              next_attempt_at, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, 'shopify', 'quarantined', 'max_attempts_exceeded', \
                 2, 0, 2, $5, $5, $5)",
    )
    .bind(push_id)
    .bind(conn_id)
    .bind(&seller)
    .bind(order_id)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed quarantined push at attempts=2");

    sqlx::query(
        "INSERT INTO connector_order_actions \
             (id, push_id, kind, action_key, state, quarantine_reason, payload, \
              attempts, attempt_floor, claim_generation, next_attempt_at, \
              created_at, updated_at) \
         VALUES ($1, $2, 'cancel', 'cancel', 'quarantined', 'push_quarantined', '{}'::jsonb, \
                 2, 0, 2, $3, $3, $3)",
    )
    .bind(action_id)
    .bind(push_id)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed quarantined action at attempts=2");

    // Simulate pre-0116 API replica running legacy `retry_push` (`SET attempts = 0`).
    let (push_attempts, push_floor, push_gen): (i32, i32, i64) = sqlx::query_as(
        "UPDATE connector_order_push SET state = 'sending', quarantine_reason = NULL, \
         attempts = 0, lease_until = $2, next_attempt_at = $2, updated_at = $2 \
         WHERE id = $1 RETURNING attempts, attempt_floor, claim_generation",
    )
    .bind(push_id)
    .bind(now)
    .fetch_one(&pool)
    .await
    .expect("legacy retry_push update on push");
    assert_eq!(
        push_attempts, 3,
        "legacy reset must keep attempts monotonic"
    );
    assert_eq!(push_floor, 3, "legacy reset must advance attempt_floor");
    assert_eq!(push_gen, 3, "legacy reset must advance claim_generation");

    let (act_attempts, act_floor, act_gen): (i32, i32, i64) = sqlx::query_as(
        "UPDATE connector_order_actions SET state = 'pending', quarantine_reason = NULL, \
         attempts = 0, next_attempt_at = $2, updated_at = $2 \
         WHERE id = $1 RETURNING attempts, attempt_floor, claim_generation",
    )
    .bind(action_id)
    .bind(now)
    .fetch_one(&pool)
    .await
    .expect("legacy retry_push update on action");
    assert_eq!(act_attempts, 3);
    assert_eq!(act_floor, 3);
    assert_eq!(act_gen, 3);

    // Fenced 0116+ unstarted yield (4 -> 3, clearing unstarted_claim_attempts)
    // is permitted cleanly and stays >= attempt_floor (3).
    sqlx::query(
        "UPDATE connector_order_push SET attempts = 4, unstarted_claim_attempts = 4, \
         claim_generation = 4 WHERE id = $1",
    )
    .bind(push_id)
    .execute(&pool)
    .await
    .expect("new claim at attempts=4");
    let yielded: (i32, i32) = sqlx::query_as(
        "UPDATE connector_order_push \
         SET attempts = GREATEST(attempts - 1, attempt_floor), \
             unstarted_claim_attempts = NULL \
         WHERE id = $1 AND claim_generation = 4 AND attempts = 4 AND unstarted_claim_attempts = 4 \
         RETURNING attempts, attempt_floor",
    )
    .bind(push_id)
    .fetch_one(&pool)
    .await
    .expect("unstarted yield refunds 4 -> 3 cleanly");
    assert_eq!(yielded, (3, 3));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0116_single_table_transactions_do_not_deadlock_all_live_bidirectional_paths(
    pool: PgPool,
) {
    use chrono::Utc;
    use std::time::Duration;
    use uuid::Uuid;

    assert!(
        MIGRATION_0116.starts_with("-- no-transaction\n"),
        "0116 must run per-table single-table transactions"
    );

    let seller = marketplace_domain::pubky::encode_pubky(&[33; 32]);
    let buyer = marketplace_domain::pubky::encode_pubky(&[44; 32]);
    let now = Utc::now();

    let order_id = Uuid::new_v4();
    let payment_id = Uuid::new_v4();
    let conn_id = Uuid::new_v4();
    let push_id = Uuid::new_v4();

    sqlx::query(
        "INSERT INTO orders ( \
             id, buyer_pubky, seller_pubky, state, revision, lines, delivery_address, \
             subtotal_minor, shipping_minor, total_minor, currency, exponent, \
             guarantee_policy_version, payment_id, payment_method, \
             created_at, updated_at \
         ) VALUES ( \
             $1, $2, $3, 'pending_payment', 1, '[]'::jsonb, '{}'::jsonb, \
             1000, 0, 1000, 'USD', 2, 1, $4, 'paypal', $5, $5 \
         )",
    )
    .bind(order_id)
    .bind(&buyer)
    .bind(&seller)
    .bind(payment_id)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed order");

    sqlx::query(
        "INSERT INTO payments ( \
             id, order_id, buyer_pubky, seller_pubky, revision, adapter, state, \
             confirmations, amount_minor, currency, exponent, created_at, updated_at \
         ) VALUES ( \
             $1, $2, $3, $4, 1, 'paypal', 'awaiting_entitlement', \
             0, 1000, 'USD', 2, $5, $5 \
         )",
    )
    .bind(payment_id)
    .bind(order_id)
    .bind(&buyer)
    .bind(&seller)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed payment");

    sqlx::query(
        "INSERT INTO connector_connections \
             (id, seller_pubky, provider, shop, status, connected_at, created_at, updated_at) \
         VALUES ($1, $2, 'shopify', 'conc-0116.myshopify.com', 'connected', $3, $3, $3)",
    )
    .bind(conn_id)
    .bind(&seller)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed connection");

    sqlx::query(
        "INSERT INTO connector_order_push \
             (id, connection_id, seller_pubky, pubky_order_id, provider, state, \
              attempts, attempt_floor, claim_generation, next_attempt_at, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, 'shopify', 'pending', 1, 0, 1, $5, $5, $5)",
    )
    .bind(push_id)
    .bind(conn_id)
    .bind(&seller)
    .bind(order_id)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed push");

    async fn run_0116_direct(
        mut conn: sqlx::pool::PoolConnection<sqlx::Postgres>,
    ) -> Result<(), sqlx::Error> {
        sqlx::Executor::execute(&mut *conn, MIGRATION_0116).await?;
        Ok(())
    }

    async fn wait_for_mig_blocked_on(pool: &PgPool, mig_pid: i32, table: &str, label: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_locks \
                     WHERE pid = $1 AND relation = $2::regclass AND NOT granted \
                 )",
            )
            .bind(mig_pid)
            .bind(table)
            .fetch_one(pool)
            .await
            .expect("poll pg_locks");
            if waiting {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{label}: migration 0116 never waited on {table}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn assert_zero_other_table_locks(pool: &PgPool, mig_pid: i32, table: &str, label: &str) {
        let other: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_locks l \
             JOIN pg_class c ON c.oid = l.relation \
             WHERE l.pid = $1 AND l.granted AND c.relnamespace = 'public'::regnamespace \
               AND c.relkind = 'r' AND c.relname <> $2",
        )
        .bind(mig_pid)
        .bind(table)
        .fetch_one(pool)
        .await
        .expect("count other locks");
        assert_eq!(
            other, 0,
            "{label}: 0116 MUST hold zero locks on any other table while waiting on {table}"
        );
    }

    // === Pattern A: Live payment confirmation (`payments` ROW EXCLUSIVE -> `orders` FOR UPDATE) ===
    // Drop `payments` trigger first so Transaction 1 takes `ShareRowExclusiveLock` on `payments`
    // (fresh pre-0116 -> 0116 upgrade).
    sqlx::query("DROP TRIGGER IF EXISTS payments_fiat_confirmation_provenance_guard ON payments")
        .execute(&pool)
        .await
        .expect("drop payments trigger for pattern A");
    {
        let mut tx_a = pool.begin().await.expect("begin confirm tx");
        sqlx::query("UPDATE payments SET updated_at = $2 WHERE id = $1")
            .bind(payment_id)
            .bind(now)
            .execute(&mut *tx_a)
            .await
            .expect("lock payments");

        let mut mig_conn = pool.acquire().await.expect("acquire mig conn A");
        let mig_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *mig_conn)
            .await
            .expect("mig pid A");
        let mig_handle = tokio::spawn(run_0116_direct(mig_conn));

        wait_for_mig_blocked_on(&pool, mig_pid, "payments", "pattern A confirm").await;
        assert_zero_other_table_locks(&pool, mig_pid, "payments", "pattern A confirm").await;

        let _: Uuid = sqlx::query_scalar("SELECT id FROM orders WHERE id = $1 FOR UPDATE")
            .bind(order_id)
            .fetch_one(&mut *tx_a)
            .await
            .expect("pattern A confirm locks orders cleanly");
        tx_a.commit().await.expect("commit confirm tx");
        mig_handle
            .await
            .expect("join A")
            .expect("pattern A 0116 completes cleanly");
    }

    // === Pattern B: Live checkout (`INSERT INTO orders` -> `INSERT INTO payments`) ===
    // Under single-tx `payments -> orders` 0116 this triggers a real PG `40P01` deadlock!
    {
        let new_oid = Uuid::new_v4();
        let new_pid = Uuid::new_v4();
        let mut tx_b = pool.begin().await.expect("begin checkout tx");
        sqlx::query(
            "INSERT INTO orders ( \
                 id, buyer_pubky, seller_pubky, state, revision, lines, delivery_address, \
                 subtotal_minor, shipping_minor, total_minor, currency, exponent, \
                 guarantee_policy_version, payment_id, payment_method, \
                 created_at, updated_at \
             ) VALUES ( \
                 $1, $2, $3, 'pending_payment', 1, '[]'::jsonb, '{}'::jsonb, \
                 1000, 0, 1000, 'USD', 2, 1, $4, 'paypal', $5, $5 \
             )",
        )
        .bind(new_oid)
        .bind(&buyer)
        .bind(&seller)
        .bind(new_pid)
        .bind(now)
        .execute(&mut *tx_b)
        .await
        .expect("checkout INSERT orders");

        let mut mig_conn = pool.acquire().await.expect("acquire mig conn B");
        let mig_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *mig_conn)
            .await
            .expect("mig pid B");
        let mig_handle = tokio::spawn(run_0116_direct(mig_conn));

        wait_for_mig_blocked_on(&pool, mig_pid, "orders", "pattern B checkout").await;
        assert_zero_other_table_locks(&pool, mig_pid, "orders", "pattern B checkout").await;

        sqlx::query(
            "INSERT INTO payments ( \
                 id, order_id, buyer_pubky, seller_pubky, revision, adapter, state, \
                 confirmations, amount_minor, currency, exponent, created_at, updated_at \
             ) VALUES ( \
                 $1, $2, $3, $4, 1, 'paypal', 'awaiting_entitlement', \
                 0, 1000, 'USD', 2, $5, $5 \
             )",
        )
        .bind(new_pid)
        .bind(new_oid)
        .bind(&buyer)
        .bind(&seller)
        .bind(now)
        .execute(&mut *tx_b)
        .await
        .expect("pattern B checkout INSERT payments must not deadlock with 0116");
        tx_b.commit().await.expect("commit checkout tx");
        mig_handle
            .await
            .expect("join B")
            .expect("pattern B 0116 completes cleanly");
    }

    // === Pattern C: Live PayPal refund (`SELECT orders` ACCESS SHARE -> `SELECT payments FOR UPDATE`) ===
    // Under single-tx `payments EXCLUSIVE -> orders ACCESS EXCLUSIVE` 0116 this triggers `40P01`!
    {
        let mut tx_c = pool.begin().await.expect("begin paypal refund tx");
        let _: Uuid = sqlx::query_scalar("SELECT id FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&mut *tx_c)
            .await
            .expect("paypal refund SELECT orders (ACCESS SHARE)");

        let mut mig_conn = pool.acquire().await.expect("acquire mig conn C");
        let mig_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *mig_conn)
            .await
            .expect("mig pid C");
        let mig_handle = tokio::spawn(run_0116_direct(mig_conn));

        wait_for_mig_blocked_on(&pool, mig_pid, "orders", "pattern C paypal refund").await;
        assert_zero_other_table_locks(&pool, mig_pid, "orders", "pattern C paypal refund").await;

        let _: Uuid = sqlx::query_scalar("SELECT id FROM payments WHERE id = $1 FOR UPDATE")
            .bind(payment_id)
            .fetch_one(&mut *tx_c)
            .await
            .expect("pattern C paypal refund SELECT payments FOR UPDATE must not deadlock");
        tx_c.commit().await.expect("commit paypal refund tx");
        mig_handle
            .await
            .expect("join C")
            .expect("pattern C 0116 completes cleanly");
    }

    // === Pattern D: Live connector `mark_created` (`UPDATE connector_order_push` -> `UPDATE orders`) ===
    // Under single-tx `orders -> connector_order_push` 0116 this triggers a real PG `40P01` deadlock!
    {
        let mut tx_d = pool.begin().await.expect("begin mark_created tx");
        sqlx::query("UPDATE connector_order_push SET updated_at = $2 WHERE id = $1")
            .bind(push_id)
            .bind(now)
            .execute(&mut *tx_d)
            .await
            .expect("mark_created UPDATE connector_order_push");

        let mut mig_conn = pool.acquire().await.expect("acquire mig conn D");
        let mig_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *mig_conn)
            .await
            .expect("mig pid D");
        let mig_handle = tokio::spawn(run_0116_direct(mig_conn));

        wait_for_mig_blocked_on(
            &pool,
            mig_pid,
            "connector_order_push",
            "pattern D mark_created",
        )
        .await;
        assert_zero_other_table_locks(
            &pool,
            mig_pid,
            "connector_order_push",
            "pattern D mark_created",
        )
        .await;

        sqlx::query("UPDATE orders SET updated_at = $2 WHERE id = $1")
            .bind(order_id)
            .bind(now)
            .execute(&mut *tx_d)
            .await
            .expect("pattern D mark_created UPDATE orders must not deadlock");
        tx_d.commit().await.expect("commit mark_created tx");
        mig_handle
            .await
            .expect("join D")
            .expect("pattern D 0116 completes cleanly");
    }
}
