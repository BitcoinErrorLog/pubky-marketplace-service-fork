//! Migration 0115: verifies `paykit_attempt_resolutions` schema, constraints,
//! backfill idempotency, trigger capture of pre-0115 resolutions and reopens,
//! and direct rerunnability.

use chrono::Utc;
use sqlx::PgPool;
use uuid::Uuid;

const MIGRATION_0115: &str = include_str!("../migrations/0115_paykit_attempt_resolutions.sql");

async fn seed_minimal_order(pool: &PgPool) -> Uuid {
    let order_id = Uuid::new_v4();
    let payment_id = Uuid::new_v4();
    let now = Utc::now();
    sqlx::query(
        "INSERT INTO orders \
         (id, buyer_pubky, seller_pubky, revision, state, lines, \
          subtotal_minor, shipping_minor, total_minor, currency, exponent, \
          payment_id, created_at, updated_at) \
         VALUES ($1, 'buyer_0115', 'seller_0115', 1, 'paid', '[]'::jsonb, \
                 1000, 0, 1000, 'USD', 2, $2, $3, $3)",
    )
    .bind(order_id)
    .bind(payment_id)
    .bind(now)
    .execute(pool)
    .await
    .expect("seed order");
    order_id
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0115_is_rerunnable_backfills_and_trigger_captures_old_binary_writes(
    pool: PgPool,
) {
    for pass in 1..=2 {
        let mut tx = pool.begin().await.expect("begin replay tx");
        sqlx::raw_sql(MIGRATION_0115)
            .execute(&mut *tx)
            .await
            .unwrap_or_else(|error| panic!("0115 replay pass {pass} failed: {error}"));
        tx.commit().await.expect("commit replay tx");
    }

    let table: Option<String> =
        sqlx::query_scalar("SELECT to_regclass('paykit_attempt_resolutions')::text")
            .fetch_one(&pool)
            .await
            .expect("table lookup");
    assert_eq!(table.as_deref(), Some("paykit_attempt_resolutions"));

    let index_valid: Option<bool> = sqlx::query_scalar(
        "SELECT i.indisvalid \
         FROM pg_index i \
         JOIN pg_class c ON c.oid = i.indexrelid \
         WHERE c.relname = 'paykit_attempt_resolutions_order_invoice_idx'",
    )
    .fetch_optional(&pool)
    .await
    .expect("index lookup");
    assert_eq!(index_valid, Some(true));

    // 1. Simulate a pre-0115 resolved row (temporarily remove trigger to mimic
    //    pre-0115 state, insert resolved row, then replay 0115 twice).
    let order_backfill = seed_minimal_order(&pool).await;
    let inv_backfill = Uuid::new_v4();
    let now = Utc::now();
    sqlx::query(
        "DROP TRIGGER IF EXISTS paykit_superseded_attempts_capture_resolution \
         ON paykit_superseded_attempts",
    )
    .execute(&pool)
    .await
    .expect("drop trigger to simulate pre-0115 state");
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, \
          closed_at, observation, review_reason, resolution_outcome, \
          resolution_note, resolved_by, resolved_at) \
         VALUES ($1, $2, 'upstream', $3, 'op-backfill', 3600, 'USD', 10000, $4, \
                 'resolved', $4, '{\"status\":\"usdt_finality_pending\"}'::jsonb, \
                 'detected_unconfirmed', 'refunded', '0xpre0115_backfill_tx', \
                 'ops-legacy', $4)",
    )
    .bind(order_backfill)
    .bind(inv_backfill)
    .bind(Uuid::new_v4())
    .bind(now)
    .execute(&pool)
    .await
    .expect("insert pre-0115 resolved row");

    for pass in 1..=2 {
        let mut tx = pool.begin().await.expect("begin backfill replay");
        sqlx::raw_sql(MIGRATION_0115)
            .execute(&mut *tx)
            .await
            .unwrap_or_else(|error| panic!("0115 backfill pass {pass} failed: {error}"));
        tx.commit().await.expect("commit backfill replay");
    }
    let backfilled: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
        "SELECT action, note, operator, observation_status FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_backfill)
    .bind(inv_backfill)
    .fetch_all(&pool)
    .await
    .expect("read backfilled resolutions");
    assert_eq!(
        backfilled,
        vec![(
            "refunded".to_string(),
            "0xpre0115_backfill_tx".to_string(),
            "ops-legacy".to_string(),
            Some("usdt_finality_pending".to_string()),
        )],
        "0115 backfill must capture pre-0115 resolved rows exactly once across reruns"
    );

    // 2. Simulate an old pre-0115 binary updating needs_review -> resolved
    //    and then reopening resolved -> needs_review (clearing resolution_*):
    //    trigger must capture the refund and keep it intact after reopen.
    let order_trig = seed_minimal_order(&pool).await;
    let inv_trig = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, \
          closed_at, observation, review_reason) \
         VALUES ($1, $2, 'upstream', $3, 'op-trig', 3600, 'USD', 10000, $4, \
                 'needs_review', $4, '{\"status\":\"usdt_finality_reverted\"}'::jsonb, \
                 'detected_unconfirmed')",
    )
    .bind(order_trig)
    .bind(inv_trig)
    .bind(Uuid::new_v4())
    .bind(now)
    .execute(&pool)
    .await
    .expect("insert needs_review row");

    // Pre-0115 resolve (raw SQL, no app-level insert into paykit_attempt_resolutions).
    sqlx::query(
        "UPDATE paykit_superseded_attempts SET state = 'resolved', \
         resolution_outcome = 'refunded', resolution_note = '0xold_binary_refund', \
         resolved_by = 'ops-old', resolved_at = $3 \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_trig)
    .bind(inv_trig)
    .bind(now)
    .execute(&pool)
    .await
    .expect("old-binary resolve");

    // Pre-0115 second-rail reopen clearing all resolution columns.
    sqlx::query(
        "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
         review_reason = 'payment_settled', \
         observation = '{\"status\":\"second_rail\"}'::jsonb, \
         resolution_outcome = NULL, resolution_note = NULL, \
         resolved_by = NULL, resolved_at = NULL \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_trig)
    .bind(inv_trig)
    .execute(&pool)
    .await
    .expect("old-binary reopen");

    let captured: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
        "SELECT action, note, operator, observation_status FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_trig)
    .bind(inv_trig)
    .fetch_all(&pool)
    .await
    .expect("captured resolution rows");
    assert_eq!(
        captured,
        vec![(
            "refunded".to_string(),
            "0xold_binary_refund".to_string(),
            "ops-old".to_string(),
            Some("usdt_finality_reverted".to_string()),
        )],
        "trigger must capture old-binary refund once and preserve it across old-binary reopen"
    );

    // 3. Verify `paykit_attempt_resolutions` has NO database-level FK onto
    //    `orders(id)` so pre-0115 resolvers cannot deadlock via RI FOR KEY SHARE.
    let fk_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_constraint \
         WHERE conrelid = 'paykit_attempt_resolutions'::regclass AND contype = 'f'",
    )
    .fetch_one(&pool)
    .await
    .expect("fk count");
    assert_eq!(
        fk_count, 0,
        "paykit_attempt_resolutions must omit orders FK to prevent pre-0115 AB/BA deadlocks"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn pre_0115_resolve_sql_without_orders_prelock_has_zero_deadlock_against_orders_for_update(
    pool: PgPool,
) {
    let order_id = seed_minimal_order(&pool).await;
    let invoice_id = Uuid::new_v4();
    let now = Utc::now();
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, \
          closed_at, observation, review_reason) \
         VALUES ($1, $2, 'upstream', $3, 'op-deadlock-pre0115', 3600, 'USD', 10000, $4, \
                 'needs_review', $4, '{\"status\":\"usdt_finality_pending\"}'::jsonb, \
                 'detected_unconfirmed')",
    )
    .bind(order_id)
    .bind(invoice_id)
    .bind(Uuid::new_v4())
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed needs_review");

    // Connection A holds `orders FOR UPDATE` (simulating live finality recheck
    // / settled poll / confirm_usdt_finality).
    let mut tx_a = pool.begin().await.expect("begin tx A");
    let _: (i32,) = sqlx::query_as("SELECT 1 FROM orders WHERE id = $1 FOR UPDATE")
        .bind(order_id)
        .fetch_one(&mut *tx_a)
        .await
        .expect("lock orders FOR UPDATE");

    // Connection B runs EXACT pre-0115 `resolve_needs_review` SQL (locking
    // `paykit_superseded_attempts FOR UPDATE` WITHOUT locking `orders` first!).
    // Because `paykit_attempt_resolutions` has no FK onto `orders(id)`, B fires
    // the 0115 trigger, inserts into `paykit_attempt_resolutions`, and commits
    // immediately without waiting on `orders` or causing 40P01!
    let pool_b = pool.clone();
    let task_b = tokio::spawn(async move {
        let mut tx_b = pool_b.begin().await?;
        let _: (String,) = sqlx::query_as(
            "SELECT review_reason FROM paykit_superseded_attempts \
             WHERE order_id = $1 AND invoice_id = $2 AND state = 'needs_review' FOR UPDATE",
        )
        .bind(order_id)
        .bind(invoice_id)
        .fetch_one(&mut *tx_b)
        .await?;
        sqlx::query(
            "UPDATE paykit_superseded_attempts SET state = 'resolved', \
             resolution_outcome = 'refunded', resolution_note = '0xpre0115_no_deadlock', \
             resolved_by = 'ops-legacy', resolved_at = $3 \
             WHERE order_id = $1 AND invoice_id = $2 AND state = 'needs_review'",
        )
        .bind(order_id)
        .bind(invoice_id)
        .bind(now)
        .execute(&mut *tx_b)
        .await?;
        tx_b.commit().await
    });

    tokio::time::timeout(std::time::Duration::from_secs(5), task_b)
        .await
        .expect("pre-0115 resolve must not block on orders FOR UPDATE")
        .expect("join B")
        .expect("pre-0115 resolve commits with zero 40P01 deadlock");

    // Connection A now checks `paykit_superseded_attempts FOR UPDATE` and
    // `paykit_attempt_resolutions`: zero deadlock, refund is visible!
    let outcome_a: (String, Option<String>) = sqlx::query_as(
        "SELECT state, resolution_outcome FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2 FOR UPDATE",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_one(&mut *tx_a)
    .await
    .expect("tx A locks attempt row cleanly");
    assert_eq!(
        outcome_a,
        ("resolved".to_string(), Some("refunded".to_string()))
    );
    let captured_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2 AND action = 'refunded'",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_one(&mut *tx_a)
    .await
    .expect("count captured");
    assert_eq!(captured_count, 1);
    tx_a.commit().await.expect("commit tx A");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0115_trigger_lock_serializes_concurrent_pre_0115_resolve_and_reopen_with_zero_gap(
    pool: PgPool,
) {
    let order_id = seed_minimal_order(&pool).await;
    let invoice_id = Uuid::new_v4();
    let now = Utc::now();
    sqlx::query(
        "DROP TRIGGER IF EXISTS paykit_superseded_attempts_capture_resolution \
         ON paykit_superseded_attempts",
    )
    .execute(&pool)
    .await
    .expect("drop trigger");
    sqlx::query("DELETE FROM paykit_attempt_resolutions")
        .execute(&pool)
        .await
        .expect("clear resolutions");
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, \
          closed_at, observation, review_reason) \
         VALUES ($1, $2, 'upstream', $3, 'op-gap-test', 3600, 'USD', 10000, $4, \
                 'needs_review', $4, '{\"status\":\"usdt_finality_pending\"}'::jsonb, \
                 'detected_unconfirmed')",
    )
    .bind(order_id)
    .bind(invoice_id)
    .bind(Uuid::new_v4())
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed open row");

    // Start migration 0115 inside an open transaction; once `CREATE TRIGGER`
    // executes, Postgres holds SHARE ROW EXCLUSIVE on `paykit_superseded_attempts`
    // until commit (covering the backfill that runs afterward in the same tx).
    let mut mig_tx = pool.begin().await.expect("begin mig tx");
    sqlx::raw_sql(MIGRATION_0115)
        .execute(&mut *mig_tx)
        .await
        .expect("run 0115 inside open tx");

    // Spawn concurrent pre-0115 resolve -> reopen while mig_tx has NOT yet committed.
    // Because CREATE TRIGGER ran before the backfill and holds SHARE ROW EXCLUSIVE,
    // this writer MUST block until mig_tx commits and then fire the new trigger!
    let pool_old = pool.clone();
    let old_writer = tokio::spawn(async move {
        sqlx::query(
            "UPDATE paykit_superseded_attempts SET state = 'resolved', \
             resolution_outcome = 'refunded', resolution_note = '0xconcurrent_gap_refund', \
             resolved_by = 'ops-legacy', resolved_at = $3 \
             WHERE order_id = $1 AND invoice_id = $2",
        )
        .bind(order_id)
        .bind(invoice_id)
        .bind(now)
        .execute(&pool_old)
        .await?;
        sqlx::query(
            "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
             review_reason = 'payment_settled', \
             observation = '{\"status\":\"second_rail\"}'::jsonb, \
             resolution_outcome = NULL, resolution_note = NULL, \
             resolved_by = NULL, resolved_at = NULL \
             WHERE order_id = $1 AND invoice_id = $2",
        )
        .bind(order_id)
        .bind(invoice_id)
        .execute(&pool_old)
        .await?;
        Ok::<(), sqlx::Error>(())
    });

    // Confirm the concurrent pre-0115 writer is blocked behind 0115's table lock.
    let mut blocked = false;
    for _ in 0..100 {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND wait_event_type = 'Lock' \
               AND query LIKE '%UPDATE paykit_superseded_attempts SET state = ''resolved''%'",
        )
        .fetch_one(&pool)
        .await
        .expect("check blocked writer");
        if waiting > 0 {
            blocked = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        blocked,
        "migration 0115 CREATE TRIGGER must hold SHARE ROW EXCLUSIVE through backfill and commit"
    );

    mig_tx.commit().await.expect("commit 0115");
    old_writer
        .await
        .expect("join old writer")
        .expect("old writer completes after 0115 commit");

    // Even though the pre-0115 writer resolved and immediately reopened (clearing
    // resolution_*), the newly committed trigger captured the refund with zero gap!
    let captured: Vec<(String, String)> = sqlx::query_as(
        "SELECT action, note FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_all(&pool)
    .await
    .expect("read captured rows");
    assert_eq!(
        captured,
        vec![(
            "refunded".to_string(),
            "0xconcurrent_gap_refund".to_string()
        )],
        "trigger-before-backfill must close the mixed-version visibility gap completely"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0115_backfills_and_heals_refund_tx_hash_and_fences_mixed_version_cross_order_duplicates(
    pool: PgPool,
) {
    let now = Utc::now();
    let order_a = seed_minimal_order(&pool).await;
    let order_b = seed_minimal_order(&pool).await;
    let order_c = seed_minimal_order(&pool).await;
    let order_d = seed_minimal_order(&pool).await;

    // Make orders A..D USDT orders (and keep order_e non-USDT to verify PayPal/BTC are untouched).
    for id in [order_a, order_b, order_c, order_d] {
        sqlx::query("UPDATE orders SET payment_method = 'usdt' WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await
            .expect("mark order usdt");
    }

    // 1. Pre-r7k backfill: seed a `paykit_attempt_resolutions` row with
    //    `action = 'refunded'`, `refund_tx_hash = NULL`, and a valid nonzero
    //    Arbitrum hash in `note`, then rerun migration 0115.
    let hash_backfill_upper =
        "  0xABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789  ";
    let hash_backfill = "0xabcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
    let inv_backfill = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO paykit_attempt_resolutions \
         (id, order_id, invoice_id, action, note, operator, recorded_at, refund_tx_hash) \
         VALUES ($1, $2, $3, 'refunded', $4, 'ops-legacy', $5, NULL)",
    )
    .bind(Uuid::new_v4())
    .bind(order_a)
    .bind(inv_backfill)
    .bind(hash_backfill_upper)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed pre-r7k null refund_tx_hash row");

    let mut tx = pool.begin().await.expect("begin 0115 rerun");
    sqlx::raw_sql(MIGRATION_0115)
        .execute(&mut *tx)
        .await
        .expect("rerun 0115");
    tx.commit().await.expect("commit 0115 rerun");

    let backfilled: Option<String> = sqlx::query_scalar(
        "SELECT refund_tx_hash FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_a)
    .bind(inv_backfill)
    .fetch_one(&pool)
    .await
    .expect("load backfilled hash");
    assert_eq!(backfilled.as_deref(), Some(hash_backfill));

    // That backfilled hash now blocks another order from claiming it via raw
    // pre-0115 `orders.external_refund` write (SQLSTATE 23505).
    let err = sqlx::query(
        "UPDATE orders SET external_refund = jsonb_build_object('transaction_id', $2) WHERE id = $1",
    )
    .bind(order_b)
    .bind(hash_backfill)
    .execute(&pool)
    .await
    .expect_err("backfilled hash must block cross-order orders.external_refund write");
    assert_eq!(
        err.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("23505")
    );

    // 2. Trigger-heal: if a matching `paykit_attempt_resolutions` row exists
    //    with `refund_tx_hash IS NULL`, `capture_paykit_attempt_resolution()`
    //    populates `refund_tx_hash` in place instead of skipping via NOT EXISTS.
    let hash_heal = "0x111122223333444455556666777788889999aaaabbbbccccddddeeeeffff0001";
    let inv_heal = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, \
          closed_at, observation, review_reason, resolution_outcome, \
          resolution_note, resolved_by, resolved_at) \
         VALUES ($1, $2, 'upstream', $3, 'op-heal', 3600, 'USD', 10000, $4, \
                 'resolved', $4, '{\"status\":\"usdt_finality_pending\"}'::jsonb, \
                 'detected_unconfirmed', 'refunded', $5, 'ops-heal', $4)",
    )
    .bind(order_a)
    .bind(inv_heal)
    .bind(Uuid::new_v4())
    .bind(now)
    .bind(hash_heal)
    .execute(&pool)
    .await
    .expect("seed resolved attempt");
    // Simulate a legacy row whose `refund_tx_hash` was still NULL.
    sqlx::query(
        "UPDATE paykit_attempt_resolutions SET refund_tx_hash = NULL \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_a)
    .bind(inv_heal)
    .execute(&pool)
    .await
    .expect("null out refund_tx_hash");
    // Reopening the superseded attempt triggers `capture_paykit_attempt_resolution()`
    // which must heal the NULL `refund_tx_hash` in place without duplicating the row.
    sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET state = 'needs_review', resolution_outcome = NULL, resolution_note = NULL, \
             resolved_by = NULL, resolved_at = NULL \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_a)
    .bind(inv_heal)
    .execute(&pool)
    .await
    .expect("reopen attempt to trigger heal");
    let healed_rows: Vec<Option<String>> = sqlx::query_scalar(
        "SELECT refund_tx_hash FROM paykit_attempt_resolutions \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_a)
    .bind(inv_heal)
    .fetch_all(&pool)
    .await
    .expect("read healed rows");
    assert_eq!(healed_rows, vec![Some(hash_heal.to_string())]);

    // 3. Mixed-version Direction A: new `paykit_attempt_resolutions` insert for
    //    Order C blocks raw pre-0115 `UPDATE orders SET external_refund = ...`
    //    with the same hash (even mixed case) on Order D (SQLSTATE 23505).
    let hash_dir_a = "0x22223333444455556666777788889999aaaabbbbccccddddeeeeffff00001234";
    let hash_dir_a_upper = "0x22223333444455556666777788889999AAAABBBBCCCCDDDDEEEEFFFF00001234";
    sqlx::query(
        "INSERT INTO paykit_attempt_resolutions \
         (id, order_id, invoice_id, action, note, operator, recorded_at, refund_tx_hash) \
         VALUES ($1, $2, $3, 'refunded', $4, 'ops-new', $5, $4)",
    )
    .bind(Uuid::new_v4())
    .bind(order_c)
    .bind(Uuid::new_v4())
    .bind(hash_dir_a)
    .bind(now)
    .execute(&pool)
    .await
    .expect("insert resolution on order C");
    let dir_a_err = sqlx::query(
        "UPDATE orders SET external_refund = jsonb_build_object('transaction_id', $2) WHERE id = $1",
    )
    .bind(order_d)
    .bind(hash_dir_a_upper)
    .execute(&pool)
    .await
    .expect_err("order D must be rejected with 23505");
    assert_eq!(
        dir_a_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23505")
    );

    // 4. Mixed-version Direction B: raw `UPDATE orders SET external_refund = ...`
    //    on Order C blocks raw pre-0115 `UPDATE paykit_superseded_attempts SET
    //    state = 'resolved', resolution_outcome = 'refunded', resolution_note = hash`
    //    on Order D (rolled back by trigger with SQLSTATE 23505), while same-order
    //    reconciliation on Order C succeeds cleanly!
    let hash_dir_b = "0x3333444455556666777788889999aaaabbbbccccddddeeeeffff000012345678";
    sqlx::query(
        "UPDATE orders SET external_refund = jsonb_build_object('transaction_id', $2) WHERE id = $1",
    )
    .bind(order_c)
    .bind(hash_dir_b)
    .execute(&pool)
    .await
    .expect("record external_refund on order C");

    let inv_d = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, closed_at, \
          observation, review_reason) \
         VALUES ($1, $2, 'upstream', $3, 'op-d', 3600, 'USD', 10000, $4, \
                 'needs_review', $4, '{}'::jsonb, 'payment_settled')",
    )
    .bind(order_d)
    .bind(inv_d)
    .bind(Uuid::new_v4())
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed attempt on order D");
    let dir_b_err = sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET state = 'resolved', resolution_outcome = 'refunded', \
             resolution_note = $3, resolved_by = 'ops-pre0115', resolved_at = $4 \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_d)
    .bind(inv_d)
    .bind(hash_dir_b)
    .bind(now)
    .execute(&pool)
    .await
    .expect_err("raw pre-0115 attempt resolve on order D must fail with 23505");
    assert_eq!(
        dir_b_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23505")
    );
    let state_d: String = sqlx::query_scalar(
        "SELECT state FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_d)
    .bind(inv_d)
    .fetch_one(&pool)
    .await
    .expect("read rolled-back order D state");
    assert_eq!(state_d, "needs_review");

    // Same-order cross-obligation reuse (Order C's `orders.external_refund` hash
    // reused on a distinct `paykit_superseded_attempts` obligation on Order C)
    // MUST also be rejected with SQLSTATE 23505 (per-obligation uniqueness)!
    let inv_c = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, closed_at, \
          observation, review_reason) \
         VALUES ($1, $2, 'upstream', $3, 'op-c', 3600, 'USD', 10000, $4, \
                 'needs_review', $4, '{}'::jsonb, 'payment_settled')",
    )
    .bind(order_c)
    .bind(inv_c)
    .bind(Uuid::new_v4())
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed attempt on order C");
    let same_order_cross_obligation_err = sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET state = 'resolved', resolution_outcome = 'refunded', \
             resolution_note = $3, resolved_by = 'ops-same-order', resolved_at = $4 \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_c)
    .bind(inv_c)
    .bind(hash_dir_b)
    .bind(now)
    .execute(&pool)
    .await
    .expect_err("reusing Order C external_refund hash on same-order attempt resolution must fail with 23505");
    assert_eq!(
        same_order_cross_obligation_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23505")
    );
    // Distinct hash on Order C's attempt succeeds, and reusing THAT attempt's
    // hash on a second distinct released attempt on Order C is rejected (23505)!
    let hash_inv_c = "0x3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c";
    sqlx::query(
        "UPDATE paykit_superseded_attempts \
         SET state = 'resolved', resolution_outcome = 'refunded', \
             resolution_note = $3, resolved_by = 'ops-same-order', resolved_at = $4 \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_c)
    .bind(inv_c)
    .bind(hash_inv_c)
    .bind(now)
    .execute(&pool)
    .await
    .expect("distinct hash on order C attempt succeeds");
    let same_order_second_attempt_err = sqlx::query(
        "INSERT INTO paykit_attempt_resolutions \
         (id, order_id, invoice_id, action, note, operator, recorded_at, refund_tx_hash) \
         VALUES ($1, $2, $3, 'refunded', $4, 'ops-same-order', $5, $4)",
    )
    .bind(Uuid::new_v4())
    .bind(order_c)
    .bind(Uuid::new_v4())
    .bind(hash_inv_c)
    .bind(now)
    .execute(&pool)
    .await
    .expect_err("reusing hash across two released attempts on same order must fail with 23505");
    assert_eq!(
        same_order_second_attempt_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23505")
    );
    // Legitimate unrelated update on Order C keeping the same external_refund succeeds!
    sqlx::query("UPDATE orders SET updated_at = $2 WHERE id = $1")
        .bind(order_c)
        .bind(now)
        .execute(&pool)
        .await
        .expect("unrelated update on order C keeping same external_refund must succeed");

    // 5. All-zero sentinel rejected (23514); non-USDT non-0x refund ids untouched.
    let zero_err = sqlx::query(
        "UPDATE orders SET external_refund = jsonb_build_object('transaction_id', $2) WHERE id = $1",
    )
    .bind(order_d)
    .bind("0x0000000000000000000000000000000000000000000000000000000000000000")
    .execute(&pool)
    .await
    .expect_err("all-zero hash must fail with 23514");
    assert_eq!(
        zero_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23514")
    );

    let paypal_1 = seed_minimal_order(&pool).await;
    let paypal_2 = seed_minimal_order(&pool).await;
    for id in [paypal_1, paypal_2] {
        sqlx::query(
            "UPDATE orders SET payment_method = 'paypal', \
             external_refund = '{\"transaction_id\":\"PAYPAL-REF-123\"}'::jsonb \
             WHERE id = $1",
        )
        .bind(id)
        .execute(&pool)
        .await
        .expect("non-USDT external refund strings remain unaffected");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0115_upgrades_and_reruns_cleanly_with_historical_duplicate_hashes_while_fencing_new_writes(
    pool: PgPool,
) {
    let now = Utc::now();
    let order_1 = seed_minimal_order(&pool).await;
    let order_2 = seed_minimal_order(&pool).await;
    let order_3 = seed_minimal_order(&pool).await;
    let order_4 = seed_minimal_order(&pool).await;
    let order_5 = seed_minimal_order(&pool).await;
    for id in [order_1, order_2, order_3, order_4, order_5] {
        sqlx::query("UPDATE orders SET payment_method = 'usdt' WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await
            .expect("mark order usdt");
    }

    // Simulate a pre-0115 database containing historical cross-order duplicate
    // Arbitrum hashes (which were possible before 0115 introduced DB triggers):
    //   - Case A: Order 1 `orders.external_refund` + Order 2 `paykit_superseded_attempts.resolution_note`
    //     + pre-r7k `paykit_attempt_resolutions` row with NULL `refund_tx_hash` sharing `hist_hash_a`.
    //   - Case B: Order 3 + Order 4 `paykit_superseded_attempts.resolution_note` sharing `hist_hash_b`.
    sqlx::query("DROP TRIGGER IF EXISTS orders_usdt_refund_tx_uniqueness ON orders")
        .execute(&pool)
        .await
        .expect("drop orders uniqueness trigger");
    sqlx::query(
        "DROP TRIGGER IF EXISTS paykit_superseded_attempts_capture_resolution \
         ON paykit_superseded_attempts",
    )
    .execute(&pool)
    .await
    .expect("drop capture trigger");
    sqlx::query(
        "DROP TRIGGER IF EXISTS paykit_attempt_resolutions_usdt_refund_tx_uniqueness \
         ON paykit_attempt_resolutions",
    )
    .execute(&pool)
    .await
    .expect("drop resolutions uniqueness trigger");

    let hist_hash_a = "0xaaaa1111aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111";
    let hist_hash_b = "0xbbbb2222bbbb2222bbbb2222bbbb2222bbbb2222bbbb2222bbbb2222bbbb2222";
    let inv_2 = Uuid::new_v4();
    let inv_3 = Uuid::new_v4();
    let inv_4 = Uuid::new_v4();

    sqlx::query(
        "UPDATE orders SET external_refund = jsonb_build_object('transaction_id', $2) WHERE id = $1",
    )
    .bind(order_1)
    .bind(hist_hash_a)
    .execute(&pool)
    .await
    .expect("seed order 1 external_refund");

    for (oid, inv, op, hash) in [
        (order_2, inv_2, "op-hist-2", hist_hash_a),
        (order_3, inv_3, "op-hist-3", hist_hash_b),
        (order_4, inv_4, "op-hist-4", hist_hash_b),
    ] {
        sqlx::query(
            "INSERT INTO paykit_superseded_attempts \
             (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
              payment_window_seconds, asset, total_sats, released_at, state, \
              closed_at, observation, review_reason, resolution_outcome, \
              resolution_note, resolved_by, resolved_at) \
             VALUES ($1, $2, 'upstream', $3, $4, 3600, 'USD', 10000, $5, \
                     'resolved', $5, '{\"status\":\"usdt_finality_pending\"}'::jsonb, \
                     'detected_unconfirmed', 'refunded', $6, 'ops-hist', $5)",
        )
        .bind(oid)
        .bind(inv)
        .bind(Uuid::new_v4())
        .bind(op)
        .bind(now)
        .bind(hash)
        .execute(&pool)
        .await
        .expect("seed historical resolved attempt");
    }
    // Also seed a pre-r7k `paykit_attempt_resolutions` row with NULL `refund_tx_hash`
    // duplicating `hist_hash_a` on Order 2 so the UPDATE backfill also handles duplicates.
    sqlx::query(
        "INSERT INTO paykit_attempt_resolutions \
         (id, order_id, invoice_id, action, note, operator, recorded_at, refund_tx_hash) \
         VALUES ($1, $2, $3, 'refunded', $4, 'ops-hist', $5, NULL)",
    )
    .bind(Uuid::new_v4())
    .bind(order_2)
    .bind(inv_2)
    .bind(hist_hash_a)
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed pre-r7k null hash row on order 2");

    // Upgrade pass + rerun pass of migration 0115 MUST BOTH succeed cleanly
    // without aborting startup on pre-existing historical duplicates.
    for pass in 1..=2 {
        let mut tx = pool.begin().await.expect("begin 0115 pass");
        sqlx::raw_sql(MIGRATION_0115)
            .execute(&mut *tx)
            .await
            .unwrap_or_else(|err| {
                panic!("migration 0115 pass {pass} failed on historical duplicates: {err}")
            });
        tx.commit().await.expect("commit 0115 pass");
    }

    // All historical rows were backfilled with lowercase `refund_tx_hash`.
    for (oid, inv, expected_hash) in [
        (order_2, inv_2, hist_hash_a),
        (order_3, inv_3, hist_hash_b),
        (order_4, inv_4, hist_hash_b),
    ] {
        let stored: Option<String> = sqlx::query_scalar(
            "SELECT refund_tx_hash FROM paykit_attempt_resolutions \
             WHERE order_id = $1 AND invoice_id = $2",
        )
        .bind(oid)
        .bind(inv)
        .fetch_one(&pool)
        .await
        .expect("load backfilled historical hash");
        assert_eq!(stored.as_deref(), Some(expected_hash));
    }

    // After migration commit, EVERY NEW cross-order duplicate write on Order 5
    // is strictly rejected with SQLSTATE 23505 (both tables & capture trigger!).
    let err_orders = sqlx::query(
        "UPDATE orders SET external_refund = jsonb_build_object('transaction_id', $2) WHERE id = $1",
    )
    .bind(order_5)
    .bind(hist_hash_a)
    .execute(&pool)
    .await
    .expect_err("new cross-order orders.external_refund write must fail with 23505");
    assert_eq!(
        err_orders
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23505")
    );

    let err_res = sqlx::query(
        "INSERT INTO paykit_attempt_resolutions \
         (id, order_id, invoice_id, action, note, operator, recorded_at, refund_tx_hash) \
         VALUES ($1, $2, $3, 'refunded', $4, 'ops-new', $5, $4)",
    )
    .bind(Uuid::new_v4())
    .bind(order_5)
    .bind(Uuid::new_v4())
    .bind(hist_hash_b)
    .bind(now)
    .execute(&pool)
    .await
    .expect_err("new cross-order paykit_attempt_resolutions insert must fail with 23505");
    assert_eq!(
        err_res
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23505")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0115_rerun_does_not_deadlock_concurrent_review_select_then_update_orders(
    pool: PgPool,
) {
    use chrono::Utc;
    use std::time::Duration;

    let order_id = seed_minimal_order(&pool).await;
    let inv_id = Uuid::new_v4();
    let now = Utc::now();
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, closed_at, \
          observation, review_reason) \
         VALUES ($1, $2, 'upstream', $3, 'op-rerun', 3600, 'USD', 10000, $4, \
                 'needs_review', $4, '{}'::jsonb, 'payment_settled')",
    )
    .bind(order_id)
    .bind(inv_id)
    .bind(Uuid::new_v4())
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed attempt row");

    // 1. Connection A (live `handlers/reviews.rs` pattern): holds ACCESS SHARE
    //    on `orders` via plain SELECT before later running UPDATE `orders`.
    let mut review_tx = pool.begin().await.expect("begin review tx");
    let review_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *review_tx)
        .await
        .expect("review pid");
    let _: Uuid = sqlx::query_scalar("SELECT id FROM orders WHERE id = $1")
        .bind(order_id)
        .fetch_one(&mut *review_tx)
        .await
        .expect("review SELECT orders (ACCESS SHARE)");

    // 2. Connection C pauses `0115` cleanly at Lock 2 (`paykit_superseded_attempts`)
    //    so we can deterministically fire Connection A's `UPDATE orders` WHILE
    //    `0115` holds `orders EXCLUSIVE` (testing zero `EXCLUSIVE -> ACCESS EXCLUSIVE`
    //    rerun lock-upgrade deadlock).
    let mut blocker_tx = pool.begin().await.expect("begin blocker tx");
    let _: Uuid = sqlx::query_scalar(
        "SELECT invoice_id FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2 FOR UPDATE",
    )
    .bind(order_id)
    .bind(inv_id)
    .fetch_one(&mut *blocker_tx)
    .await
    .expect("blocker locks attempt row");

    // 3. Connection B starts direct `0115` rerun inside a transaction.
    let mut mig_tx = pool.begin().await.expect("begin 0115 rerun tx");
    let mig_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *mig_tx)
        .await
        .expect("mig pid");
    async fn run_0115_tx(
        mut tx: sqlx::Transaction<'static, sqlx::Postgres>,
    ) -> Result<(), sqlx::Error> {
        sqlx::Executor::execute(&mut *tx, MIGRATION_0115).await?;
        tx.commit().await
    }
    let mig_handle = tokio::spawn(run_0115_tx(mig_tx));

    // Wait via `pg_locks` until `0115` holds `ExclusiveLock` on `orders` and is
    // waiting on either `paykit_superseded_attempts` (r7x clean) OR `orders`
    // (`AccessExclusiveLock` upgrade under buggy `DROP TRIGGER`).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let waiting_on_orders_upgrade: bool = loop {
        let state: (bool, bool) = sqlx::query_as(
            "SELECT \
                 EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND relation = 'orders'::regclass AND NOT granted), \
                 EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND relation = 'paykit_superseded_attempts'::regclass AND NOT granted)",
        )
        .bind(mig_pid)
        .fetch_one(&pool)
        .await
        .expect("poll 0115 pg_locks");
        if state.0 {
            break true;
        }
        if state.1 {
            break false;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "0115 rerun never reached expected lock wait"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    // 4. Connection A now issues `UPDATE orders` (ROW EXCLUSIVE). Under `DROP TRIGGER`
    //    this immediately forms a real PostgreSQL `40P01` deadlock cycle!
    async fn finish_review_update(
        mut tx: sqlx::Transaction<'static, sqlx::Postgres>,
        order_id: Uuid,
        now: chrono::DateTime<Utc>,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE orders SET updated_at = $2 WHERE id = $1")
            .bind(order_id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        tx.commit().await
    }
    let review_handle = tokio::spawn(finish_review_update(review_tx, order_id, now));

    // Wait until Connection A is queued behind `0115`'s `orders EXCLUSIVE` (or
    // completes/aborts on deadlock), then release Connection C so `0115` finishes.
    let wait_review = tokio::time::Instant::now() + Duration::from_secs(5);
    while !review_handle.is_finished() && tokio::time::Instant::now() < wait_review {
        let queued: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_locks \
                 WHERE pid = $1 AND relation = 'orders'::regclass AND NOT granted \
             )",
        )
        .bind(review_pid)
        .fetch_one(&pool)
        .await
        .expect("poll review pg_locks");
        if queued {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    blocker_tx.commit().await.expect("release blocker");

    mig_handle
        .await
        .expect("join 0115 task")
        .expect("0115 rerun must complete without 40P01 deadlock");
    review_handle
        .await
        .expect("join review task")
        .expect("concurrent review SELECT -> UPDATE orders must complete without 40P01 deadlock");
    assert!(
        !waiting_on_orders_upgrade,
        "0115 rerun MUST NOT upgrade EXCLUSIVE -> ACCESS EXCLUSIVE on orders"
    );
}
