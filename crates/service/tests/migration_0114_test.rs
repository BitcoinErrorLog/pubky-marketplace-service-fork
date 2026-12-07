//! Migration 0114: verifies `catalog_walk_generation` on
//! `connector_connections` and `walk_generation` / `walk_token` on
//! `connector_catalog_poll_state`, and verifies direct rerunnability.

use sqlx::PgPool;
use uuid::Uuid;

const MIGRATION_0114: &str =
    include_str!("../migrations/0114_connector_catalog_walk_generation.sql");

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0114_is_rerunnable_and_adds_walk_generation_and_token(pool: PgPool) {
    assert!(
        MIGRATION_0114.starts_with("-- no-transaction\n"),
        "0114 must run per-table single-table transactions outside one multi-table tx"
    );
    for pass in 1..=2 {
        sqlx::raw_sql(MIGRATION_0114)
            .execute(&pool)
            .await
            .unwrap_or_else(|error| panic!("0114 replay pass {pass} failed: {error}"));
    }

    let conn_cols: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT column_name, data_type, is_nullable \
         FROM information_schema.columns \
         WHERE table_schema = 'public' \
           AND table_name = 'connector_connections' \
           AND column_name IN ( \
               'catalog_walk_generation', \
               'catalog_walk_refresh_prepared_at', \
               'catalog_retry_after' \
           ) \
         ORDER BY column_name",
    )
    .fetch_all(&pool)
    .await
    .expect("catalog walk connection columns");
    assert_eq!(
        conn_cols,
        vec![
            (
                "catalog_retry_after".to_string(),
                "timestamp with time zone".to_string(),
                "YES".to_string(),
            ),
            (
                "catalog_walk_generation".to_string(),
                "bigint".to_string(),
                "NO".to_string(),
            ),
            (
                "catalog_walk_refresh_prepared_at".to_string(),
                "timestamp with time zone".to_string(),
                "YES".to_string(),
            ),
        ]
    );

    let poll_cols: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT column_name, data_type, is_nullable \
         FROM information_schema.columns \
         WHERE table_schema = 'public' \
           AND table_name = 'connector_catalog_poll_state' \
           AND column_name IN ('walk_generation', 'walk_token', 'pending_missing_product_ids') \
         ORDER BY column_name",
    )
    .fetch_all(&pool)
    .await
    .expect("poll state columns");
    assert_eq!(
        poll_cols,
        vec![
            (
                "pending_missing_product_ids".to_string(),
                "ARRAY".to_string(),
                "NO".to_string()
            ),
            (
                "walk_generation".to_string(),
                "bigint".to_string(),
                "NO".to_string()
            ),
            (
                "walk_token".to_string(),
                "uuid".to_string(),
                "NO".to_string()
            ),
        ]
    );

    let map_col: (String, String) = sqlx::query_as(
        "SELECT data_type, is_nullable \
         FROM information_schema.columns \
         WHERE table_schema = 'public' \
           AND table_name = 'connector_variant_map' \
           AND column_name = 'stock_epoch'",
    )
    .fetch_one(&pool)
    .await
    .expect("stock_epoch column");
    assert_eq!(map_col, ("bigint".to_string(), "NO".to_string()));

    // Rolling-deploy compatibility: inserts omitting the new columns inherit
    // safe defaults.
    let conn_id = Uuid::new_v4();
    let seller = marketplace_domain::pubky::encode_pubky(&[77; 32]);
    let gen: i64 = sqlx::query_scalar(
        "INSERT INTO connector_connections \
             (id, seller_pubky, provider, shop, status, connected_at, created_at, updated_at) \
         VALUES ($1, $2, 'shopify', 'walk-0114.myshopify.com', 'connected', now(), now(), now()) \
         RETURNING catalog_walk_generation",
    )
    .bind(conn_id)
    .bind(&seller)
    .fetch_one(&pool)
    .await
    .expect("connection insert");
    assert_eq!(gen, 0);

    let (walk_gen, walk_token, pending_missing): (i64, Uuid, Vec<String>) = sqlx::query_as(
        "INSERT INTO connector_catalog_poll_state \
             (connection_id, next_page, walk_started_at, updated_at) \
         VALUES ($1, '50', now(), now()) \
         RETURNING walk_generation, walk_token, pending_missing_product_ids",
    )
    .bind(conn_id)
    .fetch_one(&pool)
    .await
    .expect("poll state insert");
    assert_eq!(walk_gen, 0);
    assert_eq!(walk_token, Uuid::nil());
    assert!(pending_missing.is_empty());
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0114_arrival_seq_is_non_blocking_no_table_rewrite_and_sequence_owned(
    pool: PgPool,
) {
    // Simulate a pre-0114 database with an already-populated
    // `connector_inbound_events` table and no `arrival_seq` column/sequence.
    let conn_id = Uuid::new_v4();
    let seller = marketplace_domain::pubky::encode_pubky(&[88; 32]);
    sqlx::query(
        "INSERT INTO connector_connections \
             (id, seller_pubky, provider, shop, status, connected_at, created_at, updated_at) \
         VALUES ($1, $2, 'shopify', 'nonblock-0114.myshopify.com', 'connected', now(), now(), now())",
    )
    .bind(conn_id)
    .bind(&seller)
    .execute(&pool)
    .await
    .expect("seed connection");

    sqlx::query("ALTER TABLE connector_inbound_events DROP COLUMN IF EXISTS arrival_seq")
        .execute(&pool)
        .await
        .expect("drop arrival_seq");
    sqlx::query("DROP SEQUENCE IF EXISTS connector_inbound_events_arrival_seq_seq")
        .execute(&pool)
        .await
        .expect("drop sequence");

    let pre1 = Uuid::new_v4();
    let pre2 = Uuid::new_v4();
    for (id, pid) in [(pre1, "pre-0114-ev-1"), (pre2, "pre-0114-ev-2")] {
        sqlx::query(
            "INSERT INTO connector_inbound_events \
                 (id, connection_id, provider, provider_event_id, topic, event, state, \
                  attempts, next_attempt_at, received_at) \
             VALUES ($1, $2, 'shopify', $3, 'inventory_levels/update', '{}'::jsonb, 'applied', \
                     1, now(), now())",
        )
        .bind(id)
        .bind(conn_id)
        .bind(pid)
        .execute(&pool)
        .await
        .expect("seed pre-0114 inbound event");
    }

    // Record `relfilenode` BEFORE running migration 0114: a non-blocking
    // metadata-only `ADD COLUMN` MUST leave `relfilenode` unchanged (proving
    // zero full-table rewrite on PostgreSQL 16).
    let relfilenode_before: i64 = sqlx::query_scalar(
        "SELECT relfilenode::bigint FROM pg_class \
         WHERE relname = 'connector_inbound_events' AND relnamespace = 'public'::regnamespace",
    )
    .fetch_one(&pool)
    .await
    .expect("relfilenode before");

    for pass in 1..=2 {
        sqlx::raw_sql(MIGRATION_0114)
            .execute(&pool)
            .await
            .unwrap_or_else(|error| panic!("0114 pass {pass} failed: {error}"));
    }

    let relfilenode_after: i64 = sqlx::query_scalar(
        "SELECT relfilenode::bigint FROM pg_class \
         WHERE relname = 'connector_inbound_events' AND relnamespace = 'public'::regnamespace",
    )
    .fetch_one(&pool)
    .await
    .expect("relfilenode after");
    assert_eq!(
        relfilenode_after, relfilenode_before,
        "migration 0114 MUST NOT rewrite connector_inbound_events (relfilenode changed)"
    );

    // Verify `arrival_seq` is nullable and sequence ownership is bound to
    // `connector_inbound_events.arrival_seq`.
    let arrival_col: (String, String) = sqlx::query_as(
        "SELECT data_type, is_nullable FROM information_schema.columns \
         WHERE table_schema = 'public' AND table_name = 'connector_inbound_events' \
           AND column_name = 'arrival_seq'",
    )
    .fetch_one(&pool)
    .await
    .expect("arrival_seq column");
    assert_eq!(arrival_col, ("bigint".to_string(), "YES".to_string()));

    let owner: Option<(String, String)> = sqlx::query_as(
        "SELECT t.relname, a.attname \
         FROM pg_class s \
         JOIN pg_depend d ON d.objid = s.oid AND d.deptype = 'a' \
         JOIN pg_class t ON t.oid = d.refobjid \
         JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = d.refobjsubid \
         WHERE s.relname = 'connector_inbound_events_arrival_seq_seq'",
    )
    .fetch_optional(&pool)
    .await
    .expect("sequence owner lookup");
    assert_eq!(
        owner,
        Some((
            "connector_inbound_events".to_string(),
            "arrival_seq".to_string()
        )),
        "arrival_seq sequence must be OWNED BY connector_inbound_events.arrival_seq"
    );

    // Pre-0114 rows keep `arrival_seq IS NULL`, while a pre-0114 replica INSERT
    // omitting `arrival_seq` automatically receives a monotonic `arrival_seq >= 1`.
    let pre_seqs: Vec<Option<i64>> =
        sqlx::query_scalar("SELECT arrival_seq FROM connector_inbound_events WHERE id IN ($1, $2)")
            .bind(pre1)
            .bind(pre2)
            .fetch_all(&pool)
            .await
            .expect("read pre-0114 arrival_seq");
    assert_eq!(pre_seqs, vec![None, None]);

    let post_id = Uuid::new_v4();
    let post_seq: Option<i64> = sqlx::query_scalar(
        "INSERT INTO connector_inbound_events \
             (id, connection_id, provider, provider_event_id, topic, event, state, \
              attempts, next_attempt_at, received_at) \
         VALUES ($1, $2, 'shopify', 'post-0114-ev-1', 'inventory_levels/update', '{}'::jsonb, \
                 'pending', 0, now(), now()) \
         RETURNING arrival_seq",
    )
    .bind(post_id)
    .bind(conn_id)
    .fetch_one(&pool)
    .await
    .expect("insert post-0114 row omitting arrival_seq");
    assert!(
        post_seq.is_some_and(|s| s >= 1),
        "post-0114 INSERT omitting arrival_seq must populate >= 1, got {post_seq:?}"
    );

    let catalog_obs_col: Option<(String, String)> = sqlx::query_as(
        "SELECT data_type, is_nullable FROM information_schema.columns \
         WHERE table_schema = 'public' AND table_name = 'connector_variant_map' \
           AND column_name = 'last_catalog_observed_at'",
    )
    .fetch_optional(&pool)
    .await
    .expect("last_catalog_observed_at column lookup");
    assert_eq!(
        catalog_obs_col,
        Some(("timestamp with time zone".to_string(), "YES".to_string())),
        "connector_variant_map.last_catalog_observed_at must be nullable TIMESTAMPTZ"
    );

    let catalog_seq_col: Option<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT data_type, is_nullable, column_default FROM information_schema.columns \
         WHERE table_schema = 'public' AND table_name = 'connector_variant_map' \
           AND column_name = 'last_catalog_observed_seq'",
    )
    .fetch_optional(&pool)
    .await
    .expect("last_catalog_observed_seq column lookup");
    assert_eq!(
        catalog_seq_col,
        Some((
            "bigint".to_string(),
            "NO".to_string(),
            Some("0".to_string())
        )),
        "connector_variant_map.last_catalog_observed_seq must be BIGINT NOT NULL DEFAULT 0"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0114_single_table_transactions_do_not_deadlock_live_connector_or_inventory_writes(
    pool: PgPool,
) {
    use std::time::Duration;

    let conn_id = Uuid::new_v4();
    let seller = marketplace_domain::pubky::encode_pubky(&[91; 32]);
    let agg = marketplace_domain::ids::listing_aggregate_id(&seller, "item-0114-conc");
    sqlx::query(
        "INSERT INTO listings ( \
             aggregate_id, seller_pubky, listing_id, title, listing_revision, content_hash, \
             server_revision, state, total_quantity, available_quantity, reserved_quantity, \
             sold_quantity, unit_price_amount_minor, unit_price_currency, unit_price_exponent, \
             sale_format, updated_at \
         ) VALUES ( \
             $1, $2, 'item-0114-conc', 'Boots', 1, 'h1', 1, 'available', 5, 5, 0, 0, \
             1000, 'USD', 2, 'fixed_price', now() \
         )",
    )
    .bind(&agg)
    .bind(&seller)
    .execute(&pool)
    .await
    .expect("seed listing");

    sqlx::query(
        "INSERT INTO connector_connections \
             (id, seller_pubky, provider, shop, status, connected_at, created_at, updated_at) \
         VALUES ($1, $2, 'shopify', 'conc-0114.myshopify.com', 'connected', now(), now(), now())",
    )
    .bind(conn_id)
    .bind(&seller)
    .execute(&pool)
    .await
    .expect("seed connection");

    sqlx::query(
        "INSERT INTO connector_catalog_poll_state \
             (connection_id, next_page, walk_started_at, updated_at) \
         VALUES ($1, 'p1', now(), now())",
    )
    .bind(conn_id)
    .execute(&pool)
    .await
    .expect("seed poll state");

    // 1. Live `prune_stale_catalog_poll_state` pattern: holds ROW EXCLUSIVE on
    //    `connector_catalog_poll_state` BEFORE reading `connector_connections`
    //    (opposite `0114`'s old multi-table order). Under single-table
    //    `-- no-transaction` 0114, Transaction 1 (`connector_connections`) and
    //    Transaction 2 (`connector_variant_map`) commit cleanly before
    //    Transaction 3 waits on `connector_catalog_poll_state` holding ZERO
    //    other table locks!
    let mut live_tx = pool.begin().await.expect("begin live poll-state tx");
    sqlx::query(
        "UPDATE connector_catalog_poll_state SET updated_at = now() WHERE connection_id = $1",
    )
    .bind(conn_id)
    .execute(&mut *live_tx)
    .await
    .expect("lock connector_catalog_poll_state");

    let mut mig_conn = pool.acquire().await.expect("acquire mig conn");
    let mig_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *mig_conn)
        .await
        .expect("mig pid");
    async fn run_0114_direct(
        mut conn: sqlx::pool::PoolConnection<sqlx::Postgres>,
    ) -> Result<(), sqlx::Error> {
        sqlx::Executor::execute(&mut *conn, MIGRATION_0114).await?;
        Ok(())
    }
    let mig_handle = tokio::spawn(run_0114_direct(mig_conn));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_locks \
                 WHERE pid = $1 \
                   AND relation = 'connector_catalog_poll_state'::regclass \
                   AND NOT granted \
             )",
        )
        .bind(mig_pid)
        .fetch_one(&pool)
        .await
        .expect("poll pg_locks");
        if waiting {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "0114 never waited on connector_catalog_poll_state"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let held_other_tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_locks l \
         JOIN pg_class c ON c.oid = l.relation \
         WHERE l.pid = $1 AND l.granted AND c.relnamespace = 'public'::regnamespace \
           AND c.relkind = 'r' AND c.relname <> 'connector_catalog_poll_state'",
    )
    .bind(mig_pid)
    .fetch_one(&pool)
    .await
    .expect("count other held locks");
    assert_eq!(
        held_other_tables, 0,
        "single-table 0114 transaction MUST hold zero locks on any other table while waiting"
    );

    let _: Option<Uuid> = sqlx::query_scalar("SELECT id FROM connector_connections WHERE id = $1")
        .bind(conn_id)
        .fetch_optional(&mut *live_tx)
        .await
        .expect("live tx reads connector_connections without deadlock");
    live_tx.commit().await.expect("commit live tx");
    mig_handle
        .await
        .expect("join 0114 task")
        .expect("0114 completes cleanly with zero deadlock");
}
