//! Migrations 0104..=0113: verifies every concurrent hot query index exists
//! and is valid, verifies `0113` is directly rerunnable with a validated
//! `outbox_quarantine_check`, and verifies `connector_catalog_poll_state`.

use sqlx::PgPool;
use uuid::Uuid;

const MIGRATION_0113: &str =
    include_str!("../migrations/0113_outbox_paykit_quarantine_and_connector_poll_state.sql");

const HOT_INDEXES: [&str; 9] = [
    "events_sequence_idx",
    "events_kind_occurred_at_idx",
    "orders_buyer_created_idx",
    "orders_delivery_sweep_idx",
    "orders_payment_finality_due_idx",
    "orders_external_refund_tx_idx",
    "offers_buyer_idx",
    "offers_seller_idx",
    "offers_negotiating_expiry_idx",
];

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn hot_concurrent_indexes_exist_and_are_valid(pool: PgPool) {
    for index in HOT_INDEXES {
        let valid: Option<bool> = sqlx::query_scalar(
            "SELECT i.indisvalid \
             FROM pg_index i \
             JOIN pg_class c ON c.oid = i.indexrelid \
             WHERE c.relname = $1",
        )
        .bind(index)
        .fetch_optional(&pool)
        .await
        .expect("pg_index query");
        assert_eq!(
            valid,
            Some(true),
            "concurrent hot index {index} must exist and be valid"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0113_is_rerunnable_and_validates_paykit_outbox_quarantine(pool: PgPool) {
    assert!(
        MIGRATION_0113.starts_with("-- no-transaction\n"),
        "0113 runs VALIDATE CONSTRAINT in its own transaction outside one implicit tx"
    );
    // Replay 0113 twice cleanly to verify idempotency.
    for pass in 1..=2 {
        sqlx::raw_sql(MIGRATION_0113)
            .execute(&pool)
            .await
            .unwrap_or_else(|error| panic!("0113 replay pass {pass} failed: {error}"));
    }
    let validated: bool = sqlx::query_scalar(
        "SELECT convalidated FROM pg_constraint WHERE conname = 'outbox_quarantine_check'",
    )
    .fetch_one(&pool)
    .await
    .expect("constraint lookup");
    assert!(validated, "outbox_quarantine_check must be validated");

    for reason in ["malformed_paykit_payload", "missing_paykit_order"] {
        let event_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO events (id, command_id, aggregate_id, revision, actor_pubky, kind, \
             occurred_at) VALUES ($1, $2, $3, 1, 'system', 'order.created', now())",
        )
        .bind(event_id)
        .bind(Uuid::new_v4())
        .bind(format!("order:{}", Uuid::new_v4()))
        .execute(&pool)
        .await
        .expect("event insert");
        sqlx::query(
            "INSERT INTO outbox (event_id, kind, payload, created_at, quarantined_at, \
             quarantine_reason) VALUES ($1, 'paykit.activate', '{}'::jsonb, now(), now(), $2)",
        )
        .bind(event_id)
        .bind(reason)
        .execute(&pool)
        .await
        .unwrap_or_else(|error| panic!("outbox_quarantine_check must admit {reason}: {error}"));
    }

    let poll_state_table: Option<String> =
        sqlx::query_scalar("SELECT to_regclass('connector_catalog_poll_state')::text")
            .fetch_one(&pool)
            .await
            .expect("table lookup");
    assert_eq!(
        poll_state_table.as_deref(),
        Some("connector_catalog_poll_state")
    );
}
