-- no-transaction
-- Per-connection catalog walk generation, request-scoped refresh preparation
-- stamp, per-step cursor token, per-mapping stock epoch and webhook revision
-- counter, non-blocking inbound arrival sequence, and database-enforced
-- made-to-order tracking authority guard.
-- Uses explicit single-table `BEGIN; SET LOCAL lock_timeout = '10s'; ... COMMIT;`
-- transactions so at most ONE user table is locked per transaction (making
-- multi-table `40P01` deadlocks against live traffic impossible) and runs
-- identically under `sqlx::migrate!()` (`Migrator::run_direct`) or bare
-- `psql -f`. Additive, zero-rewrite, directly rerunnable, and rolling-deploy
-- safe for all pre-0114 `marketplace-service` API replicas (including
-- two-transaction variant-asserted `POST /v1/inventory/adjust` and
-- partial-variant `end_unlinked_made_to_order` unmapping). Rollout note: drain
-- pre-0114 `connector-worker` replicas before starting `0114+` connector
-- workers (single-writer rollout) so no unfenced pre-0114 catalog stock poll
-- overlaps fenced `0114+` walks. There is no down migration.

-- Transaction 1 (`connector_connections` only)
BEGIN;
SET LOCAL lock_timeout = '10s';
ALTER TABLE connector_connections
    ADD COLUMN IF NOT EXISTS catalog_walk_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS catalog_walk_refresh_prepared_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS catalog_retry_after TIMESTAMPTZ;
COMMIT;

-- Transaction 2 (`connector_variant_map` only)
BEGIN;
SET LOCAL lock_timeout = '10s';
ALTER TABLE connector_variant_map
    ADD COLUMN IF NOT EXISTS stock_epoch BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS webhook_revision_bumps BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS last_webhook_received_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_webhook_arrival_seq BIGINT,
    ADD COLUMN IF NOT EXISTS last_catalog_observed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_catalog_observed_seq BIGINT NOT NULL DEFAULT 0;
COMMIT;

-- Transaction 3 (`connector_catalog_poll_state` only)
BEGIN;
SET LOCAL lock_timeout = '10s';
ALTER TABLE connector_catalog_poll_state
    ADD COLUMN IF NOT EXISTS walk_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS walk_token UUID NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN IF NOT EXISTS pending_missing_product_ids TEXT[] NOT NULL DEFAULT '{}';
COMMIT;

-- Transaction 4 (Scratch-DB legacy trigger cleanup ONLY if present in
-- `pg_trigger`: acquires zero locks on `inventory_adjustment_results`,
-- `inventory_actor_rate_limits`, or `inventory_external_refs` on live deploys.)
BEGIN;
SET LOCAL lock_timeout = '10s';
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgname = 'inventory_adjustment_results_connector_stock_fence'
          AND tgrelid = 'inventory_adjustment_results'::regclass
    ) THEN
        EXECUTE 'DROP TRIGGER inventory_adjustment_results_connector_stock_fence ON inventory_adjustment_results';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgname = 'inventory_actor_rate_limits_mark_authority'
          AND tgrelid = 'inventory_actor_rate_limits'::regclass
    ) THEN
        EXECUTE 'DROP TRIGGER inventory_actor_rate_limits_mark_authority ON inventory_actor_rate_limits';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgname = 'inventory_external_refs_mark_authority'
          AND tgrelid = 'inventory_external_refs'::regclass
    ) THEN
        EXECUTE 'DROP TRIGGER inventory_external_refs_mark_authority ON inventory_external_refs';
    END IF;
END;
$$;
DROP FUNCTION IF EXISTS guard_connector_inventory_adjustment_authority();
DROP FUNCTION IF EXISTS mark_inventory_rate_limit_authority();
DROP FUNCTION IF EXISTS mark_inventory_external_ref_authority();
COMMIT;

-- Transaction 5 (`listing_variant_inventory` only; `CREATE OR REPLACE TRIGGER`
-- acquires `ShareRowExclusiveLock` only -- zero `AccessExclusiveLock` and zero
-- lock upgrades on both fresh upgrade and rerun.)
BEGIN;
SET LOCAL lock_timeout = '10s';
-- Refuses unfenced pre-0114 connector-worker made-to-order tracking switches
-- on mapped variants AND refuses `connector_webhook` / `connector_catalog_fenced`
-- tracking switches unless a live connector mapping actually exists for that
-- variant (so a stale webhook cannot re-enable `made_to_order` after unlink or
-- disconnect). Permits `unlink_cleanup` (only disabling `made_to_order`),
-- `direct_non_connector` (only on unmapped rows), and pre-0114
-- `marketplace-service` partial-variant `end_unlinked_made_to_order` cleanup
-- (`made_to_order = false` on unmapped rows).
CREATE OR REPLACE FUNCTION guard_connector_stock_tracking_authority()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    authority TEXT := COALESCE(current_setting('marketplace.connector_tracking_authority', true), '');
    has_live_mapping BOOLEAN;
    has_catalog_mapping BOOLEAN;
BEGIN
    IF authority = 'unlink_cleanup' THEN
        IF NEW.made_to_order THEN
            RAISE EXCEPTION 'unlink_cleanup cannot enable made_to_order';
        END IF;
        RETURN NEW;
    END IF;
    has_live_mapping := EXISTS (
        SELECT 1
        FROM connector_variant_map m
        JOIN connector_connections c ON c.id = m.connection_id
        WHERE c.status IN ('connected', 'needs_attention', 'error')
          AND 'listing:' || c.seller_pubky || '_' || m.listing_id = NEW.listing_aggregate_id
          AND (NEW.variant_id = '' OR m.variant_id = NEW.variant_id)
    );
    IF authority = 'connector_webhook' THEN
        IF NOT has_live_mapping THEN
            RAISE EXCEPTION 'connector tracking switch refused: no live connector mapping for variant';
        END IF;
        RETURN NEW;
    END IF;
    IF authority = 'connector_catalog_fenced' THEN
        has_catalog_mapping := EXISTS (
            SELECT 1
            FROM connector_variant_map m
            JOIN connector_connections c ON c.id = m.connection_id
            WHERE c.status IN ('connected', 'needs_attention')
              AND 'listing:' || c.seller_pubky || '_' || m.listing_id = NEW.listing_aggregate_id
              AND (NEW.variant_id = '' OR m.variant_id = NEW.variant_id)
        );
        IF NOT has_catalog_mapping THEN
            RAISE EXCEPTION 'connector catalog tracking switch refused: no active catalog mapping for variant';
        END IF;
        RETURN NEW;
    END IF;
    IF authority = 'direct_non_connector' THEN
        IF has_live_mapping THEN
            RAISE EXCEPTION 'unfenced connector tracking switch refused: listing variant is connector-mapped';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.made_to_order OR has_live_mapping THEN
        RAISE EXCEPTION 'unfenced connector tracking switch refused: upgrade connector-worker to 0114+';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER listing_variant_inventory_tracking_authority_guard
    BEFORE UPDATE OF made_to_order ON listing_variant_inventory
    FOR EACH ROW
    WHEN (OLD.made_to_order IS DISTINCT FROM NEW.made_to_order AND NEW.enabled)
    EXECUTE FUNCTION guard_connector_stock_tracking_authority();
COMMIT;

-- Transaction 6 (`connector_inbound_events` only; two metadata-only DDL
-- statements prove zero table rewrite and unchanged `relfilenode` on PG 16.)
BEGIN;
SET LOCAL lock_timeout = '10s';
CREATE SEQUENCE IF NOT EXISTS connector_inbound_events_arrival_seq_seq;

-- Adding a nullable column without a DEFAULT and then calling SET DEFAULT in a
-- separate statement is a pure O(1) catalog-only DDL operation in PostgreSQL 16
-- (zero table or index rewrite, unchanged `relfilenode` under rolling deploy).
-- Pre-0114 rows keep `arrival_seq IS NULL` (retired safely by `0114+` workers
-- with a catalog refresh), while every post-0114 INSERT (including from
-- pre-0114 replicas omitting `arrival_seq`) receives a strictly monotonic value.
ALTER TABLE connector_inbound_events
    ADD COLUMN IF NOT EXISTS arrival_seq BIGINT;

ALTER TABLE connector_inbound_events
    ALTER COLUMN arrival_seq
    SET DEFAULT nextval('connector_inbound_events_arrival_seq_seq');

ALTER SEQUENCE connector_inbound_events_arrival_seq_seq
    OWNED BY connector_inbound_events.arrival_seq;
COMMIT;
