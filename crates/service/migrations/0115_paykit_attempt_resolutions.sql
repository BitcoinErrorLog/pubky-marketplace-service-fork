-- Append-only operator resolution and USDT finality-confirmation audit trail
-- for Paykit attempts. Preserves prior operator decisions (including refund
-- transaction references) when a second-rail review later reopens the same
-- `(order_id, invoice_id)` row, enforces per-obligation USDT refund-hash
-- uniqueness across BOTH distinct orders AND distinct obligations within the
-- same order (`orders.external_refund` vs `paykit_attempt_resolutions` and
-- distinct rows within `paykit_attempt_resolutions`), acquires `EXCLUSIVE`
-- table locks in strict global DAG order (`orders` ->
-- `paykit_superseded_attempts` -> `paykit_attempt_resolutions`) inside ONE
-- transaction using `CREATE OR REPLACE TRIGGER` on `orders` and
-- `paykit_superseded_attempts` (zero `EXCLUSIVE` -> `ACCESS EXCLUSIVE` lock
-- upgrades on fresh upgrade or rerun, keeping concurrent plain `SELECT`
-- readers unblocked), installs the capture trigger BEFORE running the
-- backfill so zero mixed-version visibility gap exists, installs the
-- `paykit_attempt_resolutions` refund-tx uniqueness trigger AFTER both
-- historical backfills so pre-0115 historical duplicates upgrade cleanly
-- without blocking startup while every subsequent write is strictly fenced,
-- omits a database-level FK to `orders` so pre-0115 resolvers firing the
-- trigger never invert lock order against `orders FOR UPDATE`, and durably
-- records mandatory operator notes for every `confirm-finality` call even when
-- no open review row existed.
-- Execution requirement: MUST run inside a single transaction (`sqlx::migrate!()`
-- via `Migrator::run_direct`, or `psql -1 -f`); bare autocommit `psql -f` is
-- intentionally refused by `LOCK TABLE` because single-transaction lock fencing
-- is required across the backfill window. Additive, rolling-deploy safe, and
-- directly rerunnable. There is no down migration.

SET LOCAL lock_timeout = '10s';

-- Lock 1 (`orders`): acquire EXCLUSIVE on `orders` (blocking both `ROW SHARE`
-- from `FOR UPDATE`/`FOR KEY SHARE` and `ROW EXCLUSIVE` from `UPDATE orders`
-- while leaving plain `SELECT` readers unblocked) BEFORE touching
-- `paykit_superseded_attempts`. `CREATE OR REPLACE TRIGGER` below requires only
-- `ShareRowExclusiveLock` (subsumed by `EXCLUSIVE`), eliminating any
-- `EXCLUSIVE` -> `ACCESS EXCLUSIVE` rerun lock-upgrade deadlock.
LOCK TABLE orders IN EXCLUSIVE MODE;

-- Database-level cross-table, per-obligation USDT refund-hash uniqueness guard
-- on `orders.external_refund` so mixed-version rolling deploys (e.g., pre-0115
-- `refund.record_external` or `bitcoin/resolve`) cannot record the same
-- Arbitrum transaction hash on two different orders OR reuse a hash already
-- recorded on any `paykit_attempt_resolutions` obligation (including on the
-- same order). Takes only the leaf transaction-scoped advisory lock
-- `pg_advisory_xact_lock('refund-tx|' || hash)` AFTER the caller's order row
-- lock and performs plain non-locking MVCC reads against partial indexes `0109`
-- and `0115` (zero deadlock cycles).
CREATE OR REPLACE FUNCTION guard_usdt_refund_tx_uniqueness_on_orders()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_is_usdt BOOLEAN := (NEW.payment_method = 'usdt' OR NEW.payment_asset = 'USDT');
    v_hash TEXT := lower(btrim(COALESCE(NEW.external_refund->>'transaction_id', '')));
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.external_refund IS NOT DISTINCT FROM NEW.external_refund THEN
        RETURN NEW;
    END IF;
    IF v_hash = '0x0000000000000000000000000000000000000000000000000000000000000000'
       OR (v_is_usdt AND v_hash = '0000000000000000000000000000000000000000000000000000000000000000') THEN
        RAISE EXCEPTION 'usdt refund transaction hash cannot be all-zero'
            USING ERRCODE = '23514';
    END IF;
    IF v_hash !~ '^0x[0-9a-f]{64}$' THEN
        RETURN NEW;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('refund-tx|' || v_hash, 0));
    IF EXISTS (
        SELECT 1 FROM orders
        WHERE id <> NEW.id
          AND external_refund IS NOT NULL
          AND external_refund ? 'transaction_id'
          AND lower(external_refund->>'transaction_id') = v_hash
    ) OR EXISTS (
        SELECT 1 FROM paykit_attempt_resolutions
        WHERE refund_tx_hash IS NOT NULL
          AND lower(refund_tx_hash) = v_hash
    ) THEN
        RAISE EXCEPTION 'usdt refund transaction hash already recorded on another refund obligation'
            USING ERRCODE = '23505';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER orders_usdt_refund_tx_uniqueness
    BEFORE INSERT OR UPDATE OF external_refund ON orders
    FOR EACH ROW
    WHEN (NEW.external_refund IS NOT NULL AND NEW.external_refund ? 'transaction_id')
    EXECUTE FUNCTION guard_usdt_refund_tx_uniqueness_on_orders();

-- Lock 2 (`paykit_superseded_attempts`): acquire EXCLUSIVE before installing
-- the capture trigger (`CREATE OR REPLACE TRIGGER` requires only
-- `ShareRowExclusiveLock`, zero lock upgrade on rerun) and before touching
-- `paykit_attempt_resolutions` so PostgreSQL holds EXCLUSIVE through commit in
-- strict global DAG order: every concurrent pre-0115 writer waits until commit
-- (and then fires the trigger), while every prior committed resolution is
-- visible to the backfill below.
LOCK TABLE paykit_superseded_attempts IN EXCLUSIVE MODE;

CREATE OR REPLACE FUNCTION capture_paykit_attempt_resolution()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_old_hash TEXT;
    v_new_hash TEXT;
BEGIN
    IF TG_OP = 'UPDATE'
       AND OLD.state = 'resolved'
       AND (NEW.state IS DISTINCT FROM 'resolved'
            OR NEW.resolution_outcome IS DISTINCT FROM OLD.resolution_outcome
            OR NEW.resolution_note IS DISTINCT FROM OLD.resolution_note
            OR NEW.resolved_by IS DISTINCT FROM OLD.resolved_by
            OR NEW.resolved_at IS DISTINCT FROM OLD.resolved_at)
       AND OLD.resolution_outcome IS NOT NULL
       AND OLD.resolution_note IS NOT NULL
       AND OLD.resolved_by IS NOT NULL
       AND OLD.resolved_at IS NOT NULL
    THEN
        v_old_hash := CASE
            WHEN OLD.resolution_outcome = 'refunded'
             AND lower(btrim(OLD.resolution_note)) ~ '^0x[0-9a-f]{64}$'
             AND lower(btrim(OLD.resolution_note)) <> '0x0000000000000000000000000000000000000000000000000000000000000000'
            THEN lower(btrim(OLD.resolution_note))
            ELSE NULL
        END;
        IF v_old_hash IS NOT NULL THEN
            UPDATE paykit_attempt_resolutions r
            SET refund_tx_hash = v_old_hash
            WHERE r.order_id = OLD.order_id
              AND r.invoice_id = OLD.invoice_id
              AND r.action = OLD.resolution_outcome
              AND r.note = OLD.resolution_note
              AND r.operator = OLD.resolved_by
              AND r.recorded_at = OLD.resolved_at
              AND r.refund_tx_hash IS NULL;
        END IF;
        INSERT INTO paykit_attempt_resolutions (
            id, order_id, invoice_id, action, review_reason,
            observation_status, note, refund_tx_hash, operator, recorded_at
        )
        SELECT
            gen_random_uuid(),
            OLD.order_id,
            OLD.invoice_id,
            OLD.resolution_outcome,
            OLD.review_reason,
            OLD.observation->>'status',
            OLD.resolution_note,
            v_old_hash,
            OLD.resolved_by,
            OLD.resolved_at
        WHERE NOT EXISTS (
            SELECT 1 FROM paykit_attempt_resolutions r
            WHERE r.order_id = OLD.order_id
              AND r.invoice_id = OLD.invoice_id
              AND r.action IN (OLD.resolution_outcome, 'finality_confirmed')
              AND r.note = OLD.resolution_note
              AND r.operator = OLD.resolved_by
              AND r.recorded_at = OLD.resolved_at
        );
    END IF;

    IF NEW.state = 'resolved'
       AND (TG_OP = 'INSERT'
            OR OLD.state IS DISTINCT FROM 'resolved'
            OR NEW.resolution_outcome IS DISTINCT FROM OLD.resolution_outcome
            OR NEW.resolution_note IS DISTINCT FROM OLD.resolution_note
            OR NEW.resolved_by IS DISTINCT FROM OLD.resolved_by
            OR NEW.resolved_at IS DISTINCT FROM OLD.resolved_at)
       AND NEW.resolution_outcome IS NOT NULL
       AND NEW.resolution_note IS NOT NULL
       AND NEW.resolved_by IS NOT NULL
       AND NEW.resolved_at IS NOT NULL
    THEN
        v_new_hash := CASE
            WHEN NEW.resolution_outcome = 'refunded'
             AND lower(btrim(NEW.resolution_note)) ~ '^0x[0-9a-f]{64}$'
             AND lower(btrim(NEW.resolution_note)) <> '0x0000000000000000000000000000000000000000000000000000000000000000'
            THEN lower(btrim(NEW.resolution_note))
            ELSE NULL
        END;
        IF v_new_hash IS NOT NULL THEN
            UPDATE paykit_attempt_resolutions r
            SET refund_tx_hash = v_new_hash
            WHERE r.order_id = NEW.order_id
              AND r.invoice_id = NEW.invoice_id
              AND r.action = NEW.resolution_outcome
              AND r.note = NEW.resolution_note
              AND r.operator = NEW.resolved_by
              AND r.recorded_at = NEW.resolved_at
              AND r.refund_tx_hash IS NULL;
        END IF;
        INSERT INTO paykit_attempt_resolutions (
            id, order_id, invoice_id, action, review_reason,
            observation_status, note, refund_tx_hash, operator, recorded_at
        )
        SELECT
            gen_random_uuid(),
            NEW.order_id,
            NEW.invoice_id,
            NEW.resolution_outcome,
            NEW.review_reason,
            NEW.observation->>'status',
            NEW.resolution_note,
            v_new_hash,
            NEW.resolved_by,
            NEW.resolved_at
        WHERE NOT EXISTS (
            SELECT 1 FROM paykit_attempt_resolutions r
            WHERE r.order_id = NEW.order_id
              AND r.invoice_id = NEW.invoice_id
              AND r.action IN (NEW.resolution_outcome, 'finality_confirmed')
              AND r.note = NEW.resolution_note
              AND r.operator = NEW.resolved_by
              AND r.recorded_at = NEW.resolved_at
        );
    END IF;

    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER paykit_superseded_attempts_capture_resolution
    AFTER INSERT OR UPDATE ON paykit_superseded_attempts
    FOR EACH ROW
    EXECUTE FUNCTION capture_paykit_attempt_resolution();

-- Lock 3 (`paykit_attempt_resolutions`): Create/alter table and indexes in
-- strict DAG order, suspend any existing uniqueness trigger across reruns
-- while running both historical backfills, and enable the uniqueness trigger
-- LAST before commit so historical duplicates never block startup while every
-- subsequent write is strictly enforced per obligation with zero visibility gap.
CREATE TABLE IF NOT EXISTS paykit_attempt_resolutions (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL,
    invoice_id UUID NOT NULL,
    action TEXT NOT NULL
        CHECK (action IN ('refunded', 'dismissed', 'finality_confirmed')),
    review_reason TEXT
        CHECK (review_reason IS NULL OR review_reason IN (
            'payment_settled', 'other_rail', 'detected_unconfirmed', 'upstream_inconsistent'
        )),
    observation_status TEXT,
    note TEXT NOT NULL CHECK (char_length(note) BETWEEN 1 AND 500),
    refund_tx_hash TEXT
        CHECK (
            refund_tx_hash IS NULL
            OR (refund_tx_hash ~ '^0x[0-9a-f]{64}$'
                AND refund_tx_hash <> '0x0000000000000000000000000000000000000000000000000000000000000000')
        ),
    operator TEXT NOT NULL CHECK (char_length(operator) BETWEEN 1 AND 128),
    recorded_at TIMESTAMPTZ NOT NULL
);

ALTER TABLE paykit_attempt_resolutions
    ADD COLUMN IF NOT EXISTS refund_tx_hash TEXT;

ALTER TABLE paykit_attempt_resolutions
    DROP CONSTRAINT IF EXISTS paykit_attempt_resolutions_refund_tx_hash_check;
ALTER TABLE paykit_attempt_resolutions
    ADD CONSTRAINT paykit_attempt_resolutions_refund_tx_hash_check CHECK (
        refund_tx_hash IS NULL
        OR (refund_tx_hash ~ '^0x[0-9a-f]{64}$'
            AND refund_tx_hash <> '0x0000000000000000000000000000000000000000000000000000000000000000')
    );

ALTER TABLE paykit_attempt_resolutions
    DROP CONSTRAINT IF EXISTS paykit_attempt_resolutions_order_id_fkey;

CREATE INDEX IF NOT EXISTS paykit_attempt_resolutions_order_invoice_idx
    ON paykit_attempt_resolutions (order_id, invoice_id, recorded_at, id);

CREATE INDEX IF NOT EXISTS paykit_attempt_resolutions_refund_tx_idx
    ON paykit_attempt_resolutions (lower(refund_tx_hash))
    WHERE refund_tx_hash IS NOT NULL;

CREATE OR REPLACE FUNCTION guard_usdt_refund_tx_uniqueness_on_attempt_resolutions()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.refund_tx_hash := lower(btrim(NEW.refund_tx_hash));
    IF NEW.refund_tx_hash = '0x0000000000000000000000000000000000000000000000000000000000000000' THEN
        RAISE EXCEPTION 'usdt refund transaction hash cannot be all-zero'
            USING ERRCODE = '23514';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('refund-tx|' || NEW.refund_tx_hash, 0));
    IF EXISTS (
        SELECT 1 FROM orders
        WHERE external_refund IS NOT NULL
          AND external_refund ? 'transaction_id'
          AND lower(external_refund->>'transaction_id') = NEW.refund_tx_hash
    ) OR EXISTS (
        SELECT 1 FROM paykit_attempt_resolutions
        WHERE id <> NEW.id
          AND refund_tx_hash IS NOT NULL
          AND lower(refund_tx_hash) = NEW.refund_tx_hash
    ) THEN
        RAISE EXCEPTION 'usdt refund transaction hash already recorded on another refund obligation'
            USING ERRCODE = '23505';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS paykit_attempt_resolutions_usdt_refund_tx_uniqueness
    ON paykit_attempt_resolutions;

INSERT INTO paykit_attempt_resolutions (
    id, order_id, invoice_id, action, review_reason,
    observation_status, note, refund_tx_hash, operator, recorded_at
)
SELECT
    gen_random_uuid(),
    h.order_id,
    h.invoice_id,
    h.resolution_outcome,
    h.review_reason,
    h.observation->>'status',
    h.resolution_note,
    CASE
        WHEN h.resolution_outcome = 'refunded'
         AND lower(btrim(h.resolution_note)) ~ '^0x[0-9a-f]{64}$'
         AND lower(btrim(h.resolution_note)) <> '0x0000000000000000000000000000000000000000000000000000000000000000'
        THEN lower(btrim(h.resolution_note))
        ELSE NULL
    END,
    h.resolved_by,
    h.resolved_at
FROM paykit_superseded_attempts h
WHERE h.state = 'resolved'
  AND h.resolution_outcome IS NOT NULL
  AND h.resolution_note IS NOT NULL
  AND h.resolved_by IS NOT NULL
  AND h.resolved_at IS NOT NULL
  AND NOT EXISTS (
      SELECT 1 FROM paykit_attempt_resolutions r
      WHERE r.order_id = h.order_id
        AND r.invoice_id = h.invoice_id
        AND r.action IN (h.resolution_outcome, 'finality_confirmed')
        AND r.note = h.resolution_note
        AND r.operator = h.resolved_by
        AND r.recorded_at = h.resolved_at
  );

-- Idempotent backfill for any pre-existing `paykit_attempt_resolutions` rows
-- created before `refund_tx_hash` was added (e.g., on rerun / rolling upgrade).
UPDATE paykit_attempt_resolutions
SET refund_tx_hash = lower(btrim(note))
WHERE action = 'refunded'
  AND refund_tx_hash IS NULL
  AND lower(btrim(note)) ~ '^0x[0-9a-f]{64}$'
  AND lower(btrim(note)) <> '0x0000000000000000000000000000000000000000000000000000000000000000';

CREATE TRIGGER paykit_attempt_resolutions_usdt_refund_tx_uniqueness
    BEFORE INSERT OR UPDATE OF refund_tx_hash ON paykit_attempt_resolutions
    FOR EACH ROW
    WHEN (NEW.refund_tx_hash IS NOT NULL)
    EXECUTE FUNCTION guard_usdt_refund_tx_uniqueness_on_attempt_resolutions();
