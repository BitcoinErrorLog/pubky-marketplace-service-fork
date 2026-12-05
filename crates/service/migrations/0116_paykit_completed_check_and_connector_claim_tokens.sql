-- no-transaction
-- Separate completed Paykit verification timestamp on `orders` from the
-- pre-HTTP claim timestamp `paykit_last_checked_at`, add database-enforced
-- rolling-deploy guards on `payments` and `orders`:
--   1. deferred `payments_fiat_confirmation_provenance_guard` requiring
--      `orders.fiat_verified_by IS NOT NULL` at commit on every `paypal` or
--      `stripe` confirmation so no stale pre-0116 Paykit worker can confirm an
--      unpaid fiat-rebound payment while remaining compatible with pre-0116 and
--      `0116+` on-time and late fiat confirmations;
--   2. `orders.payment_finality_fence` + `orders_usdt_payment_finality_fence_guard`
--      requiring a strict fence increment on every USDT transition into terminal
--      `final` (including `NULL -> final`, `pending -> final`, `reverted -> final`,
--      and non-USDT -> USDT while `final`) as well as `reverted -> pending`, and
--      forbidding any mutation out of terminal USDT `final`;
--   3. `orders_paykit_request_state_method_guard` forbidding non-NULL
--      `paykit_request_state` on non-Paykit payment methods (such as `paypal` or
--      `stripe`), aborting pre-0116 Paykit worker settlement/review transactions
--      racing after a buyer rebind;
-- and add monotonic `claim_generation` tokens, `unstarted_claim_attempts`
-- markers, and monotonic `attempt_floor` guards on connector order pushes,
-- mirror actions, and inbound events.
-- Because live traffic accesses both `{payments, orders}` (confirmations lock
-- `payments -> orders`, while checkouts insert `orders -> payments` and PayPal
-- refunds read `orders -> lock payments`) AND `{orders, connector_order_push}`
-- (`on_payment_confirmed` reads `orders -> inserts connector_order_push`, while
-- `mark_created` and `mirror_current_refund` access `connector_order_push ->
-- orders`) in BOTH directions, this migration uses `-- no-transaction` with
-- explicit single-table `BEGIN; SET LOCAL lock_timeout = '10s'; ... COMMIT;`
-- transactions so at most ONE user table is locked per transaction (making
-- multi-table `40P01` deadlocks mathematically impossible) and zero weaker-to-
-- stronger lock upgrades occur inside any block. Runs identically under
-- `sqlx::migrate!()` (`Migrator::run_direct`) or bare `psql -f`.
-- Additive, constant-default / nullable, zero-rewrite, rolling-deploy safe, and
-- directly rerunnable. There is no down migration.

-- Transaction 1 (`payments` only; acquires `ShareRowExclusiveLock` only on
-- fresh install and zero table locks on rerun -- never `AccessExclusiveLock`,
-- never blocks concurrent `SELECT`s, and never overlaps any `orders` lock.)
BEGIN;
SET LOCAL lock_timeout = '10s';
CREATE OR REPLACE FUNCTION guard_payments_fiat_confirmation_provenance()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    verified_by TEXT;
BEGIN
    SELECT o.fiat_verified_by INTO verified_by
    FROM orders o
    WHERE o.id = NEW.order_id;
    IF verified_by IS NULL THEN
        RAISE EXCEPTION 'fiat payment confirmation refused on adapter %: missing orders.fiat_verified_by provenance',
            NEW.adapter;
    END IF;
    RETURN NULL;
END;
$$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgname = 'payments_fiat_confirmation_provenance_guard'
          AND tgrelid = 'payments'::regclass
          AND NOT tgisinternal
    ) THEN
        CREATE CONSTRAINT TRIGGER payments_fiat_confirmation_provenance_guard
            AFTER UPDATE OF state ON payments
            DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW
            WHEN (NEW.adapter IN ('paypal', 'stripe')
                  AND OLD.state IS DISTINCT FROM 'confirmed'
                  AND NEW.state = 'confirmed')
            EXECUTE FUNCTION guard_payments_fiat_confirmation_provenance();
    END IF;
END;
$$;
COMMIT;

-- Transaction 2 (`orders` only; `ALTER TABLE` acquires `AccessExclusiveLock`
-- first, then `CREATE OR REPLACE TRIGGER` runs under the already-held lock
-- with zero lock upgrades.)
BEGIN;
SET LOCAL lock_timeout = '10s';
ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS paykit_last_check_completed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS payment_finality_fence BIGINT NOT NULL DEFAULT 0;

CREATE OR REPLACE FUNCTION guard_usdt_payment_finality_transition()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    old_is_usdt BOOLEAN := UPPER(COALESCE(OLD.payment_asset, '')) = 'USDT';
    new_is_usdt BOOLEAN := UPPER(COALESCE(NEW.payment_asset, '')) = 'USDT';
BEGIN
    IF NOT old_is_usdt AND NOT new_is_usdt THEN
        RETURN NEW;
    END IF;

    IF old_is_usdt AND OLD.payment_finality = 'final' THEN
        IF NEW.payment_finality IS DISTINCT FROM 'final' THEN
            RAISE EXCEPTION 'terminal USDT payment_finality (final -> %) cannot be changed',
                COALESCE(NEW.payment_finality, 'NULL');
        END IF;
        IF NOT new_is_usdt THEN
            RAISE EXCEPTION 'terminal USDT payment_asset cannot be changed once payment_finality is final';
        END IF;
    END IF;

    IF (new_is_usdt
        AND NEW.payment_finality = 'final'
        AND (OLD.payment_finality IS DISTINCT FROM 'final' OR NOT old_is_usdt))
       OR (OLD.payment_finality = 'reverted' AND NEW.payment_finality = 'pending')
    THEN
        IF NEW.payment_finality_fence <= OLD.payment_finality_fence THEN
            RAISE EXCEPTION 'unfenced USDT payment_finality transition (% -> %) refused: upgrade worker to 0116+',
                COALESCE(OLD.payment_finality, 'NULL'), NEW.payment_finality;
        END IF;
    END IF;

    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER orders_usdt_payment_finality_fence_guard
    BEFORE UPDATE OF payment_finality, payment_asset ON orders
    FOR EACH ROW
    WHEN (OLD.payment_finality IS DISTINCT FROM NEW.payment_finality
          OR OLD.payment_asset IS DISTINCT FROM NEW.payment_asset)
    EXECUTE FUNCTION guard_usdt_payment_finality_transition();

CREATE OR REPLACE FUNCTION guard_orders_paykit_request_state_method()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.paykit_request_state IS NOT NULL
       AND NEW.payment_method IS NOT NULL
       AND NEW.payment_method NOT IN ('paykit', 'bitcoin', 'usdt')
    THEN
        RAISE EXCEPTION 'paykit_request_state (%) cannot be set on non-paykit payment_method (%)',
            NEW.paykit_request_state, NEW.payment_method;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER orders_paykit_request_state_method_guard
    BEFORE UPDATE OF payment_method, paykit_request_state ON orders
    FOR EACH ROW
    WHEN (NEW.paykit_request_state IS NOT NULL)
    EXECUTE FUNCTION guard_orders_paykit_request_state_method();
COMMIT;

-- Transaction 3 (`connector_order_push` only)
BEGIN;
SET LOCAL lock_timeout = '10s';
ALTER TABLE connector_order_push
    ADD COLUMN IF NOT EXISTS claim_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS unstarted_claim_attempts INTEGER,
    ADD COLUMN IF NOT EXISTS attempt_floor INTEGER NOT NULL DEFAULT 0;

-- Prevent `attempts` from ever decreasing on `connector_order_push` or
-- `connector_order_actions` except for a fenced `0116+` unstarted lease-yield
-- refund (`OLD.unstarted_claim_attempts = OLD.attempts` -> `NULL` and
-- `NEW.attempts = GREATEST(OLD.attempts - 1, 0) >= OLD.attempt_floor`).
-- Any other decrease (such as a pre-0116 API replica running legacy
-- `retry_push` with `SET attempts = 0`) is rewritten atomically into a
-- monotonic `attempt_floor` bump (`GREATEST(OLD.attempt_floor, OLD.attempts) + 1`)
-- so post-retry claims NEVER reuse an earlier `attempts` value claimed by a
-- stalled pre-0116 worker (closing the mixed-version Shopify/action settlement ABA).
CREATE OR REPLACE FUNCTION guard_connector_attempts_monotonic()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.attempts >= OLD.attempts THEN
        RETURN NEW;
    END IF;

    IF OLD.unstarted_claim_attempts IS NOT NULL
       AND OLD.unstarted_claim_attempts = OLD.attempts
       AND NEW.unstarted_claim_attempts IS NULL
       AND NEW.attempts = GREATEST(OLD.attempts - 1, 0)
       AND NEW.attempts >= OLD.attempt_floor
    THEN
        RETURN NEW;
    END IF;

    NEW.attempt_floor := GREATEST(OLD.attempt_floor, OLD.attempts) + 1;
    NEW.attempts := NEW.attempt_floor;
    NEW.unstarted_claim_attempts := NULL;
    NEW.claim_generation := GREATEST(NEW.claim_generation, OLD.claim_generation + 1);
    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER connector_order_push_attempts_monotonic_guard
    BEFORE UPDATE OF attempts ON connector_order_push
    FOR EACH ROW
    WHEN (NEW.attempts < OLD.attempts)
    EXECUTE FUNCTION guard_connector_attempts_monotonic();
COMMIT;

-- Transaction 4 (`connector_order_actions` only)
BEGIN;
SET LOCAL lock_timeout = '10s';
ALTER TABLE connector_order_actions
    ADD COLUMN IF NOT EXISTS claim_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS unstarted_claim_attempts INTEGER,
    ADD COLUMN IF NOT EXISTS attempt_floor INTEGER NOT NULL DEFAULT 0;

CREATE OR REPLACE TRIGGER connector_order_actions_attempts_monotonic_guard
    BEFORE UPDATE OF attempts ON connector_order_actions
    FOR EACH ROW
    WHEN (NEW.attempts < OLD.attempts)
    EXECUTE FUNCTION guard_connector_attempts_monotonic();
COMMIT;

-- Transaction 5 (`connector_inbound_events` only)
BEGIN;
SET LOCAL lock_timeout = '10s';
ALTER TABLE connector_inbound_events
    ADD COLUMN IF NOT EXISTS claim_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS unstarted_claim_attempts INTEGER;
COMMIT;
