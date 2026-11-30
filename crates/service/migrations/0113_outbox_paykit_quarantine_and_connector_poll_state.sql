-- no-transaction
-- Persistent connector catalog walk cursor state (lifting the per-tick page
-- ceiling across ticks) and widened outbox quarantine vocabulary so malformed
-- `paykit.activate` / `paykit.void` rows quarantine instead of aborting the
-- worker tick. Directly rerunnable; `VALIDATE CONSTRAINT` runs in its own
-- transaction so `ACCESS EXCLUSIVE` is never held across validation.

BEGIN;
SET LOCAL lock_timeout = '10s';

CREATE TABLE IF NOT EXISTS connector_catalog_poll_state (
    connection_id UUID PRIMARY KEY REFERENCES connector_connections (id) ON DELETE CASCADE,
    next_page TEXT,
    walk_started_at TIMESTAMPTZ NOT NULL,
    seen_product_ids TEXT[] NOT NULL DEFAULT '{}',
    updated_at TIMESTAMPTZ NOT NULL
);

ALTER TABLE outbox DROP CONSTRAINT IF EXISTS outbox_quarantine_check;
ALTER TABLE outbox ADD CONSTRAINT outbox_quarantine_check
    CHECK (
        (quarantined_at IS NULL) = (quarantine_reason IS NULL)
        AND (
            quarantine_reason IS NULL
            OR quarantine_reason IN (
                'unroutable_kind',
                'missing_recipient_pubky',
                'missing_actor_pubky',
                'missing_aggregate_id',
                'malformed_paykit_payload',
                'missing_paykit_order'
            )
        )
    ) NOT VALID;
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '10s';
ALTER TABLE outbox VALIDATE CONSTRAINT outbox_quarantine_check;
COMMIT;
