-- no-transaction
-- Serves event-kind and time-window scans (payment confirmations, stat
-- attestations, webhook enqueue cutoffs) without sequential scans of `events`.
CREATE INDEX CONCURRENTLY events_kind_occurred_at_idx
    ON events (kind, occurred_at)
