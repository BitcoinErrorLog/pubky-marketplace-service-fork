-- no-transaction
-- Serves connector-worker event feed polling, webhook enqueue cursor scans,
-- and seller event pagination without full sequential scans of `events`.
CREATE INDEX CONCURRENTLY events_sequence_idx
    ON events (sequence)
