-- no-transaction
-- Partial index for the offer negotiation-window expiry sweep.
CREATE INDEX CONCURRENTLY offers_negotiating_expiry_idx
    ON offers (state, expires_at)
    WHERE state IN ('pending', 'countered')
