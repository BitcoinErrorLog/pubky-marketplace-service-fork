-- no-transaction
-- Serves buyer offer-list queries without full sequential scans of `offers`.
CREATE INDEX CONCURRENTLY offers_buyer_idx
    ON offers (buyer_pubky, created_at DESC, id DESC)
