-- no-transaction
-- Serves seller offer-list queries without full sequential scans of `offers`.
CREATE INDEX CONCURRENTLY offers_seller_idx
    ON offers (seller_pubky, created_at DESC, id DESC)
