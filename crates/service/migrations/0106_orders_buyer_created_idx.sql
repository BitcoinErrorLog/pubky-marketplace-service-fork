-- no-transaction
-- Serves buyer order-list queries (`GET /v1/orders`) without full scans of
-- `orders`.
CREATE INDEX CONCURRENTLY orders_buyer_created_idx
    ON orders (buyer_pubky, created_at DESC, id DESC)
