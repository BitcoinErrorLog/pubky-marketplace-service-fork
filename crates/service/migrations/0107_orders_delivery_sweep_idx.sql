-- no-transaction
-- Partial index for the delivery-assumption and auto-complete sweeps over
-- active post-payment orders (`paid`, `shipped`, `delivered`).
CREATE INDEX CONCURRENTLY orders_delivery_sweep_idx
    ON orders (state, fulfillment, id)
    WHERE state IN ('paid', 'shipped', 'delivered')
