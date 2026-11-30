-- no-transaction
-- Partial index for Paykit USDT finality polling and 7-day escalation sweeps.
CREATE INDEX CONCURRENTLY orders_payment_finality_due_idx
    ON orders (payment_finality_at, id)
    WHERE payment_method = 'paykit' AND payment_finality IN ('pending', 'reverted')
