-- no-transaction
-- Expression partial index for duplicate external-refund transaction hash
-- checks in `refund.record_external`.
CREATE INDEX CONCURRENTLY orders_external_refund_tx_idx
    ON orders ((lower(external_refund->>'transaction_id')))
    WHERE external_refund IS NOT NULL AND external_refund ? 'transaction_id'
