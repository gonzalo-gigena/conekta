-- When the transaction was applied (not when the producer created it), for the
-- balance's `actualizado_al` / `ultima_transaccion_id`. clock_timestamp(), not now():
-- now() is the start of the DB transaction, before the company lock, so it could
-- order two transactions of the same company backwards. The insert runs under the
-- lock, so this is increasing per company.
ALTER TABLE transactions
    ADD COLUMN IF NOT EXISTS aplicada_en TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();

CREATE INDEX IF NOT EXISTS "idx-transactions-company_id-aplicada_en"
    ON transactions (company_id, aplicada_en DESC);
