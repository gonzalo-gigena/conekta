-- Never edit an applied migration: add a new one.
-- A dispersion's CSV report is read in pages of (company, day) ordered by
-- (aplicada_en, transaction_id), so every page is one index range (keyset, no OFFSET).
-- It starts with (company_id, fecha_disponibilidad), so the old index on just those
-- two is redundant: dropped, one less index to update per inserted transaction.
-- ponytail: plain CREATE INDEX blocks writes while it builds; on a live big table use
-- CREATE INDEX CONCURRENTLY in a `-- no-transaction` migration.
CREATE INDEX IF NOT EXISTS "idx-transactions-company_id-fecha_disponibilidad-aplicada_en"
    ON transactions (company_id, fecha_disponibilidad, aplicada_en, transaction_id);

DROP INDEX IF EXISTS "idx-transactions-company_id-fecha_disponibilidad";
