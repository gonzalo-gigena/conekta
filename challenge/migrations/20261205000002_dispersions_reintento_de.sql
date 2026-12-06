-- Never edit an applied migration: add a new one.
-- Every payout attempt is its own row (its dispersion_id is the payout's
-- idempotency key). A retry after a failed one points at it. See DECISIONS.md.
ALTER TABLE dispersions
    ADD COLUMN IF NOT EXISTS reintento_de VARCHAR REFERENCES dispersions (dispersion_id);

-- The reconciler looks for in-flight payouts every minute.
CREATE INDEX IF NOT EXISTS "idx-dispersions-en-vuelo"
    ON dispersions (creada_en) WHERE estado = 'enviada';
