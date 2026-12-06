-- Never edit an applied migration: add a new one.
-- A sent dispersion is a row here; a projected one (not sent yet) is read from
-- daily_totals. See DECISIONS.md.
CREATE TABLE IF NOT EXISTS dispersions (
    dispersion_id        VARCHAR PRIMARY KEY,
    monto                NUMERIC(14, 2) NOT NULL, -- MXN
    company_id           VARCHAR NOT NULL,
    estado               VARCHAR(16) NOT NULL CHECK (estado IN ('proyectada', 'enviada', 'pagada', 'fallida')),
    fecha_disponibilidad DATE NOT NULL,
    transacciones        BIGINT NOT NULL DEFAULT 0,
    creada_en            TIMESTAMPTZ NOT NULL,
    enviada_en           TIMESTAMPTZ,
    resuelta_en          TIMESTAMPTZ,
    intentos             INT NOT NULL DEFAULT 0,
    ultimo_error         TEXT
);

-- GET /companies/{id}/dispersions looks up by company + availability date
CREATE INDEX IF NOT EXISTS "idx-dispersions-company_id-fecha_disponibilidad"
    ON dispersions (company_id, fecha_disponibilidad);

-- A dispersion's CSV report lists its transactions by company + availability date
CREATE INDEX IF NOT EXISTS "idx-transactions-company_id-fecha_disponibilidad"
    ON transactions (company_id, fecha_disponibilidad);

-- `creada_en` of a projected dispersion: when its first transaction arrived.
-- Set on insert only; daily_totals::add's ON CONFLICT UPDATE leaves it alone.
ALTER TABLE daily_totals
    ADD COLUMN IF NOT EXISTS creada_en TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();
