-- Never edit an applied migration: add a new one.
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id       VARCHAR PRIMARY KEY,
    company_id           VARCHAR NOT NULL,
    tipo                 VARCHAR(16) NOT NULL CHECK (tipo IN ('cargo', 'devolucion', 'contracargo')),
    monto                NUMERIC(14, 2) NOT NULL, -- MXN
    fecha_creacion       TIMESTAMPTZ NOT NULL,
    fecha_disponibilidad DATE NOT NULL
);

-- dispersions endpoint looks up by company + availability date
CREATE INDEX IF NOT EXISTS "idx-transactions-company_id-fecha_disponibilidad"
    ON transactions (company_id, fecha_disponibilidad);
