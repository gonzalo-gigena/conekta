-- Running signed total per (company, availability date), updated alongside each
-- inserted transaction. Balance and projected dispersions read these few rows
-- instead of scanning `transactions`. See DECISIONS.md.
CREATE TABLE IF NOT EXISTS daily_totals (
    company_id           VARCHAR NOT NULL,
    fecha_disponibilidad DATE NOT NULL,
    monto                NUMERIC(14, 2) NOT NULL DEFAULT 0, -- signed: cargo +, contracargo -, devolucion -
    cantidad             BIGINT NOT NULL DEFAULT 0,         -- number of transactions in this total
    PRIMARY KEY (company_id, fecha_disponibilidad)
);
