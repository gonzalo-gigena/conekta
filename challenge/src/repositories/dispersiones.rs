//! A company's dispersions for one availability date. Every payout attempt is a
//! row of `dispersions`; money not sent yet is the projected one, computed from
//! daily_totals. See DECISIONS.md.

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use sqlx::PgPool;

use crate::repositories::lock_company;

/// After this many failed attempts for one (company, day) the sender stops
/// retrying it: the money stays in the balance for someone to look at.
pub const MAX_FALLIDAS: i64 = 5;

#[derive(sqlx::FromRow)]
pub struct Dispersion {
    pub dispersion_id: String,
    pub monto: Decimal,
    pub estado: String,
    pub transacciones: i64,
    pub creada_en: DateTime<Utc>,
    pub enviada_en: Option<DateTime<Utc>>,
    pub resuelta_en: Option<DateTime<Utc>>,
    pub intentos: i32,
    pub ultimo_error: Option<String>,
    pub reintento_de: Option<String>,
}

/// A dispersion whose payout isn't resolved yet (estado 'enviada').
#[derive(sqlx::FromRow, Debug)]
pub struct EnVuelo {
    pub dispersion_id: String,
    pub company_id: String,
    pub monto: Decimal,
    pub intentos: i32,
}

pub struct DispersionRepository;

impl DispersionRepository {
    /// The day's first dispersion id. Later ones add `_2`, `_3`… Deterministic, so the
    /// projected one shows under the id the sender will insert.
    pub fn base_id(company_id: &str, fecha: NaiveDate) -> String {
        format!("dsp_{company_id}_{}", fecha.format("%Y%m%d"))
    }

    /// Every dispersion of that day, plus the projected one if money arrived that no
    /// non-failed dispersion covers. Empty if the company has nothing for that day.
    /// One statement, one snapshot.
    pub async fn by_company_and_date(
        db: &PgPool,
        company_id: &str,
        fecha: NaiveDate,
    ) -> sqlx::Result<Vec<Dispersion>> {
        sqlx::query_as(
            "SELECT dispersion_id, monto, estado, transacciones, creada_en,
                    enviada_en, resuelta_en, intentos, ultimo_error, reintento_de
             FROM dispersions
             WHERE company_id = $1 AND fecha_disponibilidad = $2
             UNION ALL
             SELECT CASE WHEN p.n = 0 THEN $3 ELSE $3 || '_' || (p.n + 1) END,
                    t.monto - p.monto, 'proyectada', (t.cantidad - p.transacciones)::BIGINT,
                    GREATEST(t.creada_en, p.ultima), NULL, NULL, 0, NULL, NULL
             FROM daily_totals t,
                  (SELECT COUNT(*) AS n,
                          COALESCE(SUM(monto) FILTER (WHERE estado <> 'fallida'), 0) AS monto,
                          COALESCE(SUM(transacciones) FILTER (WHERE estado <> 'fallida'), 0) AS transacciones,
                          MAX(creada_en) AS ultima
                   FROM dispersions
                   WHERE company_id = $1 AND fecha_disponibilidad = $2) p
             WHERE t.company_id = $1 AND t.fecha_disponibilidad = $2
               AND t.cantidad > p.transacciones
             ORDER BY creada_en",
        )
        .bind(company_id)
        .bind(fecha)
        .bind(Self::base_id(company_id, fecha))
        .fetch_all(db)
        .await
    }

    /// (company, day) pairs up to `hasta` with money no non-failed dispersion covers.
    // ponytail: reads every daily_totals row up to `hasta`; fine at ~1000 companies,
    // add a "fully sent" flag if the nightly run gets slow.
    pub async fn pendientes(
        db: &PgPool,
        hasta: NaiveDate,
    ) -> sqlx::Result<Vec<(String, NaiveDate)>> {
        sqlx::query_as(
            "SELECT t.company_id, t.fecha_disponibilidad
             FROM daily_totals t,
                  LATERAL (SELECT COALESCE(SUM(monto) FILTER (WHERE estado <> 'fallida'), 0) AS monto,
                                  COUNT(*) FILTER (WHERE estado = 'fallida') AS fallidas
                           FROM dispersions d
                           WHERE d.company_id = t.company_id
                             AND d.fecha_disponibilidad = t.fecha_disponibilidad) p
             WHERE t.fecha_disponibilidad <= $1
               AND t.monto > p.monto
               AND p.fallidas < $2
             ORDER BY t.fecha_disponibilidad, t.company_id",
        )
        .bind(hasta)
        .bind(MAX_FALLIDAS)
        .fetch_all(db)
        .await
    }

    /// Inserts the next dispersion of that day as 'enviada', for whatever money is not
    /// covered yet, before any payout call: from here on it is off the balance. None if
    /// there's nothing positive left (or it failed too many times).
    ///
    /// Under the company lock, so it can't race a refund or another sender, and
    /// `creada_en` (clock_timestamp) is the cut-off for the CSV report: this
    /// dispersion's transactions are the ones applied after the previous non-failed
    /// dispersion's creada_en and before its own.
    pub async fn reservar(
        db: &PgPool,
        company_id: &str,
        fecha: NaiveDate,
    ) -> sqlx::Result<Option<EnVuelo>> {
        let mut txn = db.begin().await?;
        lock_company(&mut txn, company_id).await?;
        let d = sqlx::query_as(
            "WITH previas AS (
                 SELECT COUNT(*) AS n,
                        COALESCE(SUM(monto) FILTER (WHERE estado <> 'fallida'), 0) AS monto,
                        COALESCE(SUM(transacciones) FILTER (WHERE estado <> 'fallida'), 0) AS transacciones,
                        COUNT(*) FILTER (WHERE estado = 'fallida') AS fallidas
                 FROM dispersions
                 WHERE company_id = $1 AND fecha_disponibilidad = $2
             ),
             -- the latest failed attempt nobody retried yet; none means this is new money
             reintento AS (
                 SELECT f.dispersion_id
                 FROM dispersions f
                 WHERE f.company_id = $1 AND f.fecha_disponibilidad = $2 AND f.estado = 'fallida'
                   AND NOT EXISTS (SELECT 1 FROM dispersions r WHERE r.reintento_de = f.dispersion_id)
                 ORDER BY f.creada_en DESC
                 LIMIT 1
             )
             INSERT INTO dispersions
                 (dispersion_id, monto, company_id, estado, fecha_disponibilidad,
                  transacciones, creada_en, enviada_en, reintento_de)
             SELECT CASE WHEN p.n = 0 THEN $3 ELSE $3 || '_' || (p.n + 1) END,
                    t.monto - p.monto, $1, 'enviada', $2,
                    (t.cantidad - p.transacciones)::BIGINT, clock_timestamp(), clock_timestamp(),
                    (SELECT dispersion_id FROM reintento)
             FROM daily_totals t, previas p
             WHERE t.company_id = $1 AND t.fecha_disponibilidad = $2
               AND t.monto > p.monto
               AND p.fallidas < $4
             RETURNING dispersion_id, company_id, monto, intentos",
        )
        .bind(company_id)
        .bind(fecha)
        .bind(Self::base_id(company_id, fecha))
        .bind(MAX_FALLIDAS)
        .fetch_optional(&mut *txn)
        .await?;
        txn.commit().await?;
        Ok(d)
    }

    /// Dispersions whose payout isn't resolved yet, oldest first.
    pub async fn en_vuelo(db: &PgPool) -> sqlx::Result<Vec<EnVuelo>> {
        sqlx::query_as(
            "SELECT dispersion_id, company_id, monto, intentos
             FROM dispersions
             WHERE estado = 'enviada'
             ORDER BY creada_en",
        )
        .fetch_all(db)
        .await
    }

    /// Final state of one attempt: 'pagada', or 'fallida' (its money is back in the
    /// balance and the next run retries it as a new row).
    pub async fn resolver(
        db: &PgPool,
        dispersion_id: &str,
        estado: &str,
        error: Option<&str>,
    ) -> sqlx::Result<()> {
        // `estado = 'enviada'`: never overwrite a resolution another sender already made.
        sqlx::query(
            "UPDATE dispersions
             SET estado = $2, resuelta_en = clock_timestamp(), intentos = intentos + 1,
                 ultimo_error = COALESCE($3, ultimo_error)
             WHERE dispersion_id = $1 AND estado = 'enviada'",
        )
        .bind(dispersion_id)
        .bind(estado)
        .bind(error)
        .execute(db)
        .await?;
        Ok(())
    }

    /// No answer yet (timeout, API down, payout in process): stays 'enviada', the
    /// reconciler asks again.
    pub async fn reintentar_despues(
        db: &PgPool,
        dispersion_id: &str,
        error: &str,
    ) -> sqlx::Result<()> {
        sqlx::query(
            "UPDATE dispersions
             SET intentos = intentos + 1, ultimo_error = $2
             WHERE dispersion_id = $1 AND estado = 'enviada'",
        )
        .bind(dispersion_id)
        .bind(error)
        .execute(db)
        .await?;
        Ok(())
    }
}
