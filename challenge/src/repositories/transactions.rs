//! A row of the `transactions` table. See migrations/.

use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
use rust_decimal::Decimal;
use serde::Deserialize;
use sqlx::{PgConnection, PgPool};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Tipo {
    Cargo,
    Devolucion,
    Contracargo,
}

impl Tipo {
    /// Effect of `monto` on the balance: cargo adds, devolucion and contracargo subtract.
    pub fn signed(&self, monto: Decimal) -> Decimal {
        match self {
            Tipo::Cargo => monto,
            Tipo::Devolucion | Tipo::Contracargo => -monto,
        }
    }

    /// The value stored in the `tipo` column.
    fn as_str(&self) -> &'static str {
        match self {
            Tipo::Cargo => "cargo",
            Tipo::Devolucion => "devolucion",
            Tipo::Contracargo => "contracargo",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct Transaction {
    pub transaction_id: String,
    pub company_id: String,
    pub tipo: Tipo,
    pub monto: Decimal, // MXN
    pub fecha_creacion: DateTime<FixedOffset>,
    pub fecha_disponibilidad: NaiveDate,
}

/// A line of a dispersion's CSV report. `monto` is signed (cargo +, devolucion and
/// contracargo −) so the lines add up to the dispersion's monto.
#[derive(sqlx::FromRow)]
pub struct FilaReporte {
    pub transaction_id: String,
    pub tipo: String,
    pub monto: Decimal,
    pub fecha_creacion: DateTime<Utc>,
    pub aplicada_en: DateTime<Utc>,
}

pub struct TransactionRepository;

impl TransactionRepository {
    /// Next page of a dispersion's report: the company's transactions for `fecha`
    /// applied in (desde, hasta], after `despues` = (aplicada_en, transaction_id) of the
    /// previous page's last row. Keyset, so each page is one index range, however deep.
    pub async fn pagina_reporte(
        db: &PgPool,
        company_id: &str,
        fecha: NaiveDate,
        (desde, hasta): (DateTime<Utc>, DateTime<Utc>),
        despues: (DateTime<Utc>, &str),
        limite: i64,
    ) -> sqlx::Result<Vec<FilaReporte>> {
        sqlx::query_as(
            "SELECT transaction_id, tipo,
                    CASE WHEN tipo = 'cargo' THEN monto ELSE -monto END AS monto,
                    fecha_creacion, aplicada_en
             FROM transactions
             WHERE company_id = $1 AND fecha_disponibilidad = $2
               AND aplicada_en > $3 AND aplicada_en <= $4
               AND (aplicada_en, transaction_id) > ($5, $6)
             ORDER BY aplicada_en, transaction_id
             LIMIT $7",
        )
        .bind(company_id)
        .bind(fecha)
        .bind(desde)
        .bind(hasta)
        .bind(despues.0)
        .bind(despues.1)
        .bind(limite)
        .fetch_all(db)
        .await
    }

    /// Which of these ids are already stored.
    pub async fn existentes(conn: &mut PgConnection, ids: &[&str]) -> sqlx::Result<Vec<String>> {
        sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE transaction_id = ANY($1)")
            .bind(ids)
            .fetch_all(conn)
            .await
    }

    /// One multi-row insert, in the given order: `aplicada_en` (clock_timestamp, per row)
    /// grows along it. Fails as a whole on a duplicate id (the batch rolls back).
    pub async fn insert_lote(
        conn: &mut PgConnection,
        company_id: &str,
        ts: &[&Transaction],
    ) -> sqlx::Result<()> {
        let ids: Vec<&str> = ts.iter().map(|t| t.transaction_id.as_str()).collect();
        let tipos: Vec<&str> = ts.iter().map(|t| t.tipo.as_str()).collect();
        let montos: Vec<Decimal> = ts.iter().map(|t| t.monto).collect();
        let creadas: Vec<DateTime<Utc>> = ts.iter().map(|t| t.fecha_creacion.to_utc()).collect();
        let fechas: Vec<NaiveDate> = ts.iter().map(|t| t.fecha_disponibilidad).collect();
        sqlx::query(
            "INSERT INTO transactions
                 (transaction_id, company_id, tipo, monto, fecha_creacion, fecha_disponibilidad)
             SELECT id, $1, tipo, monto, fc, fd
             FROM UNNEST($2::varchar[], $3::varchar[], $4::numeric[], $5::timestamptz[], $6::date[])
                  WITH ORDINALITY AS u(id, tipo, monto, fc, fd, n)
             ORDER BY n",
        )
        .bind(company_id)
        .bind(ids)
        .bind(tipos)
        .bind(montos)
        .bind(creadas)
        .bind(fechas)
        .execute(conn)
        .await?;
        Ok(())
    }
}
