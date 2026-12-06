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

    /// True if a transaction with this id is already stored.
    pub async fn exists(conn: &mut PgConnection, transaction_id: &str) -> sqlx::Result<bool> {
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM transactions WHERE transaction_id = $1)")
            .bind(transaction_id)
            .fetch_one(conn)
            .await
    }

    pub async fn insert(conn: &mut PgConnection, t: &Transaction) -> sqlx::Result<()> {
        sqlx::query(
            "INSERT INTO transactions
                 (transaction_id, company_id, tipo, monto, fecha_creacion, fecha_disponibilidad)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&t.transaction_id)
        .bind(&t.company_id)
        .bind(t.tipo.as_str())
        .bind(t.monto)
        .bind(t.fecha_creacion)
        .bind(t.fecha_disponibilidad)
        .execute(conn)
        .await?;
        Ok(())
    }
}
