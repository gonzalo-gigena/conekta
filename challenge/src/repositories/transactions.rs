//! A row of the `transactions` table. See migrations/.

use chrono::{DateTime, FixedOffset, NaiveDate};
use rust_decimal::Decimal;
use serde::Deserialize;
use sqlx::PgConnection;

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

pub struct TransactionRepository;

impl TransactionRepository {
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
