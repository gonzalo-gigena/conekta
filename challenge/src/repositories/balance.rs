//! A company's balance, read from daily_totals plus its last transaction.

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use sqlx::PgPool;

#[derive(sqlx::FromRow)]
pub struct Balance {
    pub saldo_total: Decimal,
    pub saldo_disponible: Decimal,
    pub saldo_pendiente: Decimal,
    pub ultima_transaccion_id: String,
    pub actualizado_al: DateTime<Utc>,
}

pub struct BalanceRepository;

impl BalanceRepository {
    /// One statement sees one consistent snapshot, so the totals and the last
    /// transaction always match each other. None if the company has no transactions.
    pub async fn get(
        db: &PgPool,
        company_id: &str,
        hoy: NaiveDate,
    ) -> sqlx::Result<Option<Balance>> {
        // The subquery returns no row for a company without transactions, so the JOIN
        // does too.
        sqlx::query_as(
            "SELECT
                 COALESCE(SUM(d.monto), 0) - x.dispersado                           AS saldo_total,
                 COALESCE(SUM(d.monto) FILTER (WHERE d.fecha_disponibilidad <= $2), 0)
                     - x.dispersado                                                 AS saldo_disponible,
                 COALESCE(SUM(d.monto) FILTER (WHERE d.fecha_disponibilidad >  $2), 0) AS saldo_pendiente,
                 u.transaction_id AS ultima_transaccion_id,
                 u.aplicada_en    AS actualizado_al
             FROM (SELECT transaction_id, aplicada_en
                   FROM transactions
                   WHERE company_id = $1
                   ORDER BY aplicada_en DESC
                   LIMIT 1) u
             JOIN daily_totals d ON d.company_id = $1
             -- sent or paid money left the balance; a failed dispersion gave it back
             CROSS JOIN (SELECT COALESCE(SUM(monto), 0) AS dispersado
                         FROM dispersions
                         WHERE company_id = $1 AND estado <> 'fallida') x
             GROUP BY u.transaction_id, u.aplicada_en, x.dispersado",
        )
        .bind(company_id)
        .bind(hoy)
        .fetch_optional(db)
        .await
    }
}
