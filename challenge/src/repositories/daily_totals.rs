//! Running signed total of a company's transactions for one availability date.
//! See DECISIONS.md and migrations/.

use chrono::NaiveDate;
use rust_decimal::Decimal;
use sqlx::PgConnection;

pub struct DailyTotalsRepository;

impl DailyTotalsRepository {
    /// The company's balance: the sum of all its daily totals minus what was dispersed
    /// (sent or paid; a failed dispersion gives its money back). 0 if it has nothing yet.
    pub async fn balance(conn: &mut PgConnection, company_id: &str) -> sqlx::Result<Decimal> {
        sqlx::query_scalar(
            "SELECT COALESCE((SELECT SUM(monto) FROM daily_totals WHERE company_id = $1), 0)
                  - COALESCE((SELECT SUM(monto) FROM dispersions
                              WHERE company_id = $1 AND estado <> 'fallida'), 0)",
        )
        .bind(company_id)
        .fetch_one(conn)
        .await
    }

    /// Adds a signed amount to the company's total for that date, creating the row
    /// the first time.
    pub async fn add(
        conn: &mut PgConnection,
        company_id: &str,
        fecha_disponibilidad: NaiveDate,
        monto: Decimal,
    ) -> sqlx::Result<()> {
        sqlx::query(
            "INSERT INTO daily_totals (company_id, fecha_disponibilidad, monto, cantidad)
             VALUES ($1, $2, $3, 1)
             ON CONFLICT (company_id, fecha_disponibilidad)
             DO UPDATE SET monto    = daily_totals.monto + EXCLUDED.monto,
                           cantidad = daily_totals.cantidad + 1",
        )
        .bind(company_id)
        .bind(fecha_disponibilidad)
        .bind(monto)
        .execute(conn)
        .await?;
        Ok(())
    }
}
