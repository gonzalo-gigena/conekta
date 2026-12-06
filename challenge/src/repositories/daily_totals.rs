//! Running signed total of a company's transactions for one availability date.
//! See DECISIONS.md and migrations/.

use std::collections::BTreeMap;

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

    /// Adds `(signed amount, count)` to the company's total of each date, creating rows
    /// the first time. One statement; each date at most once (ON CONFLICT can't touch a
    /// row twice), which the BTreeMap guarantees.
    pub async fn add_lote(
        conn: &mut PgConnection,
        company_id: &str,
        totales: &BTreeMap<NaiveDate, (Decimal, i64)>,
    ) -> sqlx::Result<()> {
        let fechas: Vec<NaiveDate> = totales.keys().copied().collect();
        let montos: Vec<Decimal> = totales.values().map(|v| v.0).collect();
        let cantidades: Vec<i64> = totales.values().map(|v| v.1).collect();
        sqlx::query(
            "INSERT INTO daily_totals (company_id, fecha_disponibilidad, monto, cantidad)
             SELECT $1, f, m, c FROM UNNEST($2::date[], $3::numeric[], $4::bigint[]) AS u(f, m, c)
             ON CONFLICT (company_id, fecha_disponibilidad)
             DO UPDATE SET monto    = daily_totals.monto + EXCLUDED.monto,
                           cantidad = daily_totals.cantidad + EXCLUDED.cantidad",
        )
        .bind(company_id)
        .bind(fechas)
        .bind(montos)
        .bind(cantidades)
        .execute(conn)
        .await?;
        Ok(())
    }
}
