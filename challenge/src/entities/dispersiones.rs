//! A company's dispersions for one availability date. Sent ones are rows of
//! `dispersions`; the projected one (not sent yet) is its daily_totals row.

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use sqlx::PgPool;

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
}

/// The projected dispersion's id. Deterministic, so the sender can insert the
/// real row under the same id and clients see it move from proyectada to enviada.
pub fn projected_id(company_id: &str, fecha: NaiveDate) -> String {
    format!("dsp_{company_id}_{}", fecha.format("%Y%m%d"))
}

/// Sent dispersions of that day, or the projected one if none was sent yet.
/// Empty if the company has nothing for that day. One statement, one snapshot.
pub async fn by_company_and_date(
    db: &PgPool,
    company_id: &str,
    fecha: NaiveDate,
) -> sqlx::Result<Vec<Dispersion>> {
    // transactions applied after the day was sent are hidden by NOT EXISTS;
    // project daily_totals.monto - SUM(non-fallida dispersions) once the sender exists.
    sqlx::query_as(
        "SELECT dispersion_id, monto, estado, transacciones, creada_en,
                enviada_en, resuelta_en, intentos, ultimo_error
         FROM dispersions
         WHERE company_id = $1 AND fecha_disponibilidad = $2
         UNION ALL
         SELECT $3, monto, 'proyectada', cantidad, creada_en,
                NULL, NULL, 0, NULL
         FROM daily_totals
         WHERE company_id = $1 AND fecha_disponibilidad = $2
           AND NOT EXISTS (SELECT 1 FROM dispersions
                           WHERE company_id = $1 AND fecha_disponibilidad = $2)
         ORDER BY creada_en",
    )
    .bind(company_id)
    .bind(fecha)
    .bind(projected_id(company_id, fecha))
    .fetch_all(db)
    .await
}
