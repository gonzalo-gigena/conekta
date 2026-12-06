//! GET /companies/{company_id}/dispersions?fecha=YYYY-MM-DD and POST /dispersions/run

use axum::{
    Json,
    extract::{Path, Query, State},
};
use chrono::{DateTime, FixedOffset, NaiveDate, SecondsFormat, Utc};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{ApiError, AppState, dispersion_job, repositories::DispersionRepository};

#[derive(Deserialize)]
pub struct SearchParams {
    fecha: String,
}

pub struct DispersionService;

impl DispersionService {
    /// Read-only, no company lock. 200 with an empty list if the company has
    /// nothing for that date (a list endpoint, unlike balance's 404).
    pub async fn company_dispersions_by_date(
        State(state): State<AppState>,
        Path(company_id): Path<String>,
        Query(params): Query<SearchParams>,
    ) -> Result<Json<Value>, ApiError> {
        let fecha = NaiveDate::parse_from_str(&params.fecha, "%Y-%m-%d")
            .map_err(|_| ApiError::InvalidInput("fecha must be YYYY-MM-DD".to_string()))?;

        // Mexico City is UTC-6 all year since 2022, same as balance.
        let mx = FixedOffset::west_opt(6 * 3600).unwrap();
        let fmt = |t: DateTime<Utc>| {
            t.with_timezone(&mx)
                .to_rfc3339_opts(SecondsFormat::Secs, false)
        };

        let dispersiones: Vec<Value> =
            DispersionRepository::by_company_and_date(&state.db, &company_id, fecha)
                .await?
                .into_iter()
                .map(|d| {
                    json!({
                        "dispersion_id": d.dispersion_id,
                        "monto": d.monto,
                        "estado": d.estado,
                        "transacciones": d.transacciones,
                        "creada_en": fmt(d.creada_en),
                        "enviada_en": d.enviada_en.map(fmt),
                        "resuelta_en": d.resuelta_en.map(fmt),
                        "intentos": d.intentos,
                        "ultimo_error": d.ultimo_error,
                        "reintento_de": d.reintento_de,
                    })
                })
                .collect();

        Ok(Json(json!({
            "company_id": company_id,
            "fecha": params.fecha,
            "dispersiones": dispersiones,
        })))
    }

    /// Runs the 01:00 job now, for every day up to today: reconciles in-flight payouts
    /// and sends what's pending. For demos and ops; the scheduler does this on its own.
    pub async fn run(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
        let hoy = dispersion_job::ahora_mx().date_naive();
        let creadas = dispersion_job::correr(&state.db, &*state.apis, hoy, true).await?;
        Ok(Json(json!({ "creadas": creadas })))
    }
}
