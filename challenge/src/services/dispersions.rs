//! GET /companies/{company_id}/dispersions?fecha=YYYY-MM-DD and POST /dispersions/run

use axum::{
    Json,
    body::Body,
    extract::{Path, Query, State},
    http::{
        StatusCode,
        header::{CONTENT_DISPOSITION, CONTENT_TYPE, RETRY_AFTER},
    },
    response::{IntoResponse, Response},
};
use chrono::{DateTime, FixedOffset, NaiveDate, SecondsFormat, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::io::ReaderStream;

use crate::{
    ApiError, AppState, dispersion_job, reportes::Estado, repositories::DispersionRepository,
};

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

    /// GET /dispersions/{dispersion_id}/reporte: the dispersion's transactions as a
    /// gzip-compressed CSV. Built in the background on the first request; poll until 200.
    ///
    /// 200 the file · 202 being built, ask again (Retry-After) · 404 no such sent
    /// dispersion · 500 the build failed (logged), the next request starts it again
    pub async fn reporte(
        State(state): State<AppState>,
        Path(id): Path<String>,
    ) -> Result<Response, ApiError> {
        match state.reportes.pedir(&state.db, &id).await? {
            None => Err(ApiError::NotFound),
            Some(Estado::Fallo) => Err(ApiError::InternalError),
            Some(Estado::EnCurso) => Ok((
                StatusCode::ACCEPTED,
                [(RETRY_AFTER, "5")],
                Json(json!({ "dispersion_id": id, "estado": "en_curso" })),
            )
                .into_response()),
            Some(Estado::Listo(ruta)) => {
                let file = tokio::fs::File::open(ruta).await.map_err(|e| {
                    eprintln!("report {id}: {e}");
                    ApiError::InternalError
                })?;
                // the id is producer data: keep the download name to safe characters
                let nombre: String = id
                    .chars()
                    .map(|c| {
                        if c.is_ascii_alphanumeric() || c == '-' {
                            c
                        } else {
                            '_'
                        }
                    })
                    .collect();
                Ok((
                    [
                        (CONTENT_TYPE, "application/gzip".to_string()),
                        (
                            CONTENT_DISPOSITION,
                            format!("attachment; filename=\"{nombre}.csv.gz\""),
                        ),
                    ],
                    Body::from_stream(ReaderStream::new(file)),
                )
                    .into_response())
            }
        }
    }

    /// Runs the 01:00 job now, for every day up to today: reconciles in-flight payouts
    /// and sends what's pending. For demos and ops; the scheduler does this on its own.
    pub async fn run(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
        let hoy = dispersion_job::ahora_mx().date_naive();
        let creadas = dispersion_job::correr(&state.db, &*state.apis, hoy, true).await?;
        Ok(Json(json!({ "creadas": creadas })))
    }
}
