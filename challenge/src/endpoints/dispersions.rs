//! GET /companies/{company_id}/dispersions?fecha=YYYY-MM-DD

use axum::{
    Json,
    extract::{Path, Query},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::ApiError;

#[derive(Deserialize)]
pub struct SearchParams {
    fecha: String,
}
pub async fn company_dispersions_by_date(
    Path(company_id): Path<String>,
    Query(params): Query<SearchParams>,
) -> Result<Json<Value>, ApiError> {
    if params.fecha != "2026-12-02" || company_id != "cmp_123" {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({
    "company_id": "cmp_123",
    "fecha": "2026-12-02",
        "dispersiones": [
            {
                "dispersion_id": "dsp_555",
                "monto": 8000.00,
                "estado": "proyectada",
                "transacciones": 1532,
                "creada_en": "2026-12-01T00:00:00-06:00",
                "enviada_en": null,
                "resuelta_en": null,
                "intentos": 0,
                "ultimo_error": null
            }
        ]
    })))
}
