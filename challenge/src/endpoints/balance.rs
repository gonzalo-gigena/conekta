//! GET /companies/{company_id}/balance

use axum::{Json, extract::Path};
use serde_json::{Value, json};

use crate::ApiError;

pub async fn company_balance(Path(company_id): Path<String>) -> Result<Json<Value>, ApiError> {
    if company_id != "cmp_123" {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({
        "company_id": "cmp_123",
        "saldo_total": 1250000,
        "saldo_disponible": 800000,
        "saldo_pendiente": 450000,
        "actualizado_al": "2026-12-01T14:32:10.123-06:00",
        "ultima_transaccion_id": "txn_98765"
        } )))
}
