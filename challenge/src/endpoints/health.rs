//! GET /health

use axum::{Json, extract::State};
use serde_json::{Value, json};

use crate::{ApiError, AppState};

pub async fn health_check(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    state.db.ping().await.map_err(|_| ApiError::InternalError)?;
    Ok(Json(json!({
        "status": "ok"
    })))
}
