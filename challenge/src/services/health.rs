//! GET /health

use axum::{Json, extract::State};
use serde_json::{Value, json};

use crate::{ApiError, AppState};

pub struct HealthService;

impl HealthService {
    pub async fn health_check(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
        //check the db is healthy
        sqlx::query("SELECT 1")
            .execute(&state.db)
            .await
            .map_err(|_| ApiError::InternalError)?;
        Ok(Json(json!({
            "status": "ok"
        })))
    }
}
