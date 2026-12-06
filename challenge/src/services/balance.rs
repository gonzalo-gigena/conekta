//! GET /companies/{company_id}/balance

use axum::{
    Json,
    extract::{Path, State},
};
use chrono::{FixedOffset, SecondsFormat, Utc};
use serde_json::{Value, json};

use crate::{ApiError, AppState, repositories::BalanceRepository};

pub struct BalanceService;

impl BalanceService {
    /// Read-only, so no company lock (see balance::get). 404 if the company has no transactions.
    pub async fn company_balance(
        State(state): State<AppState>,
        Path(company_id): Path<String>,
    ) -> Result<Json<Value>, ApiError> {
        // Mexico City is UTC-6 all year since 2022 (no DST). Add chrono-tz if other zones show up.
        let mx = FixedOffset::west_opt(6 * 3600).unwrap();
        let hoy = Utc::now().with_timezone(&mx).date_naive();

        let b = BalanceRepository::get(&state.db, &company_id, hoy)
            .await?
            .ok_or(ApiError::NotFound)?;

        Ok(Json(json!({
            "company_id": company_id,
            "saldo_total": b.saldo_total,
            "saldo_disponible": b.saldo_disponible,
            "saldo_pendiente": b.saldo_pendiente,
            "actualizado_al": b.actualizado_al.with_timezone(&mx).to_rfc3339_opts(SecondsFormat::Millis, false),
            "ultima_transaccion_id": b.ultima_transaccion_id,
        })))
    }
}
