//! POST /transactions

use axum::{Json, extract::State, http::StatusCode};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::{
    ApiError, AppState,
    escritor::{Error, Resultado},
    repositories::transactions::Transaction,
};

pub struct TransactionService;

impl TransactionService {
    /// Validates the transaction and hands it to its company's writer, which applies it
    /// in a batch (see escritor.rs). Answers once that batch is committed.
    ///
    /// 201 applied · 200 already recorded (retry) · 422 refund rejected · 400 bad input ·
    /// 503 company queue full, retry · 500 batch failed, retry
    pub async fn create_transaction(
        State(state): State<AppState>,
        Json(t): Json<Transaction>,
    ) -> Result<(StatusCode, Json<Value>), ApiError> {
        if t.monto <= Decimal::ZERO {
            return Err(ApiError::InvalidInput("monto must be positive".into()));
        }
        // NUMERIC(14,2) would round it silently; normalize() so 10.500 is still fine.
        if t.monto.normalize().scale() > 2 {
            return Err(ApiError::InvalidInput(
                "monto must have at most 2 decimals".into(),
            ));
        }
        let id = t.transaction_id.clone();
        let applied = || Json(json!({ "transaction_id": id, "estado": "aplicada" }));

        match state.escritores.aplicar(t).await {
            Ok(Resultado::Aplicada) => Ok((StatusCode::CREATED, applied())),
            Ok(Resultado::Duplicada) => Ok((StatusCode::OK, applied())),
            Ok(Resultado::Rechazada) => Ok((
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({
                    "transaction_id": id,
                    "estado": "rechazada",
                    "motivo": "saldo insuficiente",
                })),
            )),
            Err(Error::Saturado) => Err(ApiError::Saturado),
            Err(Error::Fallo) => Err(ApiError::InternalError),
        }
    }
}
