//! POST /transactions

use axum::{Json, extract::State, http::StatusCode};
use sea_orm::{
    ActiveModelTrait, ConnectionTrait, DatabaseTransaction, DbErr, IntoActiveModel,
    TransactionTrait,
    prelude::Decimal,
    sea_query::{self, Func},
};
use serde_json::{Value, json};

use crate::{
    ApiError, AppState,
    entities::{
        daily_totals,
        transactions::{self, Tipo},
    },
};

/// Records a transaction and adds it to the company's daily total.
/// Both are saved together or not at all (one database transaction).
///
/// 201 applied · 200 already recorded (retry) · 422 refund rejected · 400 bad input
pub async fn create_transaction(
    State(state): State<AppState>,
    Json(t): Json<transactions::Model>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if t.monto <= Decimal::ZERO {
        return Err(ApiError::InvalidInput("monto must be positive".into()));
    }
    let applied = Json(json!({ "transaction_id": t.transaction_id, "estado": "aplicada" }));

    let txn = state.db.begin().await?;
    lock_company(&txn, &t.company_id).await?;

    // Producer retry: same answer as the first time, not counted twice.
    if transactions::exists(&txn, &t.transaction_id).await? {
        return Ok((StatusCode::OK, applied));
    }

    // A refund only goes through if the balance covers it.
    if t.tipo == Tipo::Devolucion && daily_totals::balance(&txn, &t.company_id).await? < t.monto {
        let rejected = json!({
            "transaction_id": t.transaction_id,
            "estado": "rechazada",
            "motivo": "saldo insuficiente",
        });
        return Ok((StatusCode::UNPROCESSABLE_ENTITY, Json(rejected)));
    }

    daily_totals::add(
        &txn,
        &t.company_id,
        t.fecha_disponibilidad,
        t.tipo.signed(t.monto),
    )
    .await?;
    t.into_active_model().insert(&txn).await?;
    txn.commit().await?; // returning before this saves nothing

    Ok((StatusCode::CREATED, applied))
}

/// Makes requests for the same company wait for each other until their database
/// transaction ends: keeps them in order and stops two refunds spending the same
/// balance. Other companies aren't blocked. Same as:
/// `SELECT pg_advisory_xact_lock(hashtext(company_id))` (Postgres-only, no ORM method).
async fn lock_company(txn: &DatabaseTransaction, company_id: &str) -> Result<(), DbErr> {
    let lock = Func::cust("pg_advisory_xact_lock").arg(Func::cust("hashtext").arg(company_id));
    txn.execute(sea_query::Query::select().expr(lock)).await?;
    Ok(())
}
