//! POST /transactions

use axum::{Json, extract::State, http::StatusCode};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::PgConnection;

use crate::{
    ApiError, AppState,
    entities::{
        daily_totals,
        transactions::{self, Tipo, Transaction},
    },
};

/// Records a transaction and adds it to the company's daily total.
/// Both are saved together or not at all (one database transaction).
///
/// 201 applied · 200 already recorded (retry) · 422 refund rejected · 400 bad input
pub async fn create_transaction(
    State(state): State<AppState>,
    Json(t): Json<Transaction>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if t.monto <= Decimal::ZERO {
        return Err(ApiError::InvalidInput("monto must be positive".into()));
    }
    let applied = Json(json!({ "transaction_id": t.transaction_id, "estado": "aplicada" }));

    // Dropping `txn` without commit() rolls back, so every early return below saves nothing.
    let mut txn = state.db.begin().await?;
    lock_company(&mut txn, &t.company_id).await?;

    // Producer retry: same answer as the first time, not counted twice.
    if transactions::exists(&mut txn, &t.transaction_id).await? {
        return Ok((StatusCode::OK, applied));
    }

    // A refund only goes through if the balance covers it.
    if t.tipo == Tipo::Devolucion && daily_totals::balance(&mut txn, &t.company_id).await? < t.monto
    {
        let rejected = json!({
            "transaction_id": t.transaction_id,
            "estado": "rechazada",
            "motivo": "saldo insuficiente",
        });
        return Ok((StatusCode::UNPROCESSABLE_ENTITY, Json(rejected)));
    }

    daily_totals::add(
        &mut txn,
        &t.company_id,
        t.fecha_disponibilidad,
        t.tipo.signed(t.monto),
    )
    .await?;
    transactions::insert(&mut txn, &t).await?;
    txn.commit().await?;

    Ok((StatusCode::CREATED, applied))
}

/// Makes requests for the same company wait for each other until their database
/// transaction ends: keeps them in order and stops two refunds spending the same
/// balance. Other companies aren't blocked.
async fn lock_company(conn: &mut PgConnection, company_id: &str) -> sqlx::Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(company_id)
        .execute(conn)
        .await?;
    Ok(())
}
