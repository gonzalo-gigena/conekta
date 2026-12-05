use std::time::Duration;

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::get,
};

use serde::Deserialize;
use serde_json::{Value, json};

use sea_orm::{ConnectOptions, Database, DatabaseConnection};

use tokio::net::TcpListener;

enum ApiError {
    NotFound,
    InvalidInput(String),
    InternalError,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        let (status, error_message) = match self {
            ApiError::NotFound => (StatusCode::NOT_FOUND, "Data not found".to_string()),
            ApiError::InvalidInput(msg) => (StatusCode::BAD_REQUEST, msg),
            ApiError::InternalError => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal server error".to_string(),
            ),
        };

        let body = Json(json!({
            "error": error_message
        }));
        (status, body).into_response()
    }
}

#[derive(Clone)]
struct AppState {
    db: DatabaseConnection, // a pool, cheap to clone
}

async fn health_check(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    state.db.ping().await.map_err(|_| ApiError::InternalError)?;
    Ok(Json(json!({
        "status": "ok"
    })))
}

async fn company_balance(Path(company_id): Path<String>) -> Result<Json<Value>, ApiError> {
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

#[derive(Deserialize)]
struct SearchParams {
    fecha: String,
}
async fn company_dispersions_by_date(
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

fn create_app(state: AppState) -> Router {
    //Router::new().route("/health", get(health_check))
    Router::new()
        .route("/health", get(health_check))
        .route("/companies/{company_id}/balance", get(company_balance))
        .route(
            "/companies/{company_id}/dispersions",
            get(company_dispersions_by_date),
        )
        .with_state(state)
}

#[tokio::main]
async fn main() {
    //load env variables
    dotenvy::dotenv().ok(); // .env optional, compose injects env vars

    // set env variables
    let server_address = std::env::var("SERVER_ADDRESS").unwrap_or("0.0.0.0:3000".to_string());
    let database_url = std::env::var("DATABASE_URL").expect("DATABASE_URL not fount the env file");

    //connect to database
    let mut db_options = ConnectOptions::new(database_url);
    db_options
        .max_connections(64)
        .acquire_timeout(Duration::from_secs(5));
    let db = Database::connect(db_options)
        .await
        .expect("can't connect to database");

    // build our application with a single route
    let app = create_app(AppState { db });

    // run our app with hyper, listening globally on port 3000
    let listener = TcpListener::bind(server_address)
        .await
        .expect("Could not create tcp listener");
    axum::serve(listener, app)
        .await
        .expect("Error serving application");
}
