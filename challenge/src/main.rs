mod apis;
mod dispersion_job;
mod escritor;
mod reportes;
mod repositories;
mod services;

use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};

use serde_json::json;

use sqlx::{PgPool, postgres::PgPoolOptions};

use services::{BalanceService, DispersionService, HealthService, TransactionService};

use tokio::net::TcpListener;

enum ApiError {
    NotFound,
    InvalidInput(String),
    /// A company's transaction queue is full: retry later.
    Saturado,
    InternalError,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        let (status, error_message) = match self {
            ApiError::NotFound => (StatusCode::NOT_FOUND, "Data not found".to_string()),
            ApiError::InvalidInput(msg) => (StatusCode::BAD_REQUEST, msg),
            ApiError::Saturado => (
                StatusCode::SERVICE_UNAVAILABLE,
                "Too many pending transactions for this company, retry".to_string(),
            ),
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

impl From<sqlx::Error> for ApiError {
    fn from(err: sqlx::Error) -> Self {
        eprintln!("database error: {err}");
        ApiError::InternalError
    }
}

#[derive(Clone)]
struct AppState {
    db: PgPool, // a pool, cheap to clone
    apis: Arc<apis::Http>,
    reportes: Arc<reportes::Reportes>,
    escritores: Arc<escritor::Escritores>,
}

fn create_app(state: AppState) -> Router {
    //Router::new().route("/health", get(health_check))
    Router::new()
        .route("/health", get(HealthService::health_check))
        .route(
            "/transactions",
            post(TransactionService::create_transaction),
        )
        .route(
            "/companies/{company_id}/balance",
            get(BalanceService::company_balance),
        )
        .route(
            "/companies/{company_id}/dispersions",
            get(DispersionService::company_dispersions_by_date),
        )
        .route("/dispersions/run", post(DispersionService::run))
        .route(
            "/dispersions/{dispersion_id}/reporte",
            get(DispersionService::reporte),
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
    let apis_url = std::env::var("APIS_URL").unwrap_or("http://localhost:4000".to_string());
    let reportes_dir = std::env::var("REPORTES_DIR").unwrap_or("reportes".to_string());

    //connect to database
    let db = PgPoolOptions::new()
        .max_connections(64)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&database_url)
        .await
        .expect("can't connect to database");

    // apply pending migrations/*.sql (embedded in the binary at compile time)
    sqlx::migrate!()
        .run(&db)
        .await
        .expect("failed to run migrations");

    // build our application with a single route
    // sends dispersions at 01:00 and reconciles payouts every minute
    let apis = Arc::new(apis::Http {
        client: reqwest::Client::new(),
        base: apis_url,
    });
    tokio::spawn(dispersion_job::programar(db.clone(), apis.clone()));

    // CSV reports of dispersions, built in the background, 2 at a time
    let reportes = Arc::new(
        reportes::Reportes::new(reportes_dir.into(), 2).expect("can't create the reports folder"),
    );

    // one batching writer per company for POST /transactions
    let escritores = Arc::new(escritor::Escritores::new(db.clone()));

    let app = create_app(AppState {
        db,
        apis,
        reportes,
        escritores,
    });

    // run our app with hyper, listening globally on port 3000
    let listener = TcpListener::bind(server_address)
        .await
        .expect("Could not create tcp listener");
    axum::serve(listener, app)
        .await
        .expect("Error serving application");
}
