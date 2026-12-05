mod endpoints;
mod entities;
mod migration;

use std::time::Duration;

use axum::{
    Json, Router,
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};

use serde_json::json;

use sea_orm::{ConnectOptions, Database, DatabaseConnection, DbErr};

use endpoints::{balance, dispersions, health, transactions};

use sea_orm_migration::MigratorTrait;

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

impl From<DbErr> for ApiError {
    fn from(err: DbErr) -> Self {
        eprintln!("database error: {err}");
        ApiError::InternalError
    }
}

#[derive(Clone)]
struct AppState {
    db: DatabaseConnection, // a pool, cheap to clone
}

fn create_app(state: AppState) -> Router {
    //Router::new().route("/health", get(health_check))
    Router::new()
        .route("/health", get(health::health_check))
        .route("/transactions", post(transactions::create_transaction))
        .route(
            "/companies/{company_id}/balance",
            get(balance::company_balance),
        )
        .route(
            "/companies/{company_id}/dispersions",
            get(dispersions::company_dispersions_by_date),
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

    // apply pending migrations (creates the transactions table)
    migration::Migrator::up(&db, None)
        .await
        .expect("failed to run migrations");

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
