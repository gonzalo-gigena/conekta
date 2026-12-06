//! Stand-in for the bank accounts API and the payouts API. Each endpoint fails on
//! purpose a share of the time, set by env vars (whole percentages, default 0):
//!
//!   BANK_ACCOUNT_TIMEOUT_PCT, BANK_ACCOUNT_ERROR_PCT, BANK_ACCOUNT_NOT_FOUND_PCT
//!   PAYOUTS_POST_TIMEOUT_PCT, PAYOUTS_POST_ERROR_PCT
//!   PAYOUTS_GET_TIMEOUT_PCT,  PAYOUTS_GET_ERROR_PCT
//!
//! The rest succeed. A timeout holds the request TIMEOUT_SECS (default 30) and then
//! answers 504. An error is a 500. MOCK_APIS_ADDRESS defaults to 0.0.0.0:4000.
//! Reads the same .env as the challenge (searched upward from the working directory).

use std::{
    collections::HashMap,
    hash::{BuildHasher, RandomState},
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};

#[derive(Debug, PartialEq)]
enum Outcome {
    Timeout,
    Error,
    NotFound,
    Success,
}

#[derive(Default)]
struct Odds {
    timeout: u64,
    error: u64,
    not_found: u64,
}

impl Odds {
    fn from_env(endpoint: &str, with_not_found: bool) -> Odds {
        let odds = Odds {
            timeout: pct(&format!("{endpoint}_TIMEOUT_PCT")),
            error: pct(&format!("{endpoint}_ERROR_PCT")),
            not_found: if with_not_found {
                pct(&format!("{endpoint}_NOT_FOUND_PCT"))
            } else {
                0
            },
        };
        assert!(
            odds.timeout + odds.error + odds.not_found <= 100,
            "{endpoint}: percentages add up to more than 100"
        );
        odds
    }

    fn roll(&self) -> Outcome {
        // ponytail: stdlib randomness (fresh SipHash keys per call), add `rand` if a seed is ever needed
        self.pick(RandomState::new().hash_one(()) % 100)
    }

    /// `r` in 0..100.
    fn pick(&self, r: u64) -> Outcome {
        if r < self.timeout {
            Outcome::Timeout
        } else if r < self.timeout + self.error {
            Outcome::Error
        } else if r < self.timeout + self.error + self.not_found {
            Outcome::NotFound
        } else {
            Outcome::Success
        }
    }
}

fn pct(name: &str) -> u64 {
    std::env::var(name)
        .map(|v| {
            v.parse()
                .unwrap_or_else(|_| panic!("{name} must be a whole number 0-100"))
        })
        .unwrap_or(0)
}

#[derive(Default)]
struct App {
    bank: Odds,
    post: Odds,
    get: Odds,
    timeout: Duration,
    /// idempotency_key -> POST /payouts response
    payouts: Mutex<HashMap<String, Value>>,
}

async fn hang(app: &App) -> Response {
    tokio::time::sleep(app.timeout).await;
    StatusCode::GATEWAY_TIMEOUT.into_response()
}

fn error() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({"error": "simulated failure"})),
    )
        .into_response()
}

async fn bank_account(State(app): State<Arc<App>>, Path(company_id): Path<String>) -> Response {
    match app.bank.roll() {
        Outcome::Timeout => hang(&app).await,
        Outcome::Error => error(),
        Outcome::NotFound => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "no bank account"})),
        )
            .into_response(),
        Outcome::Success => Json(json!({
            "company_id": company_id,
            "clabe": "012180001234567891",
            "banco": "BBVA",
            "titular": format!("Comercio {company_id} SA de CV"),
            "actualizada_en": "2026-11-15T10:00:00-06:00",
        }))
        .into_response(),
    }
}

async fn create_payout(State(app): State<Arc<App>>, Json(body): Json<Value>) -> Response {
    let Some(key) = body["idempotency_key"].as_str() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "idempotency_key required"})),
        )
            .into_response();
    };
    let outcome = app.post.roll();
    if outcome == Outcome::Error {
        return error(); // never reached the bank: nothing stored
    }
    // Same key, same payout: never pays twice.
    let payout = app
        .payouts
        .lock()
        .unwrap()
        .entry(key.to_string())
        .or_insert_with(|| json!({"payout_id": format!("po_{key}"), "estado": "ok", "motivo": ""}))
        .clone();
    if outcome == Outcome::Timeout {
        return hang(&app).await; // paid, but the answer is lost: GET /payouts/{key} finds it
    }
    Json(payout).into_response()
}

async fn get_payout(State(app): State<Arc<App>>, Path(key): Path<String>) -> Response {
    match app.get.roll() {
        Outcome::Timeout => hang(&app).await,
        Outcome::Error => error(),
        _ => {
            let estado = app
                .payouts
                .lock()
                .unwrap()
                .get(&key)
                .map(|p| p["estado"].clone());
            Json(json!({"estado": estado.unwrap_or("no_encontrado".into())})).into_response()
        }
    }
}

fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/companies/{company_id}/bank-account", get(bank_account))
        .route("/payouts", post(create_payout))
        .route("/payouts/{idempotency_key}", get(get_payout))
        .with_state(app)
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    let app = Arc::new(App {
        bank: Odds::from_env("BANK_ACCOUNT", true),
        post: Odds::from_env("PAYOUTS_POST", false),
        get: Odds::from_env("PAYOUTS_GET", false),
        timeout: Duration::from_secs(
            std::env::var("TIMEOUT_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(30),
        ),
        payouts: Mutex::default(),
    });
    let address = std::env::var("MOCK_APIS_ADDRESS").unwrap_or("0.0.0.0:4000".into());
    let listener = tokio::net::TcpListener::bind(&address).await.unwrap();
    println!("mock apis listening on {address}");
    axum::serve(listener, router(app)).await.unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pick_splits_by_percentages() {
        let odds = Odds {
            timeout: 10,
            error: 20,
            not_found: 5,
        };
        assert_eq!(odds.pick(0), Outcome::Timeout);
        assert_eq!(odds.pick(9), Outcome::Timeout);
        assert_eq!(odds.pick(10), Outcome::Error);
        assert_eq!(odds.pick(29), Outcome::Error);
        assert_eq!(odds.pick(30), Outcome::NotFound);
        assert_eq!(odds.pick(35), Outcome::Success);
        assert_eq!(Odds::default().pick(0), Outcome::Success);
    }

    #[tokio::test]
    async fn same_key_pays_once_even_after_a_timeout() {
        let app = Arc::new(App {
            post: Odds {
                timeout: 100,
                ..Odds::default()
            },
            ..App::default()
        });
        let body = || Json(json!({"idempotency_key": "dsp_1", "monto": 8000.00}));
        assert_eq!(
            create_payout(State(app.clone()), body()).await.status(),
            StatusCode::GATEWAY_TIMEOUT
        );
        assert_eq!(
            create_payout(State(app.clone()), body()).await.status(),
            StatusCode::GATEWAY_TIMEOUT
        );
        assert_eq!(app.payouts.lock().unwrap().len(), 1);
        let r = get_payout(State(app.clone()), Path("dsp_1".into())).await;
        let bytes = axum::body::to_bytes(r.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["estado"],
            "ok"
        );
    }
}
