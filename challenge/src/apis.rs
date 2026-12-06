//! The internal bank accounts API and the external payouts API, over HTTP.

use std::future::Future;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::json;

/// What the payouts API says about one idempotency key.
#[derive(Debug, Clone, PartialEq)]
pub enum Pago {
    Ok,
    Error(String),
    EnProceso,
    NoEncontrado,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CuentaBancaria {
    pub clabe: String,
    pub banco: String,
    pub titular: String,
}

/// The internal bank accounts API and the external payouts API. `Err` means no
/// usable answer (timeout, 5xx, down): the sender asks again later.
pub trait Apis: Send + Sync + 'static {
    /// GET /companies/{id}/bank-account. Ok(None) is a 404: no account registered.
    fn cuenta_bancaria(
        &self,
        company_id: &str,
    ) -> impl Future<Output = Result<Option<CuentaBancaria>, String>> + Send;
    /// POST /payouts: Pago::Ok or Pago::Error.
    fn crear_payout(
        &self,
        idempotency_key: &str,
        company_id: &str,
        monto: Decimal,
        cuenta: &CuentaBancaria,
    ) -> impl Future<Output = Result<Pago, String>> + Send;
    /// GET /payouts/{idempotency_key}
    fn consultar_payout(
        &self,
        idempotency_key: &str,
    ) -> impl Future<Output = Result<Pago, String>> + Send;
}

/// Both APIs over HTTP, under one base URL (APIS_URL: the mock-apis server for now).
// ponytail: one base URL for both; split it when they live on different hosts.
pub struct Http {
    pub client: reqwest::Client,
    pub base: String,
}

/// Body of POST /payouts and GET /payouts/{key}.
#[derive(Deserialize)]
struct Respuesta {
    estado: String,
    #[serde(default)]
    motivo: String,
}

impl Respuesta {
    fn pago(self) -> Result<Pago, String> {
        match self.estado.as_str() {
            "ok" => Ok(Pago::Ok),
            "error" => Ok(Pago::Error(self.motivo)),
            "en_proceso" => Ok(Pago::EnProceso),
            "no_encontrado" => Ok(Pago::NoEncontrado),
            otro => Err(format!("estado desconocido: {otro}")),
        }
    }
}

/// Any transport failure or non-2xx counts as no answer.
async fn leer<T: serde::de::DeserializeOwned>(
    r: Result<reqwest::Response, reqwest::Error>,
) -> Result<T, String> {
    let r = r
        .and_then(|r| r.error_for_status())
        .map_err(|e| e.to_string())?;
    r.json().await.map_err(|e| e.to_string())
}

impl Apis for Http {
    async fn cuenta_bancaria(&self, company_id: &str) -> Result<Option<CuentaBancaria>, String> {
        let url = format!("{}/companies/{company_id}/bank-account", self.base);
        let r = self.client.get(url).send().await;
        if matches!(&r, Ok(r) if r.status() == reqwest::StatusCode::NOT_FOUND) {
            return Ok(None);
        }
        leer(r).await.map(Some)
    }

    async fn crear_payout(
        &self,
        idempotency_key: &str,
        company_id: &str,
        monto: Decimal,
        cuenta: &CuentaBancaria,
    ) -> Result<Pago, String> {
        let body = json!({
            "idempotency_key": idempotency_key,
            "company_id": company_id,
            "monto": monto,
            "moneda": "MXN",
            "cuenta_bancaria": cuenta,
        });
        let r = self
            .client
            .post(format!("{}/payouts", self.base))
            .json(&body)
            .send()
            .await;
        leer::<Respuesta>(r).await?.pago()
    }

    async fn consultar_payout(&self, idempotency_key: &str) -> Result<Pago, String> {
        let r = self
            .client
            .get(format!("{}/payouts/{idempotency_key}", self.base))
            .send()
            .await;
        leer::<Respuesta>(r).await?.pago()
    }
}
