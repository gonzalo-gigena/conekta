//! Sends dispersions: every day at 01:00 (Mexico City) each (company, day) with
//! money not sent yet gets a new row, then a payout. Every minute, payouts without
//! an answer are reconciled. See DECISIONS.md.

use std::{collections::VecDeque, future::Future, sync::Mutex, time::Duration};

use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::PgPool;

use crate::repositories::{DispersionRepository, dispersiones::EnVuelo};

/// What the payouts API says about one idempotency key.
#[derive(Debug, Clone, PartialEq)]
pub enum Pago {
    Ok,
    Error(String),
    #[allow(dead_code)] // only the real payouts API answers this
    EnProceso,
    NoEncontrado,
}

#[derive(Debug, Clone, Serialize)]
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

/// Stand-in for both APIs (the challenge leaves them out of scope). Answers come
/// from the queues when there are any, otherwise everything is paid.
// ponytail: no HTTP client yet; add one (reqwest) implementing Apis when the real URLs exist.
#[derive(Default)]
pub struct Fake {
    pub posts: Mutex<VecDeque<Result<Pago, String>>>,
    pub consultas: Mutex<VecDeque<Result<Pago, String>>>,
    /// Idempotency keys POSTed, in order.
    pub llamadas: Mutex<Vec<String>>,
}

impl Apis for Fake {
    async fn cuenta_bancaria(&self, company_id: &str) -> Result<Option<CuentaBancaria>, String> {
        Ok(Some(CuentaBancaria {
            clabe: "012180001234567891".into(),
            banco: "BBVA".into(),
            titular: company_id.into(),
        }))
    }

    async fn crear_payout(
        &self,
        idempotency_key: &str,
        _company_id: &str,
        _monto: Decimal,
        _cuenta: &CuentaBancaria,
    ) -> Result<Pago, String> {
        self.llamadas.lock().unwrap().push(idempotency_key.into());
        self.posts.lock().unwrap().pop_front().unwrap_or(Ok(Pago::Ok))
    }

    async fn consultar_payout(&self, idempotency_key: &str) -> Result<Pago, String> {
        if let Some(r) = self.consultas.lock().unwrap().pop_front() {
            return r;
        }
        let posteado = self.llamadas.lock().unwrap().iter().any(|k| k == idempotency_key);
        Ok(if posteado { Pago::Ok } else { Pago::NoEncontrado })
    }
}

/// Mexico City is UTC-6 all year since 2022, same as balance.
pub fn ahora_mx() -> DateTime<FixedOffset> {
    Utc::now().with_timezone(&FixedOffset::west_opt(6 * 3600).unwrap())
}

/// Runs forever: reconciles every minute, and the first tick on or after 01:00 of
/// each day (or right after startup, catching up a missed run) also creates that
/// day's dispersions.
pub async fn programar<A: Apis>(db: PgPool, apis: std::sync::Arc<A>) {
    let mut ultimo_envio: Option<NaiveDate> = None;
    loop {
        // Before 01:00 this is yesterday, so today's dispersions wait for 01:00.
        let hasta = (ahora_mx() - chrono::Duration::hours(1)).date_naive();
        let crear = ultimo_envio != Some(hasta);
        match correr(&db, &*apis, hasta, crear).await {
            Ok(_) if crear => ultimo_envio = Some(hasta),
            Ok(_) => {}
            Err(e) => eprintln!("dispersions run failed: {e}"),
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

/// Reconciles in-flight payouts, then (if `crear`) creates and sends a dispersion
/// for every day up to `hasta` with money not sent yet. Returns how many it created.
/// Safe to run from several places at once: creation is under the company lock and
/// payouts are idempotent by dispersion_id.
// ponytail: one payout at a time; send them concurrently if 01:00 takes too long.
pub async fn correr<A: Apis>(
    db: &PgPool,
    apis: &A,
    hasta: NaiveDate,
    crear: bool,
) -> sqlx::Result<usize> {
    for d in DispersionRepository::en_vuelo(db).await? {
        procesar(db, apis, &d).await?;
    }
    let mut creadas = 0;
    if crear {
        for (company_id, fecha) in DispersionRepository::pendientes(db, hasta).await? {
            if let Some(d) = DispersionRepository::reservar(db, &company_id, fecha).await? {
                creadas += 1;
                procesar(db, apis, &d).await?;
            }
        }
    }
    Ok(creadas)
}

/// One round for an in-flight dispersion: pay it, or record why not.
async fn procesar<A: Apis>(db: &PgPool, apis: &A, d: &EnVuelo) -> sqlx::Result<()> {
    match intentar(apis, d).await {
        Ok(Pago::Ok) => DispersionRepository::resolver(db, &d.dispersion_id, "pagada", None).await,
        Ok(Pago::Error(motivo)) => {
            DispersionRepository::resolver(db, &d.dispersion_id, "fallida", Some(&motivo)).await
        }
        Ok(otro) => {
            let motivo = format!("payout {otro:?}");
            DispersionRepository::reintentar_despues(db, &d.dispersion_id, &motivo).await
        }
        Err(e) => DispersionRepository::reintentar_despues(db, &d.dispersion_id, &e).await,
    }
}

async fn intentar<A: Apis>(apis: &A, d: &EnVuelo) -> Result<Pago, String> {
    // A previous round may have reached the payouts API: ask before posting again.
    if d.intentos > 0 {
        match a_tiempo(apis.consultar_payout(&d.dispersion_id)).await? {
            Pago::NoEncontrado => {} // never got there: post below
            Pago::Error(_) => return Ok(Pago::Error("payout rechazado".into())),
            otro => return Ok(otro),
        }
    }
    let Some(cuenta) = a_tiempo(apis.cuenta_bancaria(&d.company_id)).await? else {
        return Ok(Pago::Error("company sin cuenta bancaria".into()));
    };
    a_tiempo(apis.crear_payout(&d.dispersion_id, &d.company_id, d.monto, &cuenta)).await
}

/// Both APIs can hang: no answer in 10 s counts as no answer.
async fn a_tiempo<T>(f: impl Future<Output = Result<T, String>>) -> Result<T, String> {
    tokio::time::timeout(Duration::from_secs(10), f)
        .await
        .map_err(|_| "timeout".to_string())?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repositories::{DailyTotalsRepository, dispersiones};

    const C: &str = "cmp_1";

    fn dia() -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 12, 5).unwrap()
    }

    async fn cargo(db: &PgPool, monto: i64) {
        let mut conn = db.acquire().await.unwrap();
        DailyTotalsRepository::add(&mut conn, C, dia(), Decimal::from(monto)).await.unwrap();
    }

    async fn saldo(db: &PgPool) -> Decimal {
        let mut conn = db.acquire().await.unwrap();
        DailyTotalsRepository::balance(&mut conn, C).await.unwrap()
    }

    /// (dispersion_id, estado, monto, reintento_de), oldest first.
    async fn filas(db: &PgPool) -> Vec<(String, String, Decimal, Option<String>)> {
        sqlx::query_as(
            "SELECT dispersion_id, estado, monto, reintento_de FROM dispersions ORDER BY creada_en",
        )
        .fetch_all(db)
        .await
        .unwrap()
    }

    fn fila(id: &str, estado: &str, monto: i64, de: Option<&str>) -> (String, String, Decimal, Option<String>) {
        (id.into(), estado.into(), Decimal::from(monto), de.map(Into::into))
    }

    #[sqlx::test]
    async fn paga_y_descuenta_del_saldo(db: PgPool) {
        cargo(&db, 100).await;
        let apis = Fake::default();
        assert_eq!(correr(&db, &apis, dia(), true).await.unwrap(), 1);
        assert_eq!(filas(&db).await, vec![fila("dsp_cmp_1_20261205", "pagada", 100, None)]);
        assert_eq!(saldo(&db).await, Decimal::ZERO);
        // nothing left: a second run creates nothing
        assert_eq!(correr(&db, &apis, dia(), true).await.unwrap(), 0);
    }

    #[sqlx::test]
    async fn no_envia_dias_futuros(db: PgPool) {
        cargo(&db, 100).await;
        let ayer = dia().pred_opt().unwrap();
        assert_eq!(correr(&db, &Fake::default(), ayer, true).await.unwrap(), 0);
    }

    #[sqlx::test]
    async fn error_devuelve_el_dinero_y_el_reintento_es_otra_fila(db: PgPool) {
        cargo(&db, 100).await;
        let apis = Fake::default();
        apis.posts.lock().unwrap().push_back(Ok(Pago::Error("clabe inválida".into())));

        correr(&db, &apis, dia(), true).await.unwrap();
        assert_eq!(filas(&db).await, vec![fila("dsp_cmp_1_20261205", "fallida", 100, None)]);
        assert_eq!(saldo(&db).await, Decimal::from(100));

        correr(&db, &apis, dia(), true).await.unwrap();
        assert_eq!(
            filas(&db).await,
            vec![
                fila("dsp_cmp_1_20261205", "fallida", 100, None),
                fila("dsp_cmp_1_20261205_2", "pagada", 100, Some("dsp_cmp_1_20261205")),
            ]
        );
        assert_eq!(*apis.llamadas.lock().unwrap(), ["dsp_cmp_1_20261205", "dsp_cmp_1_20261205_2"]);
    }

    #[sqlx::test]
    async fn timeout_se_reconcilia_sin_pagar_dos_veces(db: PgPool) {
        cargo(&db, 100).await;
        let apis = Fake::default();
        apis.posts.lock().unwrap().push_back(Err("timeout".into()));

        correr(&db, &apis, dia(), true).await.unwrap();
        assert_eq!(filas(&db).await, vec![fila("dsp_cmp_1_20261205", "enviada", 100, None)]);
        assert_eq!(saldo(&db).await, Decimal::ZERO); // reserved while unresolved

        // still processing: keep waiting
        apis.consultas.lock().unwrap().push_back(Ok(Pago::EnProceso));
        correr(&db, &apis, dia(), false).await.unwrap();
        assert_eq!(filas(&db).await, vec![fila("dsp_cmp_1_20261205", "enviada", 100, None)]);

        // the payout did go through: the reconciler finds it instead of posting again
        apis.consultas.lock().unwrap().push_back(Ok(Pago::Ok));
        correr(&db, &apis, dia(), false).await.unwrap();
        assert_eq!(filas(&db).await, vec![fila("dsp_cmp_1_20261205", "pagada", 100, None)]);
        assert_eq!(apis.llamadas.lock().unwrap().len(), 1);
    }

    #[sqlx::test]
    async fn transaccion_tardia_es_otra_dispersion_no_un_reintento(db: PgPool) {
        cargo(&db, 100).await;
        let apis = Fake::default();
        correr(&db, &apis, dia(), true).await.unwrap();
        cargo(&db, 30).await;

        let listado = DispersionRepository::by_company_and_date(&db, C, dia()).await.unwrap();
        let proyectada = listado.last().unwrap();
        assert_eq!((proyectada.dispersion_id.as_str(), proyectada.estado.as_str()), ("dsp_cmp_1_20261205_2", "proyectada"));
        assert_eq!((proyectada.monto, proyectada.transacciones), (Decimal::from(30), 1));

        correr(&db, &apis, dia(), true).await.unwrap();
        assert_eq!(
            filas(&db).await,
            vec![
                fila("dsp_cmp_1_20261205", "pagada", 100, None),
                fila("dsp_cmp_1_20261205_2", "pagada", 30, None),
            ]
        );
    }

    #[sqlx::test]
    async fn deja_de_reintentar_tras_max_fallidas(db: PgPool) {
        cargo(&db, 100).await;
        let apis = Fake::default();
        for _ in 0..dispersiones::MAX_FALLIDAS + 1 {
            apis.posts.lock().unwrap().push_back(Ok(Pago::Error("x".into())));
            correr(&db, &apis, dia(), true).await.unwrap();
        }
        assert_eq!(filas(&db).await.len() as i64, dispersiones::MAX_FALLIDAS);
        assert_eq!(saldo(&db).await, Decimal::from(100));
    }
}
