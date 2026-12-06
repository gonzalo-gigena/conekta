//! Sends dispersions: every day at 01:00 (Mexico City) each (company, day) with
//! money not sent yet gets a new row, then a payout. Every minute, payouts without
//! an answer are reconciled. See DECISIONS.md.

use std::{future::Future, time::Duration};

use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
use sqlx::PgPool;

use crate::{
    apis::{Apis, Pago},
    repositories::{DispersionRepository, dispersiones::EnVuelo},
};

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
        Ok(Pago::Ok) => {
            DispersionRepository::resolver(db, &d.company_id, &d.dispersion_id, "pagada", None)
                .await
        }
        Ok(Pago::Error(motivo)) => {
            DispersionRepository::resolver(
                db,
                &d.company_id,
                &d.dispersion_id,
                "fallida",
                Some(&motivo),
            )
            .await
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
