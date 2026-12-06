//! Applies transactions in batches, one writer task per company. A company's
//! transactions queue up while the previous batch commits, and the next batch takes
//! them all (up to MAX_LOTE) in one database transaction: one lock, one upsert of
//! daily_totals, one multi-row insert, one commit. At low load a batch is a single
//! transaction, so nothing waits for a timer. See DESIGN.md §6.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Mutex,
    time::Duration,
};

use rust_decimal::Decimal;
use sqlx::PgPool;
use tokio::sync::{mpsc, oneshot};

use crate::repositories::{
    DailyTotalsRepository, TransactionRepository, lock_company,
    transactions::{Tipo, Transaction},
};

/// Most transactions in one database transaction: ~3 ms fixed + ~0.05 ms per row, so
/// 500 rows is ~28 ms and ~18k t/s for one company. Bigger only adds latency.
const MAX_LOTE: usize = 500;
/// Transactions waiting per company. When full, the request gets 503 and the
/// producer retries: memory can't grow without bound during a spike.
const COLA: usize = 10_000;
/// A writer with nothing to do for this long ends; the next transaction starts a new one.
const OCIOSO: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Resultado {
    Aplicada,
    /// Already stored (producer retry): nothing changes.
    Duplicada,
    /// Refund the balance doesn't cover: not stored.
    Rechazada,
}

pub enum Error {
    /// The company's queue is full: retry later.
    Saturado,
    /// The batch failed (DB error, logged): nothing of it was stored, retry.
    Fallo,
}

struct Pedido {
    t: Transaction,
    resp: oneshot::Sender<Result<Resultado, ()>>,
}

pub struct Escritores {
    db: PgPool,
    colas: Mutex<HashMap<String, mpsc::Sender<Pedido>>>,
}

impl Escritores {
    pub fn new(db: PgPool) -> Self {
        Self {
            db,
            colas: Mutex::default(),
        }
    }

    /// Queues `t` on its company's writer and waits for its batch to commit.
    pub async fn aplicar(self: &std::sync::Arc<Self>, t: Transaction) -> Result<Resultado, Error> {
        let (resp, rx) = oneshot::channel();
        {
            // try_send under the map lock: a writer only leaves the map (also under it)
            // with an empty queue, so nothing is queued on a writer that's ending.
            let mut colas = self.colas.lock().unwrap();
            let cola = colas.entry(t.company_id.clone()).or_insert_with(|| {
                let (tx, rx) = mpsc::channel(COLA);
                tokio::spawn(self.clone().escribir(t.company_id.clone(), rx));
                tx
            });
            cola.try_send(Pedido { t, resp })
                .map_err(|_| Error::Saturado)?;
        }
        rx.await
            .map_err(|_| Error::Fallo)?
            .map_err(|()| Error::Fallo)
    }

    /// The writer of one company: takes whatever is queued, applies it, answers, again.
    async fn escribir(
        self: std::sync::Arc<Self>,
        company_id: String,
        mut rx: mpsc::Receiver<Pedido>,
    ) {
        let mut lote = Vec::with_capacity(MAX_LOTE);
        loop {
            match tokio::time::timeout(OCIOSO, rx.recv_many(&mut lote, MAX_LOTE)).await {
                Ok(0) => return, // channel closed: can't happen while in the map
                Ok(_) => {}
                Err(_) => {
                    let mut colas = self.colas.lock().unwrap();
                    if rx.is_empty() {
                        colas.remove(&company_id);
                        return;
                    }
                    continue;
                }
            }
            let ts: Vec<&Transaction> = lote.iter().map(|p| &p.t).collect();
            let r = aplicar_lote(&self.db, &company_id, &ts).await;
            if let Err(e) = &r {
                eprintln!("batch of {} for {company_id} failed: {e}", lote.len());
            }
            for (i, p) in lote.drain(..).enumerate() {
                let _ = p.resp.send(r.as_ref().map(|v| v[i]).map_err(|_| ()));
            }
        }
    }
}

/// One database transaction for the whole batch, under the company lock. Nothing is
/// stored unless all of it commits.
async fn aplicar_lote(
    db: &PgPool,
    company_id: &str,
    lote: &[&Transaction],
) -> sqlx::Result<Vec<Resultado>> {
    let mut txn = db.begin().await?;
    lock_company(&mut txn, company_id).await?;

    let ids: Vec<&str> = lote.iter().map(|t| t.transaction_id.as_str()).collect();
    let existentes: HashSet<String> = TransactionRepository::existentes(&mut txn, &ids)
        .await?
        .into_iter()
        .collect();
    // Only refunds look at the balance; skip the query for batches without one.
    let saldo = if lote.iter().any(|t| t.tipo == Tipo::Devolucion) {
        DailyTotalsRepository::balance(&mut txn, company_id).await?
    } else {
        Decimal::ZERO
    };
    let resultados = decidir(lote, &existentes, saldo);

    let aplicadas: Vec<&Transaction> = lote
        .iter()
        .zip(&resultados)
        .filter(|(_, r)| **r == Resultado::Aplicada)
        .map(|(t, _)| *t)
        .collect();
    if !aplicadas.is_empty() {
        let mut totales: BTreeMap<_, (Decimal, i64)> = BTreeMap::new();
        for t in &aplicadas {
            let e = totales.entry(t.fecha_disponibilidad).or_default();
            e.0 += t.tipo.signed(t.monto);
            e.1 += 1;
        }
        DailyTotalsRepository::add_lote(&mut txn, company_id, &totales).await?;
        TransactionRepository::insert_lote(&mut txn, company_id, &aplicadas).await?;
    }
    txn.commit().await?;
    Ok(resultados)
}

/// The fate of each transaction of a batch, in order, as if applied one at a time:
/// `saldo` is the balance before the batch and moves with every applied one, so a
/// refund sees the charges queued before it. An id already stored, or applied earlier
/// in the batch, is a duplicate; a rejected refund isn't stored, so a later copy of it
/// in the same batch is evaluated again.
fn decidir(
    lote: &[&Transaction],
    existentes: &HashSet<String>,
    mut saldo: Decimal,
) -> Vec<Resultado> {
    let mut aplicadas: HashSet<&str> = HashSet::new();
    lote.iter()
        .map(|t| {
            let id = t.transaction_id.as_str();
            if existentes.contains(id) || aplicadas.contains(id) {
                return Resultado::Duplicada;
            }
            if t.tipo == Tipo::Devolucion && saldo < t.monto {
                return Resultado::Rechazada;
            }
            saldo += t.tipo.signed(t.monto);
            aplicadas.insert(id);
            Resultado::Aplicada
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use Resultado::*;

    fn t(id: &str, tipo: Tipo, monto: i64) -> Transaction {
        Transaction {
            transaction_id: id.into(),
            company_id: "co".into(),
            tipo,
            monto: Decimal::from(monto),
            fecha_creacion: chrono::DateTime::UNIX_EPOCH.fixed_offset(),
            fecha_disponibilidad: chrono::NaiveDate::MIN,
        }
    }

    fn decide(ts: &[Transaction], existentes: &[&str], saldo: i64) -> Vec<Resultado> {
        let refs: Vec<&Transaction> = ts.iter().collect();
        let ex = existentes.iter().map(|s| s.to_string()).collect();
        decidir(&refs, &ex, Decimal::from(saldo))
    }

    #[test]
    fn refund_sees_charges_earlier_in_the_batch() {
        let ts = [t("a", Tipo::Cargo, 100), t("b", Tipo::Devolucion, 100)];
        assert_eq!(decide(&ts, &[], 0), [Aplicada, Aplicada]);
    }

    #[test]
    fn refund_does_not_see_charges_after_it() {
        let ts = [t("b", Tipo::Devolucion, 100), t("a", Tipo::Cargo, 100)];
        assert_eq!(decide(&ts, &[], 0), [Rechazada, Aplicada]);
    }

    #[test]
    fn two_refunds_cannot_spend_the_same_balance() {
        let ts = [t("a", Tipo::Devolucion, 80), t("b", Tipo::Devolucion, 80)];
        assert_eq!(decide(&ts, &[], 100), [Aplicada, Rechazada]);
    }

    #[test]
    fn chargeback_applies_even_without_balance() {
        let ts = [t("a", Tipo::Contracargo, 50), t("b", Tipo::Devolucion, 1)];
        assert_eq!(decide(&ts, &[], 0), [Aplicada, Rechazada]);
    }

    #[test]
    fn duplicates_stored_or_in_the_same_batch() {
        let ts = [
            t("old", Tipo::Cargo, 5),
            t("a", Tipo::Cargo, 5),
            t("a", Tipo::Cargo, 5),
        ];
        assert_eq!(decide(&ts, &["old"], 0), [Duplicada, Aplicada, Duplicada]);
    }

    #[test]
    fn rejected_refund_retried_in_the_same_batch_is_evaluated_again() {
        let ts = [
            t("r", Tipo::Devolucion, 10),
            t("c", Tipo::Cargo, 10),
            t("r", Tipo::Devolucion, 10),
        ];
        assert_eq!(decide(&ts, &[], 0), [Rechazada, Aplicada, Aplicada]);
    }
}
