//! CSV report of a sent dispersion: its transactions, gzip-compressed, built in the
//! background in pages and kept on disk, one file per dispersion. A sent dispersion's
//! transactions never change, so a file once built is served as is forever.
//! See DECISIONS.md.

use std::{
    borrow::Cow,
    collections::HashMap,
    error::Error,
    fs::File,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use chrono::{FixedOffset, SecondsFormat};
use flate2::{Compression, write::GzEncoder};
use rust_decimal::Decimal;
use sqlx::PgPool;
use tokio::{runtime::Handle, sync::Semaphore};

use crate::repositories::{DispersionRepository, TransactionRepository, dispersiones::Alcance};

/// Rows per query: each is a short index-range read, so no query holds the DB for long.
const PAGINA: i64 = 10_000;

pub enum Estado {
    Listo(PathBuf),
    EnCurso,
    /// The last build failed (logged); the next request starts a new one.
    Fallo,
}

pub struct Reportes {
    dir: PathBuf,
    /// Builds not finished yet, so a report is built once however often it's asked for.
    /// true: building · false: failed, not retried yet.
    // ponytail: in memory, per process; with several server instances two could build the
    // same file (harmless, same bytes, atomic rename). Move to a DB row if it matters.
    trabajos: Mutex<HashMap<String, bool>>,
    /// Builds running at once: compression is CPU, and each page is a DB query.
    cupo: Semaphore,
}

impl Reportes {
    pub fn new(dir: PathBuf, simultaneos: usize) -> std::io::Result<Self> {
        std::fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            trabajos: Mutex::default(),
            cupo: Semaphore::new(simultaneos),
        })
    }

    /// The report's file. Hex because a dispersion id embeds the company_id, which comes
    /// from the producer and could hold `/` or `..`.
    fn ruta(&self, dispersion_id: &str) -> PathBuf {
        let hex: String = dispersion_id.bytes().map(|b| format!("{b:02x}")).collect();
        self.dir.join(format!("{hex}.csv.gz"))
    }

    /// The report if it's on disk; otherwise starts building it (unless already
    /// building) and says so. None if the dispersion doesn't exist or wasn't sent.
    pub async fn pedir(self: &Arc<Self>, db: &PgPool, id: &str) -> sqlx::Result<Option<Estado>> {
        let ruta = self.ruta(id);
        if tokio::fs::try_exists(&ruta).await.unwrap_or(false) {
            return Ok(Some(Estado::Listo(ruta)));
        }
        {
            let mut trabajos = self.trabajos.lock().unwrap();
            match trabajos.get(id) {
                Some(true) => return Ok(Some(Estado::EnCurso)),
                Some(false) => {
                    trabajos.remove(id); // reported once; the next request builds again
                    return Ok(Some(Estado::Fallo));
                }
                None => {}
            }
        }
        let Some(alcance) = DispersionRepository::alcance(db, id).await? else {
            return Ok(None);
        };
        {
            let mut trabajos = self.trabajos.lock().unwrap();
            if trabajos.contains_key(id) {
                return Ok(Some(Estado::EnCurso)); // another request started it meanwhile
            }
            trabajos.insert(id.to_string(), true);
        }
        let (this, db, id) = (self.clone(), db.clone(), id.to_string());
        tokio::spawn(async move {
            let _permiso = this.cupo.acquire().await;
            let r = {
                let (this, id) = (this.clone(), id.clone());
                tokio::task::spawn_blocking(move || this.construir(&db, &id, &alcance)).await
            };
            let ok = matches!(r, Ok(Ok(())));
            match r {
                Ok(Ok(())) => {}
                Ok(Err(e)) => eprintln!("report {id} failed: {e}"),
                Err(e) => eprintln!("report {id} panicked: {e}"),
            }
            let mut trabajos = this.trabajos.lock().unwrap();
            if ok {
                trabajos.remove(&id); // after the rename: the file is there from now on
            } else {
                trabajos.insert(id, false);
            }
        });
        Ok(Some(Estado::EnCurso))
    }

    /// Writes to `<file>.tmp` and renames it into place only once complete and checked,
    /// so a half-written or wrong report is never served.
    fn construir(
        &self,
        db: &PgPool,
        id: &str,
        a: &Alcance,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let ruta = self.ruta(id);
        if ruta.exists() {
            return Ok(()); // finished by a build that raced this one
        }
        let tmp = ruta.with_extension("tmp");
        let r = escribir(db, a, &tmp).and_then(|()| Ok(std::fs::rename(&tmp, &ruta)?));
        if r.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        r
    }
}

/// Runs on a blocking thread: file writes and compression are sync, DB pages are awaited
/// with `block_on`. Fails if the lines don't add up to the dispersion's monto and count.
fn escribir(db: &PgPool, a: &Alcance, tmp: &Path) -> Result<(), Box<dyn Error + Send + Sync>> {
    let rt = Handle::current();
    let mx = FixedOffset::west_opt(6 * 3600).unwrap(); // Mexico City, same as balance
    let mut gz = GzEncoder::new(BufWriter::new(File::create(tmp)?), Compression::default());
    writeln!(
        gz,
        "transaction_id,tipo,monto,fecha_creacion,fecha_disponibilidad"
    )?;

    let (mut suma, mut n) = (Decimal::ZERO, 0i64);
    for &(desde, hasta) in &a.tramos {
        let mut despues = (desde, String::new());
        loop {
            let filas = rt.block_on(TransactionRepository::pagina_reporte(
                db,
                &a.company_id,
                a.fecha_disponibilidad,
                (desde, hasta),
                (despues.0, &despues.1),
                PAGINA,
            ))?;
            for f in &filas {
                let creada = f
                    .fecha_creacion
                    .with_timezone(&mx)
                    .to_rfc3339_opts(SecondsFormat::Secs, false);
                writeln!(
                    gz,
                    "{},{},{},{creada},{}",
                    campo(&f.transaction_id),
                    f.tipo,
                    f.monto,
                    a.fecha_disponibilidad
                )?;
                suma += f.monto;
                n += 1;
            }
            match filas.last() {
                Some(f) if filas.len() as i64 == PAGINA => {
                    despues = (f.aplicada_en, f.transaction_id.clone())
                }
                _ => break,
            }
        }
    }

    if suma != a.monto || n != a.transacciones {
        return Err(format!(
            "lines add up to {suma} in {n} transactions, dispersion says {} in {}",
            a.monto, a.transacciones
        )
        .into());
    }
    gz.finish()?
        .into_inner()
        .map_err(|e| e.into_error())?
        .sync_all()?;
    Ok(())
}

/// A CSV field, quoted if it holds a comma, quote or line break (RFC 4180).
/// Only transaction_id needs it: it comes from the producer.
fn campo(s: &str) -> Cow<'_, str> {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\"")).into()
    } else {
        s.into()
    }
}

#[cfg(test)]
mod tests {
    use super::campo;

    #[test]
    fn campo_quotes_only_when_needed() {
        assert_eq!(campo("tx_1"), "tx_1");
        assert_eq!(campo("a,b"), "\"a,b\"");
        assert_eq!(campo("say \"hi\""), "\"say \"\"hi\"\"\"");
        assert_eq!(campo("a\nb"), "\"a\nb\"");
    }
}
