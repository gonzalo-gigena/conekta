//! A company's dispersions for one availability date. Every payout attempt is a
//! row of `dispersions`; money not sent yet is the projected one, computed from
//! daily_totals. See DECISIONS.md.

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use sqlx::PgPool;

use crate::repositories::lock_company;

/// After this many failed attempts for one (company, day) the sender stops
/// retrying it: the money stays in the balance for someone to look at.
pub const MAX_FALLIDAS: i64 = 5;

#[derive(sqlx::FromRow)]
pub struct Dispersion {
    pub dispersion_id: String,
    pub monto: Decimal,
    pub estado: String,
    pub transacciones: i64,
    pub creada_en: DateTime<Utc>,
    pub enviada_en: Option<DateTime<Utc>>,
    pub resuelta_en: Option<DateTime<Utc>>,
    pub intentos: i32,
    pub ultimo_error: Option<String>,
    pub reintento_de: Option<String>,
}

/// A dispersion whose payout isn't resolved yet (estado 'enviada').
#[derive(sqlx::FromRow, Debug)]
pub struct EnVuelo {
    pub dispersion_id: String,
    pub company_id: String,
    pub monto: Decimal,
    pub intentos: i32,
}

/// What a dispersion's CSV report needs. Its transactions are the company's for that
/// day applied in any of `tramos` (each `(desde, hasta]`, ascending). See [`tramos`].
pub struct Alcance {
    pub company_id: String,
    pub fecha_disponibilidad: NaiveDate,
    pub monto: Decimal,
    pub transacciones: i64,
    pub tramos: Vec<(DateTime<Utc>, DateTime<Utc>)>,
}

/// One dispersion of a (company, day), as `tramos` needs it.
#[derive(sqlx::FromRow)]
pub struct Intento {
    pub dispersion_id: String,
    pub company_id: String,
    pub fecha_disponibilidad: NaiveDate,
    pub monto: Decimal,
    pub transacciones: i64,
    pub estado: String,
    pub creada_en: DateTime<Utc>,
    pub resuelta_en: Option<DateTime<Utc>>,
}

/// The time ranges of `aplicada_en` whose transactions dispersion `k` paid. `intentos`
/// are every dispersion of its (company, day), ordered by creada_en.
///
/// Replays `reservar`: the creada_en of each dispersion cuts the day into segments, the
/// i-th being (creada_en of i-1, creada_en of i]. When dispersion i was created it took
/// every segment up to its own whose last taker was already failed then (its money was
/// back in the balance), plus its own. So a retry also lists the transactions of the
/// failed attempt(s) it replaces, even if other dispersions were created in between.
/// "Failed then" = `resuelta_en` before i's creada_en: both are set under the company
/// lock (see `resolver`), so that's exactly what `reservar` saw.
pub fn tramos(intentos: &[Intento], k: usize) -> Vec<(DateTime<Utc>, DateTime<Utc>)> {
    let fallida_antes = |j: usize, t: DateTime<Utc>| {
        intentos[j].estado == "fallida" && intentos[j].resuelta_en.is_some_and(|r| r < t)
    };
    let mut dueno: Vec<usize> = Vec::new(); // segment -> its last taker
    for i in 0..=k {
        for j in 0..i {
            if fallida_antes(dueno[j], intentos[i].creada_en) {
                dueno[j] = i;
            }
        }
        dueno.push(i);
    }
    let desde = |j: usize| match j {
        0 => DateTime::UNIX_EPOCH,
        _ => intentos[j - 1].creada_en,
    };
    // ponytail: one range per segment, adjacent ones not merged; a day has a handful.
    (0..=k)
        .filter(|&j| dueno[j] == k)
        .map(|j| (desde(j), intentos[j].creada_en))
        .collect()
}

pub struct DispersionRepository;

impl DispersionRepository {
    /// The day's first dispersion id. Later ones add `_2`, `_3`… Deterministic, so the
    /// projected one shows under the id the sender will insert.
    pub fn base_id(company_id: &str, fecha: NaiveDate) -> String {
        format!("dsp_{company_id}_{}", fecha.format("%Y%m%d"))
    }

    /// Every dispersion of that day, plus the projected one if money arrived that no
    /// non-failed dispersion covers. Empty if the company has nothing for that day.
    /// One statement, one snapshot.
    pub async fn by_company_and_date(
        db: &PgPool,
        company_id: &str,
        fecha: NaiveDate,
    ) -> sqlx::Result<Vec<Dispersion>> {
        sqlx::query_as(
            "SELECT dispersion_id, monto, estado, transacciones, creada_en,
                    enviada_en, resuelta_en, intentos, ultimo_error, reintento_de
             FROM dispersions
             WHERE company_id = $1 AND fecha_disponibilidad = $2
             UNION ALL
             SELECT CASE WHEN p.n = 0 THEN $3 ELSE $3 || '_' || (p.n + 1) END,
                    t.monto - p.monto, 'proyectada', (t.cantidad - p.transacciones)::BIGINT,
                    GREATEST(t.creada_en, p.ultima), NULL, NULL, 0, NULL, NULL
             FROM daily_totals t,
                  (SELECT COUNT(*) AS n,
                          COALESCE(SUM(monto) FILTER (WHERE estado <> 'fallida'), 0) AS monto,
                          COALESCE(SUM(transacciones) FILTER (WHERE estado <> 'fallida'), 0) AS transacciones,
                          MAX(creada_en) AS ultima
                   FROM dispersions
                   WHERE company_id = $1 AND fecha_disponibilidad = $2) p
             WHERE t.company_id = $1 AND t.fecha_disponibilidad = $2
               AND t.cantidad > p.transacciones
             ORDER BY creada_en",
        )
        .bind(company_id)
        .bind(fecha)
        .bind(Self::base_id(company_id, fecha))
        .fetch_all(db)
        .await
    }

    /// None if no such dispersion was sent (a projected one has no report: its
    /// transactions are still arriving).
    pub async fn alcance(db: &PgPool, dispersion_id: &str) -> sqlx::Result<Option<Alcance>> {
        let intentos: Vec<Intento> = sqlx::query_as(
            "SELECT o.dispersion_id, o.company_id, o.fecha_disponibilidad, o.monto,
                    o.transacciones, o.estado, o.creada_en, o.resuelta_en
             FROM dispersions d
             JOIN dispersions o USING (company_id, fecha_disponibilidad)
             WHERE d.dispersion_id = $1
             ORDER BY o.creada_en",
        )
        .bind(dispersion_id)
        .fetch_all(db)
        .await?;
        let Some(k) = intentos
            .iter()
            .position(|i| i.dispersion_id == dispersion_id)
        else {
            return Ok(None);
        };
        let tramos = tramos(&intentos, k);
        let d = intentos.into_iter().nth(k).unwrap();
        Ok(Some(Alcance {
            company_id: d.company_id,
            fecha_disponibilidad: d.fecha_disponibilidad,
            monto: d.monto,
            transacciones: d.transacciones,
            tramos,
        }))
    }

    /// (company, day) pairs up to `hasta` with money no non-failed dispersion covers.
    // ponytail: reads every daily_totals row up to `hasta`; fine at ~1000 companies,
    // add a "fully sent" flag if the nightly run gets slow.
    pub async fn pendientes(
        db: &PgPool,
        hasta: NaiveDate,
    ) -> sqlx::Result<Vec<(String, NaiveDate)>> {
        sqlx::query_as(
            "SELECT t.company_id, t.fecha_disponibilidad
             FROM daily_totals t,
                  LATERAL (SELECT COALESCE(SUM(monto) FILTER (WHERE estado <> 'fallida'), 0) AS monto,
                                  COUNT(*) FILTER (WHERE estado = 'fallida') AS fallidas
                           FROM dispersions d
                           WHERE d.company_id = t.company_id
                             AND d.fecha_disponibilidad = t.fecha_disponibilidad) p
             WHERE t.fecha_disponibilidad <= $1
               AND t.monto > p.monto
               AND p.fallidas < $2
             ORDER BY t.fecha_disponibilidad, t.company_id",
        )
        .bind(hasta)
        .bind(MAX_FALLIDAS)
        .fetch_all(db)
        .await
    }

    /// Inserts the next dispersion of that day as 'enviada', for whatever money is not
    /// covered yet, before any payout call: from here on it is off the balance. None if
    /// there's nothing positive left (or it failed too many times).
    ///
    /// Under the company lock, so it can't race a refund or another sender, and
    /// `creada_en` (clock_timestamp) is the cut-off for the CSV report: see `tramos`
    /// for which transactions this dispersion pays.
    pub async fn reservar(
        db: &PgPool,
        company_id: &str,
        fecha: NaiveDate,
    ) -> sqlx::Result<Option<EnVuelo>> {
        let mut txn = db.begin().await?;
        lock_company(&mut txn, company_id).await?;
        let d = sqlx::query_as(
            "WITH previas AS (
                 SELECT COUNT(*) AS n,
                        COALESCE(SUM(monto) FILTER (WHERE estado <> 'fallida'), 0) AS monto,
                        COALESCE(SUM(transacciones) FILTER (WHERE estado <> 'fallida'), 0) AS transacciones,
                        COUNT(*) FILTER (WHERE estado = 'fallida') AS fallidas
                 FROM dispersions
                 WHERE company_id = $1 AND fecha_disponibilidad = $2
             ),
             -- the latest failed attempt nobody retried yet; none means this is new money
             reintento AS (
                 SELECT f.dispersion_id
                 FROM dispersions f
                 WHERE f.company_id = $1 AND f.fecha_disponibilidad = $2 AND f.estado = 'fallida'
                   AND NOT EXISTS (SELECT 1 FROM dispersions r WHERE r.reintento_de = f.dispersion_id)
                 ORDER BY f.creada_en DESC
                 LIMIT 1
             )
             INSERT INTO dispersions
                 (dispersion_id, monto, company_id, estado, fecha_disponibilidad,
                  transacciones, creada_en, enviada_en, reintento_de)
             SELECT CASE WHEN p.n = 0 THEN $3 ELSE $3 || '_' || (p.n + 1) END,
                    t.monto - p.monto, $1, 'enviada', $2,
                    (t.cantidad - p.transacciones)::BIGINT, clock_timestamp(), clock_timestamp(),
                    (SELECT dispersion_id FROM reintento)
             FROM daily_totals t, previas p
             WHERE t.company_id = $1 AND t.fecha_disponibilidad = $2
               AND t.monto > p.monto
               AND p.fallidas < $4
             RETURNING dispersion_id, company_id, monto, intentos",
        )
        .bind(company_id)
        .bind(fecha)
        .bind(Self::base_id(company_id, fecha))
        .bind(MAX_FALLIDAS)
        .fetch_optional(&mut *txn)
        .await?;
        txn.commit().await?;
        Ok(d)
    }

    /// Dispersions whose payout isn't resolved yet, oldest first.
    pub async fn en_vuelo(db: &PgPool) -> sqlx::Result<Vec<EnVuelo>> {
        sqlx::query_as(
            "SELECT dispersion_id, company_id, monto, intentos
             FROM dispersions
             WHERE estado = 'enviada'
             ORDER BY creada_en",
        )
        .fetch_all(db)
        .await
    }

    /// Final state of one attempt: 'pagada', or 'fallida' (its money is back in the
    /// balance and the next run retries it as a new row).
    ///
    /// Under the company lock, like `reservar`: a dispersion created after this commits
    /// sees it failed and has a later creada_en than its resuelta_en, one created before
    /// doesn't. The CSV report (`tramos`) relies on that.
    pub async fn resolver(
        db: &PgPool,
        company_id: &str,
        dispersion_id: &str,
        estado: &str,
        error: Option<&str>,
    ) -> sqlx::Result<()> {
        let mut txn = db.begin().await?;
        lock_company(&mut txn, company_id).await?;
        // `estado = 'enviada'`: never overwrite a resolution another sender already made.
        sqlx::query(
            "UPDATE dispersions
             SET estado = $2, resuelta_en = clock_timestamp(), intentos = intentos + 1,
                 ultimo_error = COALESCE($3, ultimo_error)
             WHERE dispersion_id = $1 AND estado = 'enviada'",
        )
        .bind(dispersion_id)
        .bind(estado)
        .bind(error)
        .execute(&mut *txn)
        .await?;
        txn.commit().await
    }

    /// No answer yet (timeout, API down, payout in process): stays 'enviada', the
    /// reconciler asks again.
    pub async fn reintentar_despues(
        db: &PgPool,
        dispersion_id: &str,
        error: &str,
    ) -> sqlx::Result<()> {
        sqlx::query(
            "UPDATE dispersions
             SET intentos = intentos + 1, ultimo_error = $2
             WHERE dispersion_id = $1 AND estado = 'enviada'",
        )
        .bind(dispersion_id)
        .bind(error)
        .execute(db)
        .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, NaiveDate, Utc};
    use rust_decimal::Decimal;

    use super::{Intento, tramos};

    fn t(s: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(s, 0).unwrap()
    }

    /// (creada_en, estado, resuelta_en) in seconds.
    fn intentos(v: &[(i64, &str, Option<i64>)]) -> Vec<Intento> {
        v.iter()
            .enumerate()
            .map(|(i, &(c, estado, r))| Intento {
                dispersion_id: format!("d{i}"),
                company_id: "co".into(),
                fecha_disponibilidad: NaiveDate::MIN,
                monto: Decimal::ZERO,
                transacciones: 0,
                estado: estado.into(),
                creada_en: t(c),
                resuelta_en: r.map(t),
            })
            .collect()
    }

    #[test]
    fn plain_dispersions_take_their_own_segment() {
        let v = intentos(&[(10, "pagada", Some(11)), (20, "pagada", Some(21))]);
        assert_eq!(tramos(&v, 0), [(DateTime::UNIX_EPOCH, t(10))]);
        assert_eq!(tramos(&v, 1), [(t(10), t(20))]);
    }

    #[test]
    fn retry_takes_the_failed_segment() {
        let v = intentos(&[(10, "fallida", Some(11)), (20, "pagada", Some(21))]);
        assert_eq!(tramos(&v, 0), [(DateTime::UNIX_EPOCH, t(10))]); // its own report still lists them
        assert_eq!(
            tramos(&v, 1),
            [(DateTime::UNIX_EPOCH, t(10)), (t(10), t(20))]
        );
    }

    #[test]
    fn failure_after_a_later_dispersion_goes_to_the_next_one() {
        // d0 in flight when d1 is created (new money), d0 fails at 25, d2 retries it.
        let v = intentos(&[
            (10, "fallida", Some(25)),
            (20, "pagada", Some(21)),
            (30, "pagada", Some(31)),
        ]);
        assert_eq!(tramos(&v, 1), [(t(10), t(20))]);
        assert_eq!(
            tramos(&v, 2),
            [(DateTime::UNIX_EPOCH, t(10)), (t(20), t(30))]
        );
    }

    #[test]
    fn retry_of_a_retry_takes_everything_failed() {
        // d0 fails, d1 retries it and fails too, d2 retries all of it.
        let v = intentos(&[
            (10, "fallida", Some(11)),
            (20, "fallida", Some(21)),
            (30, "pagada", Some(31)),
        ]);
        assert_eq!(
            tramos(&v, 1),
            [(DateTime::UNIX_EPOCH, t(10)), (t(10), t(20))]
        );
        assert_eq!(
            tramos(&v, 2),
            [
                (DateTime::UNIX_EPOCH, t(10)),
                (t(10), t(20)),
                (t(20), t(30))
            ]
        );
    }
}
