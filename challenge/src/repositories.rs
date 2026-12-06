pub mod balance;
pub mod daily_totals;
pub mod dispersiones;
pub mod transactions;

pub use balance::BalanceRepository;
pub use daily_totals::DailyTotalsRepository;
pub use dispersiones::DispersionRepository;
pub use transactions::TransactionRepository;

use sqlx::PgConnection;

/// Makes everything that changes a company's money (transactions, dispersion
/// reservations) wait for each other until their database transaction ends: keeps
/// them in order and stops a refund and a dispersion spending the same balance.
/// Other companies aren't blocked.
pub async fn lock_company(conn: &mut PgConnection, company_id: &str) -> sqlx::Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(company_id)
        .execute(conn)
        .await?;
    Ok(())
}
