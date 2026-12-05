// Running signed total per (company, availability date), updated alongside each
// inserted transaction. Balance and projected dispersions read these few rows
// instead of scanning `transactions`. See DECISIONS.md.
use sea_orm_migration::{prelude::*, schema::*};

#[derive(DeriveMigrationName)]
pub struct Migration;

#[derive(DeriveIden)]
enum DailyTotals {
    Table,
    CompanyId,
    FechaDisponibilidad,
    Monto,
    Cantidad,
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        m.create_table(
            Table::create()
                .table(DailyTotals::Table)
                .if_not_exists()
                .col(string(DailyTotals::CompanyId))
                .col(date(DailyTotals::FechaDisponibilidad))
                // signed sum: cargo +, contracargo -, devolucion aplicada -
                .col(decimal_len(DailyTotals::Monto, 14, 2).default(0))
                .col(big_integer(DailyTotals::Cantidad).default(0))
                .primary_key(
                    Index::create()
                        .col(DailyTotals::CompanyId)
                        .col(DailyTotals::FechaDisponibilidad),
                )
                .to_owned(),
        )
        .await
    }

    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        m.drop_table(Table::drop().table(DailyTotals::Table).to_owned())
            .await
    }
}
