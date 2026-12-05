// Migrations describe the schema at that point in time, so they use the
// builder instead of the entity. Never edit an applied one: add a new one.
use sea_orm_migration::{prelude::*, schema::*};

#[derive(DeriveMigrationName)]
pub struct Migration;

#[derive(DeriveIden)]
enum Transactions {
    Table,
    TransactionId,
    CompanyId,
    Tipo,
    Monto,
    FechaCreacion,
    FechaDisponibilidad,
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        m.create_table(
            Table::create()
                .table(Transactions::Table)
                .if_not_exists()
                .col(string(Transactions::TransactionId).primary_key())
                .col(string(Transactions::CompanyId))
                .col(string_len(Transactions::Tipo, 16).check(
                    Expr::col(Transactions::Tipo).is_in(["cargo", "devolucion", "contracargo"]),
                ))
                .col(decimal_len(Transactions::Monto, 14, 2))
                .col(timestamp_with_time_zone(Transactions::FechaCreacion))
                .col(date(Transactions::FechaDisponibilidad))
                .to_owned(),
        )
        .await?;

        // dispersions endpoint looks up by company + availability date
        m.create_index(
            Index::create()
                .name("idx-transactions-company_id-fecha_disponibilidad")
                .table(Transactions::Table)
                .col(Transactions::CompanyId)
                .col(Transactions::FechaDisponibilidad)
                .to_owned(),
        )
        .await
    }

    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        m.drop_table(Table::drop().table(Transactions::Table).to_owned())
            .await
    }
}
