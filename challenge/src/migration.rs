use sea_orm_migration::prelude::*;

mod m20261204_create_daily_totals;
mod m20261204_create_transactions;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20261204_create_transactions::Migration),
            Box::new(m20261204_create_daily_totals::Migration),
        ]
    }
}
