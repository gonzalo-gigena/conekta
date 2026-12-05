use sea_orm::{
    QuerySelect, Set,
    entity::prelude::*,
    sea_query::{ExprTrait, OnConflict},
};
use serde::{Deserialize, Serialize};

/// Running signed total of a company's transactions for one availability date.
/// See DECISIONS.md.
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "daily_totals")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub company_id: String,
    #[sea_orm(primary_key, auto_increment = false)]
    pub fecha_disponibilidad: Date,
    #[sea_orm(column_type = "Decimal(Some((14, 2)))")]
    pub monto: Decimal, // MXN, signed: cargo +, contracargo -, devolucion -
    pub cantidad: i64, // number of transactions in this total
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

/// The company's balance: the sum of all its daily totals. 0 if it has none yet.
pub async fn balance(db: &impl ConnectionTrait, company_id: &str) -> Result<Decimal, DbErr> {
    let sum: Option<Option<Decimal>> = Entity::find()
        .select_only()
        .column_as(Column::Monto.sum(), "balance")
        .filter(Column::CompanyId.eq(company_id))
        .into_tuple()
        .one(db)
        .await?;
    Ok(sum.flatten().unwrap_or_default()) // SUM over no rows is NULL
}

/// Adds a signed amount to the company's total for that date, creating the row
/// the first time. Same as this SQL:
///
///   INSERT INTO daily_totals VALUES (company_id, fecha, monto, 1)
///   ON CONFLICT (company_id, fecha_disponibilidad)
///   DO UPDATE SET monto = monto + <monto>, cantidad = cantidad + 1
pub async fn add(
    db: &impl ConnectionTrait,
    company_id: &str,
    fecha_disponibilidad: Date,
    monto: Decimal,
) -> Result<(), DbErr> {
    let first_row = ActiveModel {
        company_id: Set(company_id.to_owned()),
        fecha_disponibilidad: Set(fecha_disponibilidad),
        monto: Set(monto),
        cantidad: Set(1),
    };
    let add_to_existing_row = OnConflict::columns([Column::CompanyId, Column::FechaDisponibilidad])
        .value(Column::Monto, Expr::col((Entity, Column::Monto)).add(monto))
        .value(
            Column::Cantidad,
            Expr::col((Entity, Column::Cantidad)).add(1),
        )
        .to_owned();

    Entity::insert(first_row)
        .on_conflict(add_to_existing_row)
        .exec(db)
        .await?;
    Ok(())
}
