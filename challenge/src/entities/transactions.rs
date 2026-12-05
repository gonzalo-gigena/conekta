use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, EnumIter, DeriveActiveEnum, Serialize, Deserialize)]
#[sea_orm(rs_type = "String", db_type = "String(StringLen::N(16))")]
#[serde(rename_all = "lowercase")]
pub enum Tipo {
    #[sea_orm(string_value = "cargo")]
    Cargo,
    #[sea_orm(string_value = "devolucion")]
    Devolucion,
    #[sea_orm(string_value = "contracargo")]
    Contracargo,
}

impl Tipo {
    /// Effect of `monto` on the balance: cargo adds, devolucion and contracargo subtract.
    pub fn signed(&self, monto: Decimal) -> Decimal {
        match self {
            Tipo::Cargo => monto,
            Tipo::Devolucion | Tipo::Contracargo => -monto,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "transactions")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub transaction_id: String,
    pub company_id: String,
    pub tipo: Tipo,
    #[sea_orm(column_type = "Decimal(Some((14, 2)))")]
    pub monto: Decimal, // MXN
    pub fecha_creacion: DateTimeWithTimeZone,
    pub fecha_disponibilidad: Date,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

/// True if a transaction with this id is already stored.
pub async fn exists(db: &impl ConnectionTrait, transaction_id: &str) -> Result<bool, DbErr> {
    Ok(Entity::find_by_id(transaction_id).one(db).await?.is_some())
}
