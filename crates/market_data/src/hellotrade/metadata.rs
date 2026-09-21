use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Instrument attributes as typed values; decimal strings are decoded once on ingest.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct Instrument {
    pub id: i64,
    pub activity_status: String,
    pub quote_currency: String,
    pub price_precision: i32,
    pub quantity_precision: i32,
    pub min_quantity: Option<f64>,
    pub max_quantity: Option<f64>,
    pub quantity_increment: Option<f64>,
    pub max_order_value: Option<f64>,
    pub max_depth: Option<f64>,
    pub funding_max: Option<f64>,
    pub funding_min: Option<f64>,
    pub interest_rate: Option<f64>,
    pub max_leverage: Option<f64>,
    pub stork_mark: Option<String>,
    pub stork_index: Option<String>,
}
impl Instrument {
    pub fn parse(data: &Value) -> Result<Self> {
        let string = |key: &str| -> Result<String> {
            Ok(data[key]
                .as_str()
                .with_context(|| format!("missing {key}"))?
                .into())
        };
        let int = |key: &str| -> Result<i64> {
            data[key].as_i64().with_context(|| format!("missing {key}"))
        };
        Ok(Self {
            id: int("id")?,
            activity_status: string("activityStatus")?,
            quote_currency: string("quoteCurrency")?,
            price_precision: int("pricePrecision")?.try_into()?,
            quantity_precision: int("quantityPrecision")?.try_into()?,
            min_quantity: number(data, "minQuantity")?,
            max_quantity: number(data, "maxQuantity")?,
            quantity_increment: number(data, "quantityIncrement")?,
            max_order_value: number(data, "maxOrderValue")?,
            max_depth: number(data, "maxDepth")?,
            funding_max: number(data, "fundingMax")?,
            funding_min: number(data, "fundingMin")?,
            interest_rate: number(data, "interestRate")?,
            max_leverage: number(data, "maxLeverage")?,
            stork_mark: data["storkMark"].as_str().map(str::to_owned),
            stork_index: data["storkIndex"].as_str().map(str::to_owned),
        })
    }
}
fn number(data: &Value, key: &str) -> Result<Option<f64>> {
    if data[key].is_null() {
        return Ok(None);
    }
    let v = if let Some(s) = data[key].as_str() {
        s.parse::<f64>()?
    } else {
        data[key]
            .as_f64()
            .with_context(|| format!("invalid {key}"))?
    };
    anyhow::ensure!(v.is_finite(), "non-finite {key}");
    Ok(Some(v))
}
