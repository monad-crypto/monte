//! Typed Avro encoding. Historical replay never parses a JSON event body.
use super::{
    event::{Direction, Event, Level, Payload},
    metadata::Instrument,
};
use anyhow::{Result, ensure};
use apache_avro::types::Value as V;
use serde::Deserialize;

fn record(fields: Vec<(&str, V)>) -> V {
    V::Record(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
}
fn optional<T>(value: Option<T>, encode: impl FnOnce(T) -> V) -> V {
    match value {
        Some(v) => V::Union(1, Box::new(encode(v))),
        None => V::Union(0, Box::new(V::Null)),
    }
}
fn levels(items: &[Level]) -> V {
    V::Array(
        items
            .iter()
            .map(|l| {
                record(vec![
                    ("price", V::Double(l.price)),
                    ("quantity", V::Double(l.quantity)),
                    ("numberOfOrders", optional(l.number_of_orders, V::Long)),
                ])
            })
            .collect(),
    )
}
impl Event {
    pub fn to_avro(&self) -> V {
        let (index, payload) = match &self.payload {
            Payload::Book { bids, asks } => (
                0,
                record(vec![("bids", levels(bids)), ("asks", levels(asks))]),
            ),
            Payload::Trade {
                price,
                quantity,
                side,
                snapshot,
            } => (
                1,
                record(vec![
                    ("price", V::Double(*price)),
                    ("quantity", V::Double(*quantity)),
                    (
                        "inferredSide",
                        optional(*side, |side| match side {
                            Direction::Buy => V::Enum(0, "Buy".into()),
                            Direction::Sell => V::Enum(1, "Sell".into()),
                        }),
                    ),
                    ("isSnapshot", V::Boolean(*snapshot)),
                ]),
            ),
            Payload::SnapshotEnd => (2, record(vec![])),
            Payload::Correction { price, quantity } => (
                3,
                record(vec![
                    ("price", V::Double(*price)),
                    ("quantity", V::Double(*quantity)),
                ]),
            ),
            Payload::Instrument(meta) => (4, metadata(meta)),
        };
        record(vec![
            ("timestampNs", V::Long(self.timestamp_ns)),
            ("sourceTimestampNs", V::Long(self.source_timestamp_ns)),
            ("rawSymbol", V::String(self.raw_symbol.clone())),
            ("sequenceNumber", V::Long(self.sequence)),
            ("sessionId", V::String(self.session.clone())),
            ("checkpoint", V::Boolean(self.checkpoint)),
            ("payload", V::Union(index, Box::new(payload))),
        ])
    }
}
fn metadata(m: &Instrument) -> V {
    record(vec![
        ("id", V::Long(m.id)),
        ("activityStatus", V::String(m.activity_status.clone())),
        ("quoteCurrency", V::String(m.quote_currency.clone())),
        ("pricePrecision", V::Int(m.price_precision)),
        ("quantityPrecision", V::Int(m.quantity_precision)),
        ("minQuantity", optional(m.min_quantity, V::Double)),
        ("maxQuantity", optional(m.max_quantity, V::Double)),
        (
            "quantityIncrement",
            optional(m.quantity_increment, V::Double),
        ),
        ("maxOrderValue", optional(m.max_order_value, V::Double)),
        ("maxDepth", optional(m.max_depth, V::Double)),
        ("fundingMax", optional(m.funding_max, V::Double)),
        ("fundingMin", optional(m.funding_min, V::Double)),
        ("interestRate", optional(m.interest_rate, V::Double)),
        ("maxLeverage", optional(m.max_leverage, V::Double)),
        ("storkMark", optional(m.stork_mark.clone(), V::String)),
        ("storkIndex", optional(m.stork_index.clone(), V::String)),
    ])
}
/// An archived event, as replay reads it back.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArchivedEvent {
    timestamp_ns: i64,
    source_timestamp_ns: i64,
    raw_symbol: String,
    sequence_number: i64,
    session_id: String,
    checkpoint: bool,
    payload: ArchivedPayload,
}

/// The payload union, read by branch index in `to_avro` order.
#[derive(Deserialize)]
#[serde(rename_all_fields = "camelCase")]
enum ArchivedPayload {
    Book {
        bids: Vec<ArchivedLevel>,
        asks: Vec<ArchivedLevel>,
    },
    Trade {
        price: f64,
        quantity: f64,
        inferred_side: Option<Direction>,
        is_snapshot: bool,
    },
    SnapshotEnd {},
    Correction {
        price: f64,
        quantity: f64,
    },
    Instrument(Box<ArchivedInstrument>),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedLevel {
    price: f64,
    quantity: f64,
    number_of_orders: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedInstrument {
    id: i64,
    activity_status: String,
    quote_currency: String,
    price_precision: i32,
    quantity_precision: i32,
    min_quantity: Option<f64>,
    max_quantity: Option<f64>,
    quantity_increment: Option<f64>,
    max_order_value: Option<f64>,
    max_depth: Option<f64>,
    funding_max: Option<f64>,
    funding_min: Option<f64>,
    interest_rate: Option<f64>,
    max_leverage: Option<f64>,
    stork_mark: Option<String>,
    stork_index: Option<String>,
}

impl TryFrom<ArchivedEvent> for Event {
    type Error = anyhow::Error;

    fn try_from(row: ArchivedEvent) -> Result<Self> {
        let payload = match row.payload {
            ArchivedPayload::Book { bids, asks } => Payload::Book {
                bids: archived_levels(bids)?,
                asks: archived_levels(asks)?,
            },
            ArchivedPayload::Trade {
                price,
                quantity,
                inferred_side,
                is_snapshot,
            } => Payload::Trade {
                price: finite(price, "price")?,
                quantity: finite(quantity, "quantity")?,
                side: inferred_side,
                snapshot: is_snapshot,
            },
            ArchivedPayload::SnapshotEnd {} => Payload::SnapshotEnd,
            ArchivedPayload::Correction { price, quantity } => Payload::Correction {
                price: finite(price, "price")?,
                quantity: finite(quantity, "quantity")?,
            },
            ArchivedPayload::Instrument(m) => Payload::Instrument(Instrument {
                id: m.id,
                activity_status: m.activity_status,
                quote_currency: m.quote_currency,
                price_precision: m.price_precision,
                quantity_precision: m.quantity_precision,
                min_quantity: optional_finite(m.min_quantity, "minQuantity")?,
                max_quantity: optional_finite(m.max_quantity, "maxQuantity")?,
                quantity_increment: optional_finite(m.quantity_increment, "quantityIncrement")?,
                max_order_value: optional_finite(m.max_order_value, "maxOrderValue")?,
                max_depth: optional_finite(m.max_depth, "maxDepth")?,
                funding_max: optional_finite(m.funding_max, "fundingMax")?,
                funding_min: optional_finite(m.funding_min, "fundingMin")?,
                interest_rate: optional_finite(m.interest_rate, "interestRate")?,
                max_leverage: optional_finite(m.max_leverage, "maxLeverage")?,
                stork_mark: m.stork_mark,
                stork_index: m.stork_index,
            }),
        };
        Ok(Self {
            timestamp_ns: row.timestamp_ns,
            source_timestamp_ns: row.source_timestamp_ns,
            raw_symbol: row.raw_symbol,
            sequence: row.sequence_number,
            session: row.session_id,
            checkpoint: row.checkpoint,
            payload,
        })
    }
}

fn archived_levels(items: Vec<ArchivedLevel>) -> Result<Vec<Level>> {
    items
        .into_iter()
        .map(|level| {
            Ok(Level {
                price: finite(level.price, "price")?,
                quantity: finite(level.quantity, "quantity")?,
                number_of_orders: level.number_of_orders,
            })
        })
        .collect()
}

fn finite(value: f64, name: &str) -> Result<f64> {
    ensure!(value.is_finite(), "non-finite {name}");
    Ok(value)
}

fn optional_finite(value: Option<f64>, name: &str) -> Result<Option<f64>> {
    value.map(|value| finite(value, name)).transpose()
}
