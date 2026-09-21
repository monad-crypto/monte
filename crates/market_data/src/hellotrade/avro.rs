//! Typed Avro encoding. Historical replay never parses a JSON event body.
use super::{
    event::{Direction, Event, Level, Payload},
    metadata::Instrument,
};
use anyhow::{Result, bail, ensure};
use apache_avro::types::Value as V;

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
    pub fn from_avro(value: &V) -> Result<Self> {
        let fields = Fields::new(value)?;
        let V::Union(index, payload) = fields.get("payload")? else {
            bail!("HelloTrade payload must be a union");
        };
        let p = Fields::new(payload)?;
        let payload = match index {
            0 => Payload::Book {
                bids: decode_levels(p.get("bids")?)?,
                asks: decode_levels(p.get("asks")?)?,
            },
            1 => Payload::Trade {
                price: p.double("price")?,
                quantity: p.double("quantity")?,
                snapshot: p.boolean("isSnapshot")?,
                side: match p.option("inferredSide")? {
                    None => None,
                    Some(V::Enum(0, s)) if s == "Buy" => Some(Direction::Buy),
                    Some(V::Enum(1, s)) if s == "Sell" => Some(Direction::Sell),
                    _ => bail!("invalid inferred side"),
                },
            },
            2 => Payload::SnapshotEnd,
            3 => Payload::Correction {
                price: p.double("price")?,
                quantity: p.double("quantity")?,
            },
            4 => Payload::Instrument(decode_metadata(&p)?),
            _ => bail!("unsupported HelloTrade payload {index}"),
        };
        Ok(Self {
            timestamp_ns: fields.long("timestampNs")?,
            source_timestamp_ns: fields.long("sourceTimestampNs")?,
            raw_symbol: fields.string("rawSymbol")?,
            sequence: fields.long("sequenceNumber")?,
            session: fields.string("sessionId")?,
            checkpoint: fields.boolean("checkpoint")?,
            payload,
        })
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
fn decode_metadata(p: &Fields<'_>) -> Result<Instrument> {
    Ok(Instrument {
        id: p.long("id")?,
        activity_status: p.string("activityStatus")?,
        quote_currency: p.string("quoteCurrency")?,
        price_precision: p.int("pricePrecision")?,
        quantity_precision: p.int("quantityPrecision")?,
        min_quantity: p.optional_double("minQuantity")?,
        max_quantity: p.optional_double("maxQuantity")?,
        quantity_increment: p.optional_double("quantityIncrement")?,
        max_order_value: p.optional_double("maxOrderValue")?,
        max_depth: p.optional_double("maxDepth")?,
        funding_max: p.optional_double("fundingMax")?,
        funding_min: p.optional_double("fundingMin")?,
        interest_rate: p.optional_double("interestRate")?,
        max_leverage: p.optional_double("maxLeverage")?,
        stork_mark: p.optional_string("storkMark")?,
        stork_index: p.optional_string("storkIndex")?,
    })
}
fn decode_levels(value: &V) -> Result<Vec<Level>> {
    let V::Array(items) = value else {
        bail!("expected book levels array");
    };
    items
        .iter()
        .map(|value| {
            let f = Fields::new(value)?;
            let number_of_orders = match f.option("numberOfOrders")? {
                None => None,
                Some(V::Long(n)) => Some(*n),
                _ => bail!("invalid order count"),
            };
            Ok(Level {
                price: f.double("price")?,
                quantity: f.double("quantity")?,
                number_of_orders,
            })
        })
        .collect()
}
struct Fields<'a>(&'a [(String, V)]);
impl<'a> Fields<'a> {
    fn new(v: &'a V) -> Result<Self> {
        if let V::Record(fields) = v {
            Ok(Self(fields))
        } else {
            bail!("expected HelloTrade record")
        }
    }
    fn get(&self, name: &str) -> Result<&'a V> {
        self.0
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v)
            .ok_or_else(|| anyhow::anyhow!("missing HelloTrade {name}"))
    }
    fn long(&self, n: &str) -> Result<i64> {
        if let V::Long(v) = self.get(n)? {
            Ok(*v)
        } else {
            bail!("expected long {n}")
        }
    }
    fn int(&self, n: &str) -> Result<i32> {
        if let V::Int(v) = self.get(n)? {
            Ok(*v)
        } else {
            bail!("expected int {n}")
        }
    }
    fn boolean(&self, n: &str) -> Result<bool> {
        if let V::Boolean(v) = self.get(n)? {
            Ok(*v)
        } else {
            bail!("expected bool {n}")
        }
    }
    fn string(&self, n: &str) -> Result<String> {
        if let V::String(v) = self.get(n)? {
            Ok(v.clone())
        } else {
            bail!("expected string {n}")
        }
    }
    fn double(&self, n: &str) -> Result<f64> {
        if let V::Double(v) = self.get(n)? {
            ensure!(v.is_finite(), "non-finite {n}");
            Ok(*v)
        } else {
            bail!("expected double {n}")
        }
    }
    fn option(&self, n: &str) -> Result<Option<&'a V>> {
        match self.get(n)? {
            V::Union(0, v) if matches!(v.as_ref(), V::Null) => Ok(None),
            V::Union(1, v) => Ok(Some(v)),
            _ => bail!("expected optional {n}"),
        }
    }
    fn optional_double(&self, n: &str) -> Result<Option<f64>> {
        match self.option(n)? {
            None => Ok(None),
            Some(V::Double(v)) => {
                ensure!(v.is_finite(), "non-finite {n}");
                Ok(Some(*v))
            }
            _ => bail!("expected optional double {n}"),
        }
    }
    fn optional_string(&self, n: &str) -> Result<Option<String>> {
        match self.option(n)? {
            None => Ok(None),
            Some(V::String(v)) => Ok(Some(v.clone())),
            _ => bail!("expected optional string {n}"),
        }
    }
}
