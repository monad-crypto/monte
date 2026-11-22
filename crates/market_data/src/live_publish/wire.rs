//! An envelope as it goes on the wire, less its `published_ts_ns`, which
//! [`super::EnvelopeBody`] appends as the envelope is written to the socket.
//!
//! Every part serializes straight from the recorder's own types, borrowing
//! its strings: no `serde_json::Value`, no owned keys, no intermediate
//! vectors. Building one `serde_json::Map` per update, and per snapshot
//! level, made allocation most of the cost of an envelope. The bytes are the
//! ones those maps wrote, keys in the same sorted order.
use super::{LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate};
use serde::ser::{Serialize, SerializeMap, SerializeSeq, Serializer};
use std::fmt::{self, Display, Write as _};

/// The serialized parts of a market's envelopes that never change: every
/// field before `publisher_sequence`, and those between it and
/// `event_ts_ns`. Built once per market, so each envelope writes only its
/// sequence, timestamps, source, and updates.
#[derive(Clone, Debug)]
pub(super) struct Header {
    /// `{"schema_version":1,...,"publisher_sequence":`
    before_sequence: Vec<u8>,
    /// `,"publisher_session_id":...,"event_ts_ns":`
    before_event_ts: Vec<u8>,
}

impl Header {
    pub(super) fn new(meta: &LiveEnvelopeMeta) -> Self {
        let mut before_sequence = br#"{"schema_version":1,"feed_id":"#.to_vec();
        json(&mut before_sequence, &Collect(FeedId(meta)));
        before_sequence.extend_from_slice(br#","exchange":"#);
        json(&mut before_sequence, &Collect(Upper(&meta.exchange)));
        before_sequence.extend_from_slice(br#","instrument":"#);
        json(&mut before_sequence, &meta.instrument);
        before_sequence.extend_from_slice(br#","market_type":"#);
        json(&mut before_sequence, &meta.market_type);
        before_sequence.extend_from_slice(br#","channel":"#);
        json(&mut before_sequence, &meta.channel);
        before_sequence.extend_from_slice(br#","publisher_sequence":"#);
        let mut before_event_ts = br#","publisher_session_id":"#.to_vec();
        json(&mut before_event_ts, &meta.publisher_session_id);
        before_event_ts.extend_from_slice(br#","packet_type":"Data","event_ts_ns":"#);
        Self {
            before_sequence,
            before_event_ts,
        }
    }
}

/// What changes from one envelope to the next.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Fields {
    pub publisher_sequence: u64,
    pub event_ts_ns: u64,
    pub received_ts_ns: u64,
    pub normalized_ts_ns: u64,
    pub source_sequence: Option<i64>,
}

impl From<&LiveEnvelopeMeta> for Fields {
    fn from(meta: &LiveEnvelopeMeta) -> Self {
        Self {
            publisher_sequence: meta.publisher_sequence,
            event_ts_ns: meta.event_ts_ns,
            received_ts_ns: meta.received_ts_ns,
            normalized_ts_ns: meta.normalized_ts_ns,
            source_sequence: meta.source_sequence,
        }
    }
}

/// Serialize the envelope, less `published_ts_ns`, onto `out`.
pub(super) fn write_envelope(
    header: &Header,
    fields: &Fields,
    updates: &[LiveMarketDataUpdate],
    out: &mut Vec<u8>,
) -> serde_json::Result<()> {
    use std::io::Write as _;
    out.extend_from_slice(&header.before_sequence);
    // Writing to a `Vec` cannot fail.
    let _ = write!(out, "{}", fields.publisher_sequence);
    out.extend_from_slice(&header.before_event_ts);
    let _ = write!(
        out,
        r#"{},"received_ts_ns":{},"normalized_ts_ns":{},"source":"#,
        fields.event_ts_ns, fields.received_ts_ns, fields.normalized_ts_ns
    );
    serde_json::to_writer(&mut *out, &Source(fields.source_sequence))?;
    out.extend_from_slice(br#","updates":"#);
    serde_json::to_writer(&mut *out, &Updates(updates))?;
    out.push(b'}');
    Ok(())
}

/// Serialize a header field onto `out`. Writing to a `Vec` cannot fail, nor
/// can serializing a string or an optional one.
fn json<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) {
    serde_json::to_writer(out, value).expect("a header field serializes");
}

/// A `Display` value serialized as a JSON string, without building it first.
struct Collect<T>(T);

impl<T: Display> Serialize for Collect<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

/// A string with its ASCII letters in upper case.
struct Upper<'a>(&'a str);

impl Display for Upper<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0
            .chars()
            .try_for_each(|ch| f.write_char(ch.to_ascii_uppercase()))
    }
}

/// [`super::envelope_instrument_id`], then a dot and the channel.
struct FeedId<'a>(&'a LiveEnvelopeMeta);

impl Display for FeedId<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (exchange, instrument) = (self.0.exchange.as_bytes(), self.0.instrument.as_bytes());
        let full_id = instrument.len() > exchange.len()
            && instrument[..exchange.len()].eq_ignore_ascii_case(exchange)
            && instrument[exchange.len()] == b'.';
        if !full_id {
            write!(f, "{}.", Upper(&self.0.exchange))?;
        }
        write!(f, "{}.{}", Upper(&self.0.instrument), self.0.channel)
    }
}

/// `{"source_sequence": n}`, or `{}` without one.
struct Source(Option<i64>);

impl Serialize for Source {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut source = serializer.serialize_map(Some(usize::from(self.0.is_some())))?;
        if let Some(sequence) = &self.0 {
            source.serialize_entry("source_sequence", sequence)?;
        }
        source.end()
    }
}

struct Updates<'a>(&'a [LiveMarketDataUpdate]);

impl Serialize for Updates<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut updates = serializer.serialize_seq(Some(self.0.len()))?;
        for update in self.0 {
            updates.serialize_element(&Update(update))?;
        }
        updates.end()
    }
}

/// One update. A `MarketDataUpdate` goes `type` first, so a consumer knows it
/// before reading its body; the hand-written kinds keep their keys sorted.
struct Update<'a>(&'a LiveMarketDataUpdate);

impl Serialize for Update<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            LiveMarketDataUpdate::Update(update) => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("type", "MarketDataUpdate")?;
                map.serialize_entry("update", update)?;
                map.end()
            }
            LiveMarketDataUpdate::BookSnapshot { bids, asks } => {
                let mut map = serializer.serialize_map(Some(3))?;
                map.serialize_entry("asks", &Levels(asks))?;
                map.serialize_entry("bids", &Levels(bids))?;
                map.serialize_entry("type", "BookSnapshot")?;
                map.end()
            }
            LiveMarketDataUpdate::BookDelta {
                side,
                price,
                qty_before,
                qty_after,
                level,
            } => {
                let mut map = serializer.serialize_map(None)?;
                if let Some(level) = level {
                    map.serialize_entry("level", level)?;
                }
                map.serialize_entry("price", price)?;
                map.serialize_entry("qty_after", qty_after)?;
                if let Some(qty_before) = qty_before {
                    map.serialize_entry("qty_before", qty_before)?;
                }
                map.serialize_entry("side", side.as_str())?;
                map.serialize_entry("type", "BookDelta")?;
                map.end()
            }
            LiveMarketDataUpdate::Trade {
                side,
                price,
                quantity,
                trade_id,
            } => {
                let mut map = serializer.serialize_map(None)?;
                map.serialize_entry("price", price)?;
                map.serialize_entry("quantity", quantity)?;
                map.serialize_entry("side", side.as_str())?;
                if let Some(trade_id) = trade_id {
                    map.serialize_entry("trade_id", trade_id)?;
                }
                map.serialize_entry("type", "Trade")?;
                map.end()
            }
            LiveMarketDataUpdate::Status { message } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("message", message)?;
                map.serialize_entry("type", "Status")?;
                map.end()
            }
        }
    }
}

struct Levels<'a>(&'a [LiveBookLevel]);

impl Serialize for Levels<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut levels = serializer.serialize_seq(Some(self.0.len()))?;
        for level in self.0 {
            levels.serialize_element(&Level(level))?;
        }
        levels.end()
    }
}

struct Level<'a>(&'a LiveBookLevel);

impl Serialize for Level<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let level = self.0;
        let mut map = serializer.serialize_map(None)?;
        if let Some(order_count) = &level.order_count {
            map.serialize_entry("order_count", order_count)?;
        }
        map.serialize_entry("price", &level.price)?;
        map.serialize_entry("quantity", &level.quantity)?;
        map.end()
    }
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use super::*;
    use algo_mm_feed::{BookUpdate, MultiLevelBookUpdate};
    use rand::{Rng, SeedableRng, rngs::StdRng};

    /// The encoder this module replaced, kept verbatim as the reference.
    mod legacy {
        use super::super::super::*;
        use serde_json::{Value as JsonValue, json};

        pub(super) fn encode(
            meta: LiveEnvelopeMeta,
            updates: Vec<LiveMarketDataUpdate>,
        ) -> Vec<u8> {
            serde_json::to_vec(&wire_envelope(meta, updates)).unwrap()
        }

        /// An envelope as it goes on the wire, less its `published_ts_ns`, which
        /// [`EnvelopeBody`] appends as the envelope is written to the socket. It
        /// serializes straight to bytes: through `serde_json::Value`, a
        /// `MarketDataUpdate` costs ten times as much.
        #[derive(serde::Serialize)]
        struct WireEnvelope {
            schema_version: u32,
            feed_id: String,
            exchange: String,
            instrument: String,
            market_type: Option<String>,
            channel: String,
            publisher_sequence: u64,
            publisher_session_id: String,
            packet_type: &'static str,
            event_ts_ns: u64,
            received_ts_ns: u64,
            normalized_ts_ns: u64,
            source: JsonValue,
            updates: Vec<WireUpdate>,
        }

        #[derive(serde::Serialize)]
        #[serde(untagged)]
        enum WireUpdate {
            Update {
                #[serde(rename = "type")]
                update_type: &'static str,
                update: Box<MarketDataUpdate>,
            },
            Json(JsonValue),
        }

        fn wire_envelope(
            meta: LiveEnvelopeMeta,
            updates: Vec<LiveMarketDataUpdate>,
        ) -> WireEnvelope {
            let mut source = serde_json::Map::new();
            if let Some(source_sequence) = meta.source_sequence {
                source.insert("source_sequence".to_string(), json!(source_sequence));
            }
            let feed_instrument = envelope_instrument_id(&meta.exchange, &meta.instrument);
            WireEnvelope {
                schema_version: 1,
                feed_id: format!("{}.{}", feed_instrument, meta.channel),
                exchange: meta.exchange.to_ascii_uppercase(),
                instrument: meta.instrument,
                market_type: meta.market_type,
                channel: meta.channel,
                publisher_sequence: meta.publisher_sequence,
                publisher_session_id: meta.publisher_session_id,
                packet_type: "Data",
                event_ts_ns: meta.event_ts_ns,
                received_ts_ns: meta.received_ts_ns,
                normalized_ts_ns: meta.normalized_ts_ns,
                source: JsonValue::Object(source),
                updates: updates.into_iter().map(wire_update).collect(),
            }
        }

        fn wire_update(update: LiveMarketDataUpdate) -> WireUpdate {
            let value = match update {
                LiveMarketDataUpdate::Update(update) => {
                    return WireUpdate::Update {
                        update_type: "MarketDataUpdate",
                        update,
                    };
                }
                LiveMarketDataUpdate::BookSnapshot { bids, asks } => json!({
                    "type": "BookSnapshot",
                    "bids": bids.into_iter().map(level_json).collect::<Vec<_>>(),
                    "asks": asks.into_iter().map(level_json).collect::<Vec<_>>(),
                }),
                LiveMarketDataUpdate::BookDelta {
                    side,
                    price,
                    qty_before,
                    qty_after,
                    level,
                } => {
                    let mut value = serde_json::Map::new();
                    value.insert("type".to_string(), json!("BookDelta"));
                    value.insert("side".to_string(), json!(side.as_str()));
                    value.insert("price".to_string(), json!(price));
                    if let Some(qty_before) = qty_before {
                        value.insert("qty_before".to_string(), json!(qty_before));
                    }
                    value.insert("qty_after".to_string(), json!(qty_after));
                    if let Some(level) = level {
                        value.insert("level".to_string(), json!(level));
                    }
                    JsonValue::Object(value)
                }
                LiveMarketDataUpdate::Trade {
                    side,
                    price,
                    quantity,
                    trade_id,
                } => {
                    let mut value = serde_json::Map::new();
                    value.insert("type".to_string(), json!("Trade"));
                    value.insert("side".to_string(), json!(side.as_str()));
                    value.insert("price".to_string(), json!(price));
                    value.insert("quantity".to_string(), json!(quantity));
                    if let Some(trade_id) = trade_id {
                        value.insert("trade_id".to_string(), json!(trade_id));
                    }
                    JsonValue::Object(value)
                }
                LiveMarketDataUpdate::Status { message } => json!({
                    "type": "Status",
                    "message": message,
                }),
            };
            WireUpdate::Json(value)
        }

        fn level_json(level: LiveBookLevel) -> JsonValue {
            let mut value = json!({ "price": level.price, "quantity": level.quantity });
            if let Some(order_count) = level.order_count {
                value["order_count"] = json!(order_count);
            }
            value
        }
    }

    fn encode(meta: &LiveEnvelopeMeta, updates: &[LiveMarketDataUpdate]) -> Vec<u8> {
        let mut out = Vec::new();
        write_envelope(&Header::new(meta), &Fields::from(meta), updates, &mut out).unwrap();
        out
    }

    fn float(rng: &mut StdRng) -> f64 {
        match rng.random_range(0..8) {
            0 => 0.0,
            1 => -0.0,
            2 => f64::NAN,
            3 => f64::INFINITY,
            4 => rng.random_range(-1e-9..1e-9),
            5 => rng.random_range(-1e21..1e21),
            6 => (rng.random_range(0..10_000_000) as f64) * 0.01,
            _ => rng.random::<f64>() * 100_000.0,
        }
    }

    fn text(rng: &mut StdRng) -> String {
        const PIECES: [&str; 10] = ["BTC", "usdt", ".", "-", "\"", "\\", "\n", "é", "XYZ", ""];
        (0..rng.random_range(0..5))
            .map(|_| PIECES[rng.random_range(0..PIECES.len())])
            .collect()
    }

    fn side(rng: &mut StdRng) -> LiveSide {
        if rng.random_bool(0.5) {
            LiveSide::Buy
        } else {
            LiveSide::Sell
        }
    }

    fn levels(rng: &mut StdRng) -> Vec<LiveBookLevel> {
        (0..rng.random_range(0..4))
            .map(|_| {
                LiveBookLevel::new(float(rng), float(rng))
                    .with_order_count(rng.random_bool(0.5).then(|| rng.random()))
            })
            .collect()
    }

    fn update(rng: &mut StdRng) -> LiveMarketDataUpdate {
        match rng.random_range(0..5) {
            0 => LiveMarketDataUpdate::BookDelta {
                side: side(rng),
                price: float(rng),
                qty_before: rng.random_bool(0.5).then(|| float(rng)),
                qty_after: float(rng),
                level: rng.random_bool(0.5).then(|| rng.random()),
            },
            1 => LiveMarketDataUpdate::Trade {
                side: side(rng),
                price: float(rng),
                quantity: float(rng),
                trade_id: rng.random_bool(0.5).then(|| text(rng)),
            },
            2 => LiveMarketDataUpdate::BookSnapshot {
                bids: levels(rng),
                asks: levels(rng),
            },
            3 => LiveMarketDataUpdate::Status { message: text(rng) },
            _ => {
                let update = BookUpdate::new(
                    11,
                    if rng.random_bool(0.5) {
                        Side::Buy
                    } else {
                        Side::Sell
                    },
                    float(rng),
                    1.0,
                    2.0,
                )
                .with_level(rng.random_range(0..5));
                live_updates_from_market_data_updates(vec![
                    MarketDataUpdate::multi_level_book_update(
                        "HYPERLIQUID.BTC",
                        MultiLevelBookUpdate::new(11, vec![update]),
                    ),
                ])
                .remove(0)
            }
        }
    }

    fn meta(rng: &mut StdRng) -> LiveEnvelopeMeta {
        const EXCHANGES: [&str; 4] = ["okx", "HYPERLIQUID", "Bybit", ""];
        let exchange = EXCHANGES[rng.random_range(0..EXCHANGES.len())].to_string();
        let instrument = match rng.random_range(0..4) {
            0 => format!("{exchange}.{}", text(rng)),
            1 => format!("{}.{}", exchange.to_ascii_lowercase(), text(rng)),
            2 => exchange.clone(),
            _ => text(rng),
        };
        let mut meta = LiveEnvelopeMeta::new(
            exchange,
            instrument,
            rng.random_range(-5..i64::MAX),
            text(rng),
            rng.random(),
            rng.random(),
        );
        meta.channel = text(rng);
        if rng.random_bool(0.5) {
            meta = meta.with_market_type(text(rng));
        }
        meta.with_source_sequence(rng.random_bool(0.5).then(|| rng.random()))
    }

    /// Every envelope encodes to exactly the bytes the `serde_json::Value`
    /// encoder wrote: same keys, same order, same numbers and escapes.
    #[test]
    fn encodes_the_bytes_the_value_encoder_wrote() {
        let mut rng = StdRng::seed_from_u64(11);
        for _ in 0..20_000 {
            let meta = meta(&mut rng);
            let updates: Vec<_> = (0..rng.random_range(0..4))
                .map(|_| update(&mut rng))
                .collect();
            let expected = legacy::encode(meta.clone(), updates.clone());
            let actual = encode(&meta, &updates);
            assert_eq!(
                String::from_utf8_lossy(&actual),
                String::from_utf8_lossy(&expected),
                "{meta:?} {updates:?}"
            );
        }
    }
}
