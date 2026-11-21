//! A live envelope as it comes off the wire, parsed straight from its bytes.
//!
//! Building a `serde_json::Value` tree first and then reading it costs about
//! three times as much as the parse itself, and an update parsed out of a
//! tree is parsed twice. So the header goes into a typed struct and each
//! `MarketDataUpdate`, which every current recorder sends, deserializes
//! directly. Only the update kinds older recorders sent are buffered into a
//! `Value` for the field-by-field parser in the parent module.
use super::normalized_token;
use algo_mm_engine::MarketDataUpdate;
use serde::Deserialize;
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, Visitor};
use serde_json::{Map, Value as JsonValue};
use std::fmt;

/// An envelope's header, with its updates as `U`: `Vec<WireUpdate>` to parse
/// them, `IgnoredAny` to skip them. Every field is optional so a heartbeat,
/// which may carry no header, still parses; the caller requires what it needs.
/// The camelCase aliases are what some older publishers sent.
#[derive(Deserialize)]
pub(super) struct WireEnvelope<U> {
    #[serde(default, alias = "packetType")]
    pub packet_type: Option<String>,
    #[serde(default)]
    pub exchange: Option<String>,
    #[serde(default)]
    pub instrument: Option<String>,
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default, alias = "feedId")]
    pub feed_id: Option<String>,
    #[serde(default, alias = "publisherSequence", deserialize_with = "loose_u64")]
    pub publisher_sequence: Option<u64>,
    #[serde(default, alias = "publisherSessionId")]
    pub publisher_session_id: Option<String>,
    #[serde(default, alias = "eventTsNs", deserialize_with = "loose_u64")]
    pub event_ts_ns: Option<u64>,
    #[serde(default, alias = "receivedTsNs", deserialize_with = "loose_u64")]
    pub received_ts_ns: Option<u64>,
    #[serde(default, alias = "normalizedTsNs", deserialize_with = "loose_u64")]
    pub normalized_ts_ns: Option<u64>,
    #[serde(default, alias = "publishedTsNs", deserialize_with = "loose_u64")]
    pub published_ts_ns: Option<u64>,
    #[serde(default = "Option::default")]
    pub updates: Option<U>,
}

impl<U> WireEnvelope<U> {
    pub fn is_heartbeat(&self) -> bool {
        self.packet_type
            .as_deref()
            .is_some_and(|packet_type| normalized_token(packet_type) == "heartbeat")
    }
}

/// One entry of an envelope's `updates`.
pub(super) enum WireUpdate {
    /// A `MarketDataUpdate` sent whole, parsed without an intermediate tree.
    Update(Box<MarketDataUpdate>),
    /// Any other update kind, for the field-by-field parser.
    Legacy(JsonValue),
}

impl<'de> Deserialize<'de> for WireUpdate {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(WireUpdateVisitor)
    }
}

struct WireUpdateVisitor;

impl<'de> Visitor<'de> for WireUpdateVisitor {
    type Value = WireUpdate;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a market data update object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<WireUpdate, A::Error> {
        let mut object = Map::new();
        let Some(first_key) = map.next_key::<String>()? else {
            return Ok(WireUpdate::Legacy(JsonValue::Object(object)));
        };
        let first_value: JsonValue = map.next_value()?;
        // Publishers write `type` first, so a `MarketDataUpdate` is known
        // before its body is read and goes straight to its own type. An
        // update in any other order still parses, through the legacy path.
        let is_market_data_update = first_key == "type"
            && first_value
                .as_str()
                .is_some_and(|kind| normalized_token(kind) == "marketdataupdate");
        if is_market_data_update {
            let mut update = None;
            while let Some(key) = map.next_key::<UpdateKey>()? {
                match key {
                    UpdateKey::Update => update = Some(map.next_value::<MarketDataUpdate>()?),
                    UpdateKey::Other => {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
            }
            return update
                .map(|update| WireUpdate::Update(Box::new(update)))
                .ok_or_else(|| de::Error::custom("MarketDataUpdate is missing its update"));
        }
        object.insert(first_key, first_value);
        while let Some((key, value)) = map.next_entry::<String, JsonValue>()? {
            object.insert(key, value);
        }
        Ok(WireUpdate::Legacy(JsonValue::Object(object)))
    }
}

/// A key of a `MarketDataUpdate` entry, matched without allocating.
enum UpdateKey {
    Update,
    Other,
}

impl<'de> Deserialize<'de> for UpdateKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl Visitor<'_> for KeyVisitor {
            type Value = UpdateKey;
            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a field name")
            }
            fn visit_str<E: de::Error>(self, key: &str) -> Result<UpdateKey, E> {
                Ok(if key == "update" {
                    UpdateKey::Update
                } else {
                    UpdateKey::Other
                })
            }
        }
        deserializer.deserialize_identifier(KeyVisitor)
    }
}

/// An unsigned integer sent as a JSON number or a decimal string, as the
/// field-by-field parser has always accepted. A field that is present must
/// hold one; `null` is an error, not a missing value.
fn loose_u64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    struct LooseU64;
    impl Visitor<'_> for LooseU64 {
        type Value = u64;
        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("an unsigned integer or a decimal string")
        }
        fn visit_u64<E: de::Error>(self, value: u64) -> Result<u64, E> {
            Ok(value)
        }
        fn visit_i64<E: de::Error>(self, value: i64) -> Result<u64, E> {
            u64::try_from(value).map_err(|_| E::custom(format!("{value} is not a u64")))
        }
        fn visit_str<E: de::Error>(self, value: &str) -> Result<u64, E> {
            value
                .parse()
                .map_err(|_| E::custom(format!("invalid u64 {value}")))
        }
    }
    deserializer.deserialize_any(LooseU64).map(Some)
}
