pub mod build_info;
pub mod fees;
pub mod strategy_subjects;
pub mod venue_capabilities;

use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Venue IDs renamed after data was recorded under the old name, as
/// `(old, new)`. Archived segments, sidecars, configs, and database rows keep
/// the old name, so every instrument and feed ID is read through
/// [`canonical_id`], which rewrites an old venue prefix to the new one.
pub const RENAMED_VENUES: &[(&str, &str)] = &[("KURU", "KURU1")];

/// `value` with a renamed venue prefix (`KURU.MONUSDC`) rewritten to its
/// current name (`KURU1.MONUSDC`); any other value unchanged.
pub fn canonical_id(value: &str) -> std::borrow::Cow<'_, str> {
    for (old, new) in RENAMED_VENUES {
        if let Some(rest) = value.strip_prefix(old) {
            if rest.starts_with('.') {
                return std::borrow::Cow::Owned(format!("{new}{rest}"));
            }
        }
    }
    std::borrow::Cow::Borrowed(value)
}

/// The name persisted data uses for `venue`: `KURU` for `KURU1`. Archive
/// paths, catalogs, and live subjects keep the old name.
pub fn persisted_venue(venue: &str) -> &str {
    RENAMED_VENUES
        .iter()
        .find(|(_, new)| *new == venue)
        .map_or(venue, |(old, _)| old)
}

/// Spot quote currencies that end in `P`, so a spot pair quoted in one
/// (`BINANCE.BTCGBP`) would otherwise read as a perp.
const SPOT_QUOTES_ENDING_IN_P: &[&str] = &["GBP"];

/// Whether `symbol`, the part of an instrument ID after the venue
/// (`BTCUSDTP` in `BINANCE.BTCUSDTP`), names a perp. Naming rules end a
/// perp's symbol in `P`, but on a venue that names spot by the raw pair
/// (Binance, Bybit) a spot pair quoted in a currency ending in `P` does too;
/// those are spot.
pub fn is_perp_symbol(symbol: &str) -> bool {
    symbol.ends_with('P')
        && !SPOT_QUOTES_ENDING_IN_P
            .iter()
            .any(|quote| symbol.ends_with(quote))
}

fn keep_id(value: &str) -> std::borrow::Cow<'_, str> {
    std::borrow::Cow::Borrowed(value)
}

macro_rules! id_type {
    ($name:ident) => {
        id_type!($name, keep_id);
    };
    ($name:ident, $normalize:path) => {
        /// Shared, so cloning one copies a pointer: books and signal
        /// snapshots clone ids on every update.
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(Arc<str>);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self::from(value.into())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                match $normalize(&value) {
                    std::borrow::Cow::Borrowed(_) => Self(Arc::from(value)),
                    std::borrow::Cow::Owned(renamed) => Self(Arc::from(renamed)),
                }
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(Arc::from($normalize(value).as_ref()))
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                String::deserialize(deserializer).map(Self::from)
            }
        }
    };
}

id_type!(ExchangeId);
id_type!(InstrumentId, canonical_id);
id_type!(FeedId, canonical_id);
id_type!(SignalId);
id_type!(ActorId);
id_type!(StrategyId);
id_type!(OrderId);
id_type!(InternalOrderId);
id_type!(VenueOrderId);

/// Event timestamp in nanoseconds since the Unix epoch.
pub type Timestamp = u64;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionLifecycleTimestamps {
    pub source_event_ts: Option<Timestamp>,
    pub feed_receive_ts: Option<Timestamp>,
    pub packet_publish_ts: Option<Timestamp>,
    pub packet_receive_ts: Option<Timestamp>,
    pub decision_ts: Option<Timestamp>,
    pub action_enqueue_ts: Option<Timestamp>,
    pub rpc_submit_start_ts: Option<Timestamp>,
    pub rpc_submit_done_ts: Option<Timestamp>,
    pub receipt_poll_start_ts: Option<Timestamp>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseLifecycleTimestamps {
    pub receipt_observed_ts: Option<Timestamp>,
    pub chain_block_ts: Option<Timestamp>,
    pub response_apply_ts: Option<Timestamp>,
    pub latest_market_data_source_ts_seen: Option<Timestamp>,
    pub latest_market_data_receive_ts_seen: Option<Timestamp>,
}

pub fn wall_timestamp_ns() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is before Unix epoch")
        .as_nanos()
        .min(u128::from(Timestamp::MAX)) as Timestamp
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    /// The snake_case name, matching the serde encoding.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    Limit,
    Ioc,
}

impl OrderType {
    /// The snake_case name, matching the serde encoding.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Limit => "limit",
            Self::Ioc => "ioc",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForce {
    Gtc,
    Ioc,
}

impl TimeInForce {
    /// The snake_case name, matching the serde encoding.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gtc => "gtc",
            Self::Ioc => "ioc",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: f64,
    pub quantity: f64,
}

impl BookLevel {
    pub fn new(price: f64, quantity: f64) -> Self {
        Self { price, quantity }
    }
}

/// A book as the strategy prices against it.
///
/// The levels are shared rather than owned: a feed hands out the side it
/// already holds, so building one of these is a pair of reference counts
/// instead of a copy of the whole book.
#[derive(Clone, Debug, PartialEq)]
pub struct BookEvent {
    pub instrument: InstrumentId,
    pub bids: Arc<Vec<BookLevel>>,
    pub asks: Arc<Vec<BookLevel>>,
}

impl BookEvent {
    pub fn new(
        instrument: impl Into<InstrumentId>,
        bids: impl Into<Vec<BookLevel>>,
        asks: impl Into<Vec<BookLevel>>,
    ) -> Self {
        Self::from_shared(instrument, Arc::new(bids.into()), Arc::new(asks.into()))
    }

    /// Takes the sides as they already rest, without copying them.
    pub fn from_shared(
        instrument: impl Into<InstrumentId>,
        bids: Arc<Vec<BookLevel>>,
        asks: Arc<Vec<BookLevel>>,
    ) -> Self {
        Self {
            instrument: instrument.into(),
            bids,
            asks,
        }
    }

    pub fn best_bid(&self) -> Option<BookLevel> {
        self.bids.first().copied()
    }

    pub fn best_ask(&self) -> Option<BookLevel> {
        self.asks.first().copied()
    }

    /// Best bid above best ask: a book no venue can have, so it is wrong.
    pub fn is_crossed(&self) -> bool {
        matches!(
            (self.best_bid(), self.best_ask()),
            (Some(bid), Some(ask)) if bid.price > ask.price
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TradeEvent {
    pub instrument: InstrumentId,
    pub price: f64,
    pub quantity: f64,
}

impl TradeEvent {
    pub fn new(instrument: impl Into<InstrumentId>, price: f64, quantity: f64) -> Self {
        Self {
            instrument: instrument.into(),
            price,
            quantity,
        }
    }
}

#[cfg(test)]
mod is_perp_symbol_tests {
    use super::is_perp_symbol;

    #[test]
    fn a_trailing_p_names_a_perp_unless_it_ends_a_spot_quote() {
        for (symbol, perp) in [
            ("BTCUSDTP", true),
            ("BTCUSDCP", true),
            ("XYZ.TSLAUSDCP", true),
            ("MONAUSDP", true),
            ("BTCUSDT", false),
            ("HYPEUSDC", false),
            ("BTCGBP", false),
        ] {
            assert_eq!(is_perp_symbol(symbol), perp, "{symbol}");
        }
    }
}

#[cfg(test)]
mod canonical_id_tests {
    use super::*;

    #[test]
    fn a_renamed_venue_prefix_reads_as_its_new_name() {
        assert_eq!(InstrumentId::from("KURU.MONUSDC").as_str(), "KURU1.MONUSDC");
        assert_eq!(InstrumentId::new("KURU.MONUSDC".to_string()).as_str(), "KURU1.MONUSDC");
        assert_eq!(FeedId::from("KURU.MONUSDC.default").as_str(), "KURU1.MONUSDC.default");
        let parsed: InstrumentId = serde_json::from_str("\"KURU.MONUSDC\"").unwrap();
        assert_eq!(parsed, InstrumentId::from("KURU1.MONUSDC"));
    }

    #[test]
    fn other_ids_are_unchanged() {
        for id in ["KURU1.MONUSDC", "KURU2.MONUSDC", "KURUX.MONUSDC", "COINBASE.MONUSD", "KURU"] {
            assert_eq!(InstrumentId::from(id).as_str(), id);
        }
        assert_eq!(SignalId::from("KURU.MONUSDC").as_str(), "KURU.MONUSDC");
    }
}
