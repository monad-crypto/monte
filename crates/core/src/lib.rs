pub mod build_info;

use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

macro_rules! id_type {
    ($name:ident) => {
        /// Shared, so cloning one copies a pointer: books and signal
        /// snapshots clone ids on every update.
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(Arc<str>);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self(Arc::from(value.into()))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(Arc::from(value))
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(Arc::from(value))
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
id_type!(InstrumentId);
id_type!(FeedId);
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    Limit,
    Ioc,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForce {
    Gtc,
    Ioc,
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
