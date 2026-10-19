use algo_mm_core::{
    ActionLifecycleTimestamps, ClientOrderId, InstrumentId, OrderType, ResponseLifecycleTimestamps,
    Side, TimeInForce, Timestamp, VenueOrderId,
};
use algo_mm_execution::{
    BatchSendError, CancelOrderRequest, ExecutionError, ExecutionVenue, FillLiquidity,
    ModifyOrderRequest, OrderEvent, OrderRequest, SubmitOrderRequest, TimedActionLifecycle,
    TimedOrderEvent,
};
use algo_mm_feed::{BookUpdate, Feed, FeedBookLevel, TradeUpdate};
use futures_util::{SinkExt, StreamExt};
use k256::ecdsa::SigningKey;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha3::{Digest, Keccak256};
use std::collections::{BTreeMap, VecDeque};
use std::env;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

mod batch;
#[cfg(test)]
mod batch_send_tests;
mod revert;
mod sync_send;
pub mod v2;

pub const DEFAULT_KURU_REST_BASE_URL: &str = "https://exchange.kuru.io";
pub const DEFAULT_KURU_WEBSOCKET_URL: &str = "wss://ws.kuru.io/ws";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KuruMarket {
    pub instrument: InstrumentId,
    pub market_address: String,
    pub symbol: String,
}

impl KuruMarket {
    pub fn new(instrument: impl Into<InstrumentId>, market_address: impl Into<String>) -> Self {
        let instrument = instrument.into();
        let symbol = instrument.as_str().to_owned();
        Self {
            instrument,
            market_address: market_address.into(),
            symbol,
        }
    }

    pub fn with_symbol(
        instrument: impl Into<InstrumentId>,
        market_address: impl Into<String>,
        symbol: impl Into<String>,
    ) -> Self {
        Self {
            instrument: instrument.into(),
            market_address: market_address.into(),
            symbol: symbol.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KuruBookState {
    Proposed,
    Voted,
    Finalized,
    #[default]
    Committed,
}

impl KuruBookState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Proposed => "proposed",
            Self::Voted => "voted",
            Self::Finalized => "finalized",
            Self::Committed => "committed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KuruDepthSnapshotRequest {
    pub symbol: String,
    pub limit: u16,
    pub state: KuruBookState,
}

impl KuruDepthSnapshotRequest {
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            limit: 100,
            state: KuruBookState::Committed,
        }
    }

    pub fn with_limit(mut self, limit: u16) -> Result<Self, KuruMarketDataClientError> {
        validate_depth_limit(limit)?;
        self.limit = limit;
        Ok(self)
    }

    pub fn with_state(mut self, state: KuruBookState) -> Self {
        self.state = state;
        self
    }

    pub fn for_market(market: &KuruMarket) -> Self {
        Self::new(market.symbol.clone())
    }

    pub fn rest_symbol(&self) -> String {
        self.symbol.to_ascii_uppercase()
    }

    pub fn query_params(&self) -> [(&'static str, String); 3] {
        [
            ("symbol", self.rest_symbol()),
            ("limit", self.limit.to_string()),
            ("state", self.state.as_str().to_owned()),
        ]
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KuruWebSocketSubscription {
    Depth {
        symbol: String,
    },
    DepthForState {
        symbol: String,
        state: KuruBookState,
    },
    Trade {
        symbol: String,
    },
}

impl KuruWebSocketSubscription {
    pub fn depth(symbol: impl Into<String>) -> Self {
        Self::Depth {
            symbol: symbol.into(),
        }
    }

    pub fn depth_for_state(symbol: impl Into<String>, state: KuruBookState) -> Self {
        Self::DepthForState {
            symbol: symbol.into(),
            state,
        }
    }

    pub fn trade(symbol: impl Into<String>) -> Self {
        Self::Trade {
            symbol: symbol.into(),
        }
    }

    pub fn stream_name(&self) -> String {
        match self {
            Self::Depth { symbol } => format!("{}@depth", websocket_symbol(symbol)),
            Self::DepthForState { symbol, state } => {
                format!("{}@depth@{}", websocket_symbol(symbol), state.as_str())
            }
            Self::Trade { symbol } => format!("{}@trade", websocket_symbol(symbol)),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KuruWebSocketControlMessage {
    pub method: String,
    pub params: Vec<String>,
    pub id: u64,
}

impl KuruWebSocketControlMessage {
    pub fn subscribe(subscriptions: &[KuruWebSocketSubscription], id: u64) -> Self {
        Self {
            method: "SUBSCRIBE".to_owned(),
            params: subscriptions
                .iter()
                .map(KuruWebSocketSubscription::stream_name)
                .collect(),
            id,
        }
    }

    pub fn unsubscribe(subscriptions: &[KuruWebSocketSubscription], id: u64) -> Self {
        Self {
            method: "UNSUBSCRIBE".to_owned(),
            params: subscriptions
                .iter()
                .map(KuruWebSocketSubscription::stream_name)
                .collect(),
            id,
        }
    }

    pub fn to_json(&self) -> Result<String, KuruMarketDataClientError> {
        Ok(serde_json::to_string(self)?)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruLimitOrderRequest {
    pub timestamp: Timestamp,
    pub client_order_id: ClientOrderId,
    pub instrument: InstrumentId,
    pub market_address: String,
    pub side: Side,
    pub is_buy: bool,
    pub price: f64,
    pub size: f64,
    pub post_only: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruIocOrderRequest {
    pub timestamp: Timestamp,
    pub client_order_id: ClientOrderId,
    pub instrument: InstrumentId,
    pub market_address: String,
    pub side: Side,
    pub is_buy: bool,
    pub limit_price: f64,
    pub base_quantity: f64,
    pub size: f64,
    pub min_amount_out: f64,
    pub fill_or_kill: bool,
    pub is_margin: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KuruCancelOrderRequest {
    pub timestamp: Timestamp,
    pub client_order_id: ClientOrderId,
    pub venue_order_id: VenueOrderId,
    pub instrument: InstrumentId,
    pub market_address: String,
    pub side: Side,
    pub is_buy: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruModifyOrderRequest {
    pub timestamp: Timestamp,
    pub client_order_id: ClientOrderId,
    pub venue_order_id: VenueOrderId,
    pub instrument: InstrumentId,
    pub market_address: String,
    pub side: Side,
    pub is_buy: bool,
    pub price: f64,
    pub size: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum KuruOrderEvent {
    Accepted {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        transaction_hash: Option<String>,
    },
    Rejected {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        reason: String,
        transaction_hash: Option<String>,
    },
    CancelAccepted {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        transaction_hash: Option<String>,
    },
    CancelRejected {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        reason: String,
        transaction_hash: Option<String>,
    },
    ModifyAccepted {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        price: f64,
        quantity: f64,
        transaction_hash: Option<String>,
    },
    ModifyRejected {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        reason: String,
        transaction_hash: Option<String>,
    },
    Filled {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        fill_id: String,
        side: Side,
        price: f64,
        quantity: f64,
        fee_quote: f64,
    },
    Expired {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        transaction_hash: Option<String>,
    },
}

impl KuruOrderEvent {
    /// The action this event answers.
    pub fn client_order_id(&self) -> &ClientOrderId {
        match self {
            Self::Accepted {
                client_order_id, ..
            }
            | Self::Rejected {
                client_order_id, ..
            }
            | Self::CancelAccepted {
                client_order_id, ..
            }
            | Self::CancelRejected {
                client_order_id, ..
            }
            | Self::ModifyAccepted {
                client_order_id, ..
            }
            | Self::ModifyRejected {
                client_order_id, ..
            }
            | Self::Filled {
                client_order_id, ..
            }
            | Self::Expired {
                client_order_id, ..
            } => client_order_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct TimedKuruOrderEvent {
    pub event: KuruOrderEvent,
    pub timing: ResponseLifecycleTimestamps,
}

impl TimedKuruOrderEvent {
    pub fn new(event: KuruOrderEvent, timing: ResponseLifecycleTimestamps) -> Self {
        Self { event, timing }
    }

    pub fn untimed(event: KuruOrderEvent) -> Self {
        Self {
            event,
            timing: ResponseLifecycleTimestamps::default(),
        }
    }
}

pub type KuruBookLevels = Vec<(String, String)>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruDepthSnapshot {
    #[serde(rename = "lastUpdateId")]
    pub last_update_id: u64,
    #[serde(rename = "E")]
    pub event_time_ms: u64,
    #[serde(rename = "T")]
    pub block_time_s: u64,
    pub bids: KuruBookLevels,
    pub asks: KuruBookLevels,
}

impl KuruDepthSnapshot {
    pub fn to_feed(&self, market: &KuruMarket) -> Result<Feed, KuruMarketDataError> {
        Ok(Feed::from_levels(
            market.instrument.clone(),
            parse_levels(Side::Buy, &self.bids)?,
            parse_levels(Side::Sell, &self.asks)?,
        ))
    }

    pub fn apply_to_feed(
        &self,
        market: &KuruMarket,
        feed: &mut Feed,
    ) -> Result<Vec<BookUpdate>, KuruMarketDataError> {
        if feed.instrument() != &market.instrument {
            return Err(KuruMarketDataError::UnsupportedInstrument {
                expected: market.instrument.clone(),
                actual: feed.instrument().clone(),
            });
        }

        let timestamp = self.timestamp();
        let mut updates = Vec::with_capacity(self.bids.len() + self.asks.len());
        for (price, quantity) in parse_price_quantities(Side::Buy, &self.bids)? {
            updates.push(feed.update_level_quantity(timestamp, Side::Buy, price, quantity));
        }
        for (price, quantity) in parse_price_quantities(Side::Sell, &self.asks)? {
            updates.push(feed.update_level_quantity(timestamp, Side::Sell, price, quantity));
        }
        Ok(updates)
    }

    pub fn timestamp(&self) -> Timestamp {
        millis_to_timestamp(self.event_time_ms)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruDepthUpdate {
    #[serde(rename = "e")]
    pub event_type: String,
    #[serde(rename = "E")]
    pub event_time_ms: u64,
    #[serde(rename = "T")]
    pub block_time_s: u64,
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "U")]
    pub first_update_id: u64,
    #[serde(rename = "u")]
    pub final_update_id: u64,
    #[serde(rename = "b")]
    pub bids: KuruBookLevels,
    #[serde(rename = "a")]
    pub asks: KuruBookLevels,
}

impl KuruDepthUpdate {
    pub fn timestamp(&self) -> Timestamp {
        millis_to_timestamp(self.event_time_ms)
    }

    pub fn apply_to_feed(
        &self,
        market: &KuruMarket,
        feed: &mut Feed,
    ) -> Result<Vec<BookUpdate>, KuruMarketDataError> {
        ensure_depth_update_event_type(&self.event_type)?;
        ensure_symbol(&self.symbol, market)?;
        if feed.instrument() != &market.instrument {
            return Err(KuruMarketDataError::UnsupportedInstrument {
                expected: market.instrument.clone(),
                actual: feed.instrument().clone(),
            });
        }

        let timestamp = self.timestamp();
        let mut updates = Vec::with_capacity(self.bids.len() + self.asks.len());
        for (price, quantity) in parse_price_quantities(Side::Buy, &self.bids)? {
            updates.push(feed.update_level_quantity(timestamp, Side::Buy, price, quantity));
        }
        for (price, quantity) in parse_price_quantities(Side::Sell, &self.asks)? {
            updates.push(feed.update_level_quantity(timestamp, Side::Sell, price, quantity));
        }
        Ok(updates)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruTradeStreamUpdate {
    #[serde(rename = "e")]
    pub event_type: String,
    #[serde(rename = "E")]
    pub event_time_ms: u64,
    #[serde(rename = "T")]
    pub block_time_s: u64,
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "t")]
    pub trade_id: String,
    #[serde(rename = "p")]
    pub price: String,
    #[serde(rename = "q")]
    pub quantity: String,
    #[serde(rename = "b")]
    pub block_number: u64,
    #[serde(rename = "m")]
    pub buyer_is_maker: bool,
    #[serde(rename = "M")]
    pub ignored: bool,
}

impl KuruTradeStreamUpdate {
    pub fn timestamp(&self) -> Timestamp {
        millis_to_timestamp(self.event_time_ms)
    }

    pub fn to_trade_update(
        &self,
        mode: KuruTradeSideMode,
    ) -> Result<TradeUpdate, KuruMarketDataError> {
        ensure_trade_event_type(&self.event_type)?;
        let maker_side = if self.buyer_is_maker {
            Side::Buy
        } else {
            Side::Sell
        };
        let side = match mode {
            KuruTradeSideMode::MakerOrder => maker_side,
            KuruTradeSideMode::Taker => opposite_side(maker_side),
        };

        Ok(TradeUpdate::new(
            self.timestamp(),
            side,
            parse_finite_positive("price", &self.price, None)?,
            parse_finite_positive("quantity", &self.quantity, Some(side))?,
        ))
    }

    pub fn to_trade_update_for_market(
        &self,
        market: &KuruMarket,
        mode: KuruTradeSideMode,
    ) -> Result<TradeUpdate, KuruMarketDataError> {
        ensure_symbol(&self.symbol, market)?;
        self.to_trade_update(mode)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruOrderBookTradeEvent {
    pub timestamp_ms: u64,
    pub order_id: VenueOrderId,
    pub market_address: String,
    pub maker: String,
    pub taker: String,
    pub origin: String,
    pub is_buy: bool,
    pub price: String,
    pub updated_size: String,
    pub filled_size: String,
}

impl KuruOrderBookTradeEvent {
    pub fn to_trade_update(
        &self,
        mode: KuruTradeSideMode,
    ) -> Result<TradeUpdate, KuruMarketDataError> {
        let maker_side = is_buy_to_side(self.is_buy);
        let side = match mode {
            KuruTradeSideMode::MakerOrder => maker_side,
            KuruTradeSideMode::Taker => opposite_side(maker_side),
        };

        Ok(TradeUpdate::new(
            millis_to_timestamp(self.timestamp_ms),
            side,
            parse_finite_positive("price", &self.price, None)?,
            parse_finite_positive("filled_size", &self.filled_size, Some(side))?,
        ))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KuruTradeSideMode {
    MakerOrder,
    Taker,
}

impl From<KuruOrderEvent> for OrderEvent {
    fn from(event: KuruOrderEvent) -> Self {
        match event {
            KuruOrderEvent::Accepted {
                timestamp,
                client_order_id,
                venue_order_id,
                transaction_hash,
            } => Self::Accepted {
                timestamp,
                client_order_id,
                venue_order_id,
                transaction_hash,
            },
            KuruOrderEvent::Rejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash,
            } => Self::Rejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash,
            },
            KuruOrderEvent::CancelAccepted {
                timestamp,
                client_order_id,
                transaction_hash,
            } => Self::CancelAccepted {
                timestamp,
                client_order_id,
                transaction_hash,
            },
            KuruOrderEvent::CancelRejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash,
            } => Self::CancelRejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash,
            },
            KuruOrderEvent::ModifyAccepted {
                timestamp,
                client_order_id,
                price,
                quantity,
                transaction_hash,
            } => Self::ModifyAccepted {
                timestamp,
                client_order_id,
                price,
                quantity,
                transaction_hash,
            },
            KuruOrderEvent::ModifyRejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash,
            } => Self::ModifyRejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash,
            },
            KuruOrderEvent::Filled {
                timestamp,
                client_order_id,
                fill_id,
                side,
                price,
                quantity,
                fee_quote,
            } => Self::Filled {
                timestamp,
                client_order_id,
                fill_id,
                // Every Kuru order event comes from a receipt for a transaction
                // this client sent, so its Trade logs are our own taking.
                // Passive fills never reach here: they are derived from market
                // data, which labels them itself.
                liquidity: FillLiquidity::Aggressive,
                side,
                price,
                quantity,
                fee_quote,
            },
            KuruOrderEvent::Expired {
                timestamp,
                client_order_id,
                transaction_hash,
            } => Self::Expired {
                timestamp,
                client_order_id,
                transaction_hash,
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum KuruRequestError {
    UnsupportedInstrument {
        expected: InstrumentId,
        actual: InstrumentId,
    },
    UnsupportedSubmitShape {
        order_type: OrderType,
        time_in_force: TimeInForce,
    },
    MissingVenueOrderId {
        client_order_id: ClientOrderId,
    },
    InvalidQuantity {
        field: &'static str,
        value: f64,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum KuruMarketDataError {
    UnsupportedInstrument {
        expected: InstrumentId,
        actual: InstrumentId,
    },
    UnsupportedSymbol {
        expected: String,
        actual: String,
    },
    InvalidEventType {
        expected: &'static str,
        actual: String,
    },
    InvalidLevel {
        side: Option<Side>,
        field: &'static str,
        value: String,
    },
}

#[derive(Debug)]
pub enum KuruMarketDataClientError {
    Http(Box<reqwest::Error>),
    WebSocket(Box<tokio_tungstenite::tungstenite::Error>),
    Json(Box<serde_json::Error>),
    MarketData(KuruMarketDataError),
    InvalidRequest(String),
    Protocol(String),
}

impl fmt::Display for KuruMarketDataClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(error) => error.fmt(f),
            Self::WebSocket(error) => error.fmt(f),
            Self::Json(error) => error.fmt(f),
            Self::MarketData(error) => error.fmt(f),
            Self::InvalidRequest(message) => {
                write!(f, "invalid Kuru market-data request: {message}")
            }
            Self::Protocol(message) => write!(f, "Kuru market-data protocol error: {message}"),
        }
    }
}

impl std::error::Error for KuruMarketDataClientError {}

impl From<reqwest::Error> for KuruMarketDataClientError {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(Box::new(error))
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for KuruMarketDataClientError {
    fn from(error: tokio_tungstenite::tungstenite::Error) -> Self {
        Self::WebSocket(Box::new(error))
    }
}

impl From<serde_json::Error> for KuruMarketDataClientError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(Box::new(error))
    }
}

impl From<KuruMarketDataError> for KuruMarketDataClientError {
    fn from(error: KuruMarketDataError) -> Self {
        Self::MarketData(error)
    }
}

impl fmt::Display for KuruMarketDataError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedInstrument { expected, actual } => {
                write!(
                    f,
                    "feed instrument {actual} does not match Kuru market instrument {expected}"
                )
            }
            Self::UnsupportedSymbol { expected, actual } => {
                write!(
                    f,
                    "payload symbol {actual} does not match Kuru market symbol {expected}"
                )
            }
            Self::InvalidEventType { expected, actual } => {
                write!(
                    f,
                    "invalid Kuru market-data event type {actual}; expected {expected}"
                )
            }
            Self::InvalidLevel { side, field, value } => {
                write!(f, "invalid Kuru market-data {field}")?;
                if let Some(side) = side {
                    write!(f, " on {side:?}")?;
                }
                write!(f, ": {value}")
            }
        }
    }
}

impl std::error::Error for KuruMarketDataError {}

impl fmt::Display for KuruRequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedInstrument { expected, actual } => {
                write!(
                    f,
                    "request instrument {actual} does not match Kuru market instrument {expected}"
                )
            }
            Self::UnsupportedSubmitShape {
                order_type,
                time_in_force,
            } => {
                write!(
                    f,
                    "unsupported Kuru submit shape: order_type={order_type:?}, time_in_force={time_in_force:?}"
                )
            }
            Self::MissingVenueOrderId { client_order_id } => {
                write!(
                    f,
                    "cannot cancel Kuru order {client_order_id} without a venue order id"
                )
            }
            Self::InvalidQuantity { field, value } => {
                write!(f, "invalid Kuru {field}: {value}")
            }
        }
    }
}

impl std::error::Error for KuruRequestError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KuruClientError {
    message: String,
}

impl KuruClientError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for KuruClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(f)
    }
}

impl std::error::Error for KuruClientError {}

pub trait KuruExecutionClient {
    fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError>;
    fn submit_ioc(&mut self, request: KuruIocOrderRequest) -> Result<(), KuruClientError>;
    fn modify_order(&mut self, request: KuruModifyOrderRequest) -> Result<(), KuruClientError>;
    fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError>;
    /// Cancel and place post-only limits together. On-chain clients send one
    /// `batchUpdate`; the default sends each order on its own.
    fn batch_update(
        &mut self,
        cancels: Vec<KuruCancelOrderRequest>,
        submits: Vec<KuruLimitOrderRequest>,
    ) -> Result<(), BatchSendError<KuruClientError>> {
        let mut sent_client_order_ids = Vec::new();
        let result = (|| {
            for cancel in cancels {
                let id = cancel.client_order_id.clone();
                self.cancel_order(cancel)?;
                sent_client_order_ids.push(id);
            }
            for submit in submits {
                let id = submit.client_order_id.clone();
                self.submit_limit(submit)?;
                sent_client_order_ids.push(id);
            }
            Ok(())
        })();
        result.map_err(|error| BatchSendError {
            error,
            sent_client_order_ids,
        })
    }
    fn poll_events(&mut self) -> Vec<KuruOrderEvent>;
    fn poll_events_with_timing(&mut self) -> Vec<TimedKuruOrderEvent> {
        self.poll_events()
            .into_iter()
            .map(TimedKuruOrderEvent::untimed)
            .collect()
    }
    fn defers_action_records_until_timing(&self) -> bool {
        false
    }
    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        Vec::new()
    }
    fn check_health(&mut self) -> Result<(), KuruClientError> {
        Ok(())
    }
    /// Orders market data saw leave the book. KURU2 frees their slots.
    fn on_venue_orders_gone(&mut self, _venue_order_ids: &[VenueOrderId]) {}
}

/// Kuru's per-order caps; the check itself is shared with every live venue.
pub type KuruExecutionLimits = algo_mm_execution::ExecutionLimits;

pub struct GuardedKuruExecutionClient<C> {
    inner: C,
    limits: KuruExecutionLimits,
}

impl<C> GuardedKuruExecutionClient<C> {
    pub fn new(inner: C, limits: KuruExecutionLimits) -> Self {
        Self { inner, limits }
    }

    pub fn limits(&self) -> KuruExecutionLimits {
        self.limits
    }

    pub fn inner(&self) -> &C {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut C {
        &mut self.inner
    }

    pub fn into_inner(self) -> C {
        self.inner
    }

    fn check_order(
        &self,
        action: &str,
        client_order_id: &ClientOrderId,
        price: f64,
        base_quantity: f64,
    ) -> Result<(), KuruClientError> {
        self.limits
            .check("Kuru", action, client_order_id, price, base_quantity)
            .map_err(KuruClientError::new)
    }
}

impl<C: KuruExecutionClient> KuruExecutionClient for GuardedKuruExecutionClient<C> {
    fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
        self.check_order(
            "limit submit",
            &request.client_order_id,
            request.price,
            request.size,
        )?;
        self.inner.submit_limit(request)
    }

    fn submit_ioc(&mut self, request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
        self.check_order(
            "IOC submit",
            &request.client_order_id,
            request.limit_price,
            request.base_quantity,
        )?;
        self.inner.submit_ioc(request)
    }

    fn modify_order(&mut self, request: KuruModifyOrderRequest) -> Result<(), KuruClientError> {
        self.check_order(
            "modify",
            &request.client_order_id,
            request.price,
            request.size,
        )?;
        self.inner.modify_order(request)
    }

    fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
        self.inner.cancel_order(request)
    }

    fn batch_update(
        &mut self,
        cancels: Vec<KuruCancelOrderRequest>,
        submits: Vec<KuruLimitOrderRequest>,
    ) -> Result<(), BatchSendError<KuruClientError>> {
        for submit in &submits {
            self.check_order(
                "limit submit",
                &submit.client_order_id,
                submit.price,
                submit.size,
            )?;
        }
        self.inner.batch_update(cancels, submits)
    }

    fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
        self.inner.poll_events()
    }

    fn poll_events_with_timing(&mut self) -> Vec<TimedKuruOrderEvent> {
        self.inner.poll_events_with_timing()
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.inner.defers_action_records_until_timing()
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.inner.poll_action_lifecycle_timestamps()
    }

    fn check_health(&mut self) -> Result<(), KuruClientError> {
        self.inner.check_health()
    }

    fn on_venue_orders_gone(&mut self, venue_order_ids: &[VenueOrderId]) {
        self.inner.on_venue_orders_gone(venue_order_ids)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct KuruOrderBookParams {
    pub price_precision: u64,
    pub size_precision: u128,
    pub base_asset_decimals: u32,
    pub quote_asset_decimals: u32,
    pub protocol: KuruProtocol,
}

/// Which Kuru contracts the market is: v1, or KURU2 with its account and
/// slot state.
#[derive(Clone, Default)]
pub enum KuruProtocol {
    #[default]
    V1,
    V2(Arc<v2::Kuru2Context>),
}

impl PartialEq for KuruProtocol {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::V1, Self::V1) => true,
            (Self::V2(a), Self::V2(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl fmt::Debug for KuruProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::V1 => f.write_str("V1"),
            Self::V2(context) => f.debug_tuple("V2").field(context).finish(),
        }
    }
}

impl KuruOrderBookParams {
    pub fn new(
        price_precision: u64,
        size_precision: u128,
        base_asset_decimals: u32,
        quote_asset_decimals: u32,
    ) -> Self {
        Self {
            price_precision,
            size_precision,
            base_asset_decimals,
            quote_asset_decimals,
            protocol: KuruProtocol::V1,
        }
    }

    fn kuru2(&self) -> Option<&v2::Kuru2Context> {
        match &self.protocol {
            KuruProtocol::V1 => None,
            KuruProtocol::V2(context) => Some(context),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KuruOnchainAction {
    SubmitLimit,
    SubmitIoc,
    Cancel,
    BatchUpdate { cancels: usize, submits: usize },
}

const KURU_SUBMIT_GAS_LIMIT: u64 = 375_000;
const KURU_CANCEL_GAS_LIMIT: u64 = 315_000;
const KURU_TRADE_TOPIC0: &str =
    "0xf16924fba1c18c108912fcacaac7450c98eb3f2d8c0a3cdf3df7066c08f21581";
const KURU_TRADE_PRICE_PRECISION: f64 = 1_000_000_000_000_000_000.0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KuruTransactionRequest {
    pub timestamp: Timestamp,
    pub client_order_id: ClientOrderId,
    pub action: KuruOnchainAction,
    pub to: String,
    pub data: Vec<u8>,
    pub value: u128,
    /// Overrides the limit derived from `action`, for calls priced per op.
    pub gas_limit: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KuruTransactionLog {
    pub address: String,
    pub topic0: String,
    pub data: Vec<u8>,
    pub log_index: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KuruTransactionReceipt {
    pub tx_hash: String,
    pub timestamp: Timestamp,
    pub receipt_poll_start_ts: Timestamp,
    pub chain_block_ts: Option<Timestamp>,
    pub success: bool,
    pub logs: Vec<KuruTransactionLog>,
}

const KURU_ASYNC_COMMAND_QUEUE_CAPACITY: usize = 4096;
const KURU_ASYNC_RECEIPT_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// How long a transaction may sit unconfirmed before the poller gives up on it.
/// A send that never lands must surface: without this the poller would retry it
/// forever while `check_health` stayed green.
const KURU_RECEIPT_POLL_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingKuruTransactionRequest {
    request: KuruTransactionRequest,
    pending: PendingKuruTransaction,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SubmittedKuruTransaction {
    tx_hash: String,
    pending: PendingKuruTransaction,
    action_timing: ActionLifecycleTimestamps,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingSubmittedKuruTransaction {
    pending: PendingKuruTransaction,
    action_timing: ActionLifecycleTimestamps,
    action_timing_sent: bool,
    /// When to stop polling and report the transaction as unconfirmed.
    poll_deadline: Instant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum KuruAsyncSendCommand {
    Send(Box<PendingKuruTransactionRequest>),
    Shutdown,
}

pub struct KuruAsyncExecutionClient {
    params: KuruOrderBookParams,
    /// Events answered without a send, such as a KURU2 cancel of an order
    /// that has already left the book.
    local_events: VecDeque<TimedKuruOrderEvent>,
    /// One timing per locally answered event. A venue that defers action
    /// records releases a record only when its action is timed, so an answer
    /// that never reaches a send thread has to time itself.
    local_action_timings: VecDeque<TimedActionLifecycle>,
    command_tx: mpsc::SyncSender<KuruAsyncSendCommand>,
    event_rx: mpsc::Receiver<TimedKuruOrderEvent>,
    action_timing_rx: mpsc::Receiver<TimedActionLifecycle>,
    fatal_rx: mpsc::Receiver<KuruClientError>,
    _send_handle: JoinHandle<()>,
    _receipt_handle: JoinHandle<()>,
}

impl KuruAsyncExecutionClient {
    pub fn new(transaction_client: KuruRpcTransactionClient, params: KuruOrderBookParams) -> Self {
        let receipt_client = transaction_client.receipt_client();
        let (command_tx, command_rx) = mpsc::sync_channel(KURU_ASYNC_COMMAND_QUEUE_CAPACITY);
        let (submitted_tx, submitted_rx) = mpsc::channel();
        let (event_tx, event_rx) = mpsc::channel();
        let (action_timing_tx, action_timing_rx) = mpsc::channel();
        let (fatal_tx, fatal_rx) = mpsc::channel();
        let receipt_params = params.clone();

        let send_handle = sync_send::spawn(
            transaction_client,
            params.clone(),
            command_rx,
            submitted_tx,
            event_tx.clone(),
            action_timing_tx.clone(),
            fatal_tx.clone(),
        );
        // Polls receipts for sends that got no answer.
        let receipt_handle = thread::Builder::new()
            .name("kuru-receipt-poll".to_owned())
            .spawn(move || {
                run_kuru_receipt_worker(
                    receipt_client,
                    receipt_params,
                    submitted_rx,
                    event_tx,
                    action_timing_tx,
                    fatal_tx,
                );
            })
            .expect("failed to spawn Kuru receipt poll worker");

        Self {
            params,
            local_events: VecDeque::new(),
            local_action_timings: VecDeque::new(),
            command_tx,
            event_rx,
            action_timing_rx,
            fatal_rx,
            _send_handle: send_handle,
            _receipt_handle: receipt_handle,
        }
    }

    fn enqueue(&self, request: PendingKuruTransactionRequest) -> Result<(), KuruClientError> {
        let command = KuruAsyncSendCommand::Send(Box::new(request));
        self.command_tx
            .try_send(command)
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => KuruClientError::new(
                    "Kuru async execution command queue is full; refusing to block strategy thread",
                ),
                mpsc::TrySendError::Disconnected(_) => {
                    KuruClientError::new("Kuru async execution send worker disconnected")
                }
            })
    }
}

impl Drop for KuruAsyncExecutionClient {
    fn drop(&mut self) {
        let _ = self.command_tx.try_send(KuruAsyncSendCommand::Shutdown);
    }
}

impl KuruAsyncExecutionClient {
    /// Answer an action without sending it, timing it so the caller does not
    /// keep holding its action record for a send that never happens.
    fn answer_locally(&mut self, event: KuruOrderEvent) {
        self.local_action_timings
            .push_back(TimedActionLifecycle::new(
                event.client_order_id().clone(),
                ActionLifecycleTimestamps::default(),
            ));
        self.local_events
            .push_back(TimedKuruOrderEvent::untimed(event));
    }

    /// Send a KURU2 packed call, answering locally whatever needs no send.
    fn enqueue_kuru2_packed(
        &mut self,
        cancels: &[KuruCancelOrderRequest],
        submits: &[KuruLimitOrderRequest],
    ) -> Result<(), KuruClientError> {
        let context = self.params.kuru2().expect("KURU2 params");
        let mut local = Vec::new();
        let request = v2::packed_transaction(&self.params, context, cancels, submits, &mut local)?;
        for event in local {
            self.answer_locally(event);
        }
        match request {
            Some(request) => self.enqueue(request),
            None => Ok(()),
        }
    }
}

impl KuruExecutionClient for KuruAsyncExecutionClient {
    fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
        if self.params.kuru2().is_some() {
            return self.enqueue_kuru2_packed(&[], std::slice::from_ref(&request));
        }
        self.enqueue(limit_order_transaction(&self.params, request)?)
    }

    fn submit_ioc(&mut self, request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
        if let Some(context) = self.params.kuru2() {
            // An order the contract would refuse is a reject, not a failed send.
            let (timestamp, client_order_id) = (request.timestamp, request.client_order_id.clone());
            return match v2::ioc_transaction(&self.params, context, request) {
                Ok(request) => self.enqueue(request),
                Err(error) => {
                    self.answer_locally(KuruOrderEvent::Rejected {
                        timestamp,
                        client_order_id,
                        reason: error.to_string(),
                        transaction_hash: None,
                    });
                    Ok(())
                }
            };
        }
        self.enqueue(ioc_order_transaction(&self.params, request)?)
    }

    fn modify_order(&mut self, request: KuruModifyOrderRequest) -> Result<(), KuruClientError> {
        Err(KuruClientError::new(format!(
            "Kuru on-chain modify is not supported for {}; use cancel-and-submit",
            request.client_order_id
        )))
    }

    fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
        if self.params.kuru2().is_some() {
            return self.enqueue_kuru2_packed(std::slice::from_ref(&request), &[]);
        }
        self.enqueue(cancel_transaction(request)?)
    }

    fn batch_update(
        &mut self,
        cancels: Vec<KuruCancelOrderRequest>,
        submits: Vec<KuruLimitOrderRequest>,
    ) -> Result<(), BatchSendError<KuruClientError>> {
        if self.params.kuru2().is_some() {
            return self
                .enqueue_kuru2_packed(&cancels, &submits)
                .map_err(Into::into);
        }
        let (timestamp, market_address) = match (cancels.first(), submits.first()) {
            (Some(cancel), _) => (cancel.timestamp, cancel.market_address.clone()),
            (None, Some(submit)) => (submit.timestamp, submit.market_address.clone()),
            (None, None) => return Ok(()),
        };
        let (data, legs) = batch::encode(&cancels, &submits, &self.params)?;
        let pending = PendingKuruTransaction::batch(legs);
        self.enqueue(PendingKuruTransactionRequest {
            request: KuruTransactionRequest {
                timestamp,
                client_order_id: pending.client_order_id.clone(),
                action: pending.action,
                to: market_address,
                data,
                value: 0,
                gas_limit: None,
            },
            pending,
        })
        .map_err(Into::into)
    }

    fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
        self.poll_events_with_timing()
            .into_iter()
            .map(|timed_event| timed_event.event)
            .collect()
    }

    fn poll_events_with_timing(&mut self) -> Vec<TimedKuruOrderEvent> {
        let mut events: Vec<TimedKuruOrderEvent> = self.local_events.drain(..).collect();
        loop {
            match self.event_rx.try_recv() {
                Ok(event) => events.push(event),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => break,
            }
        }
        events
    }

    fn defers_action_records_until_timing(&self) -> bool {
        true
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        let mut actions: Vec<TimedActionLifecycle> = self.local_action_timings.drain(..).collect();
        loop {
            match self.action_timing_rx.try_recv() {
                Ok(action) => actions.push(action),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => break,
            }
        }
        actions
    }

    fn on_venue_orders_gone(&mut self, venue_order_ids: &[VenueOrderId]) {
        if let Some(context) = self.params.kuru2() {
            context.orders_gone(
                venue_order_ids
                    .iter()
                    .filter_map(|id| id.as_str().parse::<u64>().ok()),
            );
        }
    }

    fn check_health(&mut self) -> Result<(), KuruClientError> {
        match self.fatal_rx.try_recv() {
            Ok(error) => Err(error),
            Err(mpsc::TryRecvError::Empty) => Ok(()),
            Err(mpsc::TryRecvError::Disconnected) => Err(KuruClientError::new(
                "Kuru async execution health channel disconnected",
            )),
        }
    }
}

fn run_kuru_receipt_worker(
    client: KuruRpcReceiptClient,
    params: KuruOrderBookParams,
    submitted_rx: mpsc::Receiver<SubmittedKuruTransaction>,
    event_tx: mpsc::Sender<TimedKuruOrderEvent>,
    action_timing_tx: mpsc::Sender<TimedActionLifecycle>,
    fatal_tx: mpsc::Sender<KuruClientError>,
) {
    let mut pending_by_hash = BTreeMap::new();
    let mut pending_hashes = VecDeque::new();
    let mut submitted_disconnected = false;
    loop {
        drain_submitted_kuru_transactions(
            &submitted_rx,
            &mut pending_by_hash,
            &mut pending_hashes,
            &mut submitted_disconnected,
        );

        if pending_hashes.is_empty() {
            if submitted_disconnected {
                break;
            }
            match submitted_rx.recv_timeout(KURU_ASYNC_RECEIPT_POLL_INTERVAL) {
                Ok(submitted) => {
                    pending_hashes.push_back(submitted.tx_hash.clone());
                    pending_by_hash.insert(
                        submitted.tx_hash,
                        PendingSubmittedKuruTransaction {
                            pending: submitted.pending,
                            action_timing: submitted.action_timing,
                            action_timing_sent: false,
                            poll_deadline: Instant::now() + KURU_RECEIPT_POLL_TIMEOUT,
                        },
                    );
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => submitted_disconnected = true,
            }
            continue;
        }

        let poll_count = pending_hashes.len().min(client.poll_limit());
        for _ in 0..poll_count {
            let Some(tx_hash) = pending_hashes.pop_front() else {
                break;
            };
            if !pending_by_hash.contains_key(&tx_hash) {
                continue;
            }
            let receipt_poll_start_ts = now_timestamp_ns();
            if let Some(pending) = pending_by_hash.get_mut(&tx_hash)
                && !pending.action_timing_sent
            {
                let mut action_timing = pending.action_timing;
                action_timing.receipt_poll_start_ts = Some(receipt_poll_start_ts);
                for client_order_id in pending.pending.client_order_ids() {
                    if action_timing_tx
                        .send(TimedActionLifecycle::new(client_order_id, action_timing))
                        .is_err()
                    {
                        return;
                    }
                }
                pending.action_timing_sent = true;
            }
            match client.transaction_receipt(&tx_hash, receipt_poll_start_ts) {
                Ok(Some(receipt)) => {
                    if let Some(pending) = pending_by_hash.remove(&tx_hash) {
                        let timing = ResponseLifecycleTimestamps {
                            receipt_observed_ts: Some(receipt.timestamp),
                            chain_block_ts: receipt.chain_block_ts,
                            ..ResponseLifecycleTimestamps::default()
                        };
                        let events = revert::annotate_reverted_events(
                            events_for_kuru_receipt(&pending.pending, &receipt, &params),
                            &receipt,
                            &client.http,
                            &client.rpc_url,
                        );
                        for event in events {
                            if event_tx
                                .send(TimedKuruOrderEvent::new(event, timing))
                                .is_err()
                            {
                                return;
                            }
                        }
                    }
                }
                Ok(None) => retry_or_expire(
                    tx_hash,
                    None,
                    &mut pending_by_hash,
                    &mut pending_hashes,
                    &fatal_tx,
                ),
                Err(error) => {
                    eprintln!("failed to poll Kuru receipt for {tx_hash}: {error}");
                    retry_or_expire(
                        tx_hash,
                        Some(error),
                        &mut pending_by_hash,
                        &mut pending_hashes,
                        &fatal_tx,
                    );
                }
            }
        }

        thread::sleep(KURU_ASYNC_RECEIPT_POLL_INTERVAL);
    }
}

/// Requeue a transaction that has no receipt yet, or drop it and report a fatal
/// once it is past its deadline. Polling forever would hide a dead endpoint.
fn retry_or_expire(
    tx_hash: String,
    error: Option<KuruClientError>,
    pending_by_hash: &mut BTreeMap<String, PendingSubmittedKuruTransaction>,
    pending_hashes: &mut VecDeque<String>,
    fatal_tx: &mpsc::Sender<KuruClientError>,
) {
    let expired = pending_by_hash
        .get(&tx_hash)
        .is_some_and(|pending| Instant::now() >= pending.poll_deadline);
    if !expired {
        pending_hashes.push_back(tx_hash);
        return;
    }
    let client_order_id = pending_by_hash
        .remove(&tx_hash)
        .map(|pending| pending.pending.client_order_id.to_string())
        .unwrap_or_else(|| "unknown order".to_owned());
    let detail = error.map_or_else(|| "no receipt".to_owned(), |error| error.to_string());
    let _ = fatal_tx.send(KuruClientError::new(format!(
        "Kuru transaction {tx_hash} for {client_order_id} unconfirmed after \
         {KURU_RECEIPT_POLL_TIMEOUT:?}: {detail}"
    )));
}

fn drain_submitted_kuru_transactions(
    submitted_rx: &mpsc::Receiver<SubmittedKuruTransaction>,
    pending_by_hash: &mut BTreeMap<String, PendingSubmittedKuruTransaction>,
    pending_hashes: &mut VecDeque<String>,
    submitted_disconnected: &mut bool,
) {
    loop {
        match submitted_rx.try_recv() {
            Ok(submitted) => {
                pending_hashes.push_back(submitted.tx_hash.clone());
                pending_by_hash.insert(
                    submitted.tx_hash,
                    PendingSubmittedKuruTransaction {
                        pending: submitted.pending,
                        action_timing: submitted.action_timing,
                        action_timing_sent: false,
                        poll_deadline: Instant::now() + KURU_RECEIPT_POLL_TIMEOUT,
                    },
                );
            }
            Err(mpsc::TryRecvError::Empty) => return,
            Err(mpsc::TryRecvError::Disconnected) => {
                *submitted_disconnected = true;
                return;
            }
        }
    }
}

/// Build the calldata and pending state for a resting limit order.
fn limit_order_transaction(
    params: &KuruOrderBookParams,
    request: KuruLimitOrderRequest,
) -> Result<PendingKuruTransactionRequest, KuruClientError> {
    let price = scale_to_raw_u32("price", request.price, u128::from(params.price_precision))?;
    let size = scale_to_raw_u128("size", request.size, params.size_precision)?;
    let selector = if request.is_buy {
        "addBuyOrder(uint32,uint96,bool)"
    } else {
        "addSellOrder(uint32,uint96,bool)"
    };
    Ok(PendingKuruTransactionRequest {
        request: KuruTransactionRequest {
            timestamp: request.timestamp,
            client_order_id: request.client_order_id.clone(),
            action: KuruOnchainAction::SubmitLimit,
            to: request.market_address,
            data: encode_add_order_call(selector, price, size, request.post_only)?,
            value: 0,
            gas_limit: None,
        },
        pending: PendingKuruTransaction::submit_limit(request.client_order_id, request.side),
    })
}

/// Build the calldata and pending state for an immediate-or-cancel order. A buy
/// spends quote, a sell spends base, so the two sides scale different fields.
fn ioc_order_transaction(
    params: &KuruOrderBookParams,
    request: KuruIocOrderRequest,
) -> Result<PendingKuruTransactionRequest, KuruClientError> {
    let data = if request.is_buy {
        let quote_size = scale_to_raw_u128(
            "quote_size",
            request.size,
            u128::from(params.price_precision),
        )?;
        let min_amount_out = scale_to_raw_u128(
            "min_amount_out",
            request.min_amount_out,
            pow10_u128(params.base_asset_decimals)?,
        )?;
        encode_ioc_call(
            "placeAndExecuteMarketBuy(uint96,uint256,bool,bool)",
            quote_size,
            min_amount_out,
            request.is_margin,
            request.fill_or_kill,
        )?
    } else {
        let size = scale_to_raw_u128("size", request.size, params.size_precision)?;
        let min_amount_out = scale_to_raw_u128(
            "min_amount_out",
            request.min_amount_out,
            pow10_u128(params.quote_asset_decimals)?,
        )?;
        encode_ioc_call(
            "placeAndExecuteMarketSell(uint96,uint256,bool,bool)",
            size,
            min_amount_out,
            request.is_margin,
            request.fill_or_kill,
        )?
    };
    Ok(PendingKuruTransactionRequest {
        request: KuruTransactionRequest {
            timestamp: request.timestamp,
            client_order_id: request.client_order_id.clone(),
            action: KuruOnchainAction::SubmitIoc,
            to: request.market_address,
            data,
            value: 0,
            gas_limit: None,
        },
        pending: PendingKuruTransaction::submit_ioc(request.client_order_id, request.side),
    })
}

/// Build the calldata and pending state for a cancel.
fn cancel_transaction(
    request: KuruCancelOrderRequest,
) -> Result<PendingKuruTransactionRequest, KuruClientError> {
    let order_id = parse_kuru_order_id(&request.venue_order_id)?;
    Ok(PendingKuruTransactionRequest {
        request: KuruTransactionRequest {
            timestamp: request.timestamp,
            client_order_id: request.client_order_id.clone(),
            action: KuruOnchainAction::Cancel,
            to: request.market_address,
            data: encode_cancel_call(order_id)?,
            value: 0,
            gas_limit: None,
        },
        pending: PendingKuruTransaction::cancel(request.client_order_id),
    })
}

fn events_for_kuru_receipt(
    pending: &PendingKuruTransaction,
    receipt: &KuruTransactionReceipt,
    params: &KuruOrderBookParams,
) -> Vec<KuruOrderEvent> {
    if let Some(context) = params.kuru2() {
        return v2::events_from_receipt(pending, receipt, params, context);
    }
    // A reverted batch rejects each of its legs in `events_from_receipt`.
    if !receipt.success && pending.batch.is_empty() {
        return vec![pending.rejected(
            receipt.timestamp,
            revert::REVERTED_REASON,
            receipt.tx_hash.clone(),
        )];
    }
    events_from_receipt(pending, receipt, params)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KuruRpcTransactionClientConfig {
    pub rpc_url: String,
    pub private_key_hex: String,
    pub chain_id: Option<u64>,
    pub gas_limit: Option<u64>,
    pub max_fee_per_gas_wei: Option<u128>,
    pub max_priority_fee_per_gas_wei: Option<u128>,
    pub poll_limit: usize,
}

impl KuruRpcTransactionClientConfig {
    pub fn new(rpc_url: impl Into<String>, private_key_hex: impl Into<String>) -> Self {
        Self {
            rpc_url: rpc_url.into(),
            private_key_hex: private_key_hex.into(),
            chain_id: None,
            gas_limit: None,
            max_fee_per_gas_wei: None,
            max_priority_fee_per_gas_wei: None,
            poll_limit: 256,
        }
    }

    pub fn from_env() -> Result<Self, KuruClientError> {
        let rpc_url = env::var("KURU_RPC_URL")
            .or_else(|_| env::var("RPC_URL"))
            .map_err(|_| KuruClientError::new("missing KURU_RPC_URL or RPC_URL"))?;
        let private_key_hex = crate::strategy_key::from_env().map_err(KuruClientError::new)?;
        let mut config = Self::new(rpc_url, private_key_hex);
        config.chain_id = optional_env_u64("KURU_CHAIN_ID")?;
        config.gas_limit = optional_env_u64("KURU_GAS_LIMIT")?;
        config.max_fee_per_gas_wei = optional_env_u128("KURU_MAX_FEE_PER_GAS_WEI")?;
        config.max_priority_fee_per_gas_wei =
            optional_env_u128("KURU_MAX_PRIORITY_FEE_PER_GAS_WEI")?;
        if let Some(poll_limit) = optional_env_usize("KURU_RECEIPT_POLL_LIMIT")? {
            config.poll_limit = poll_limit;
        }
        Ok(config)
    }

    pub fn with_chain_id(mut self, chain_id: u64) -> Self {
        self.chain_id = Some(chain_id);
        self
    }

    pub fn with_gas_limit(mut self, gas_limit: u64) -> Self {
        self.gas_limit = Some(gas_limit);
        self
    }

    pub fn with_fees(
        mut self,
        max_fee_per_gas_wei: u128,
        max_priority_fee_per_gas_wei: u128,
    ) -> Self {
        self.max_fee_per_gas_wei = Some(max_fee_per_gas_wei);
        self.max_priority_fee_per_gas_wei = Some(max_priority_fee_per_gas_wei);
        self
    }
}

pub struct KuruRpcTransactionClient {
    http: reqwest::blocking::Client,
    rpc_url: String,
    signer: EvmLocalSigner,
    chain_id: u64,
    next_nonce: Option<u64>,
    gas_limit: Option<u64>,
    max_fee_per_gas_wei: Option<u128>,
    max_priority_fee_per_gas_wei: Option<u128>,
    poll_limit: usize,
    /// Latest `eth_gasPrice`, refreshed in the background; `None` with fixed fees.
    gas_price_wei: Option<Arc<AtomicU64>>,
}

impl KuruRpcTransactionClient {
    pub fn try_new(config: KuruRpcTransactionClientConfig) -> Result<Self, KuruClientError> {
        let http = reqwest::blocking::Client::new();
        let signer = EvmLocalSigner::from_private_key_hex(&config.private_key_hex)?;
        let mut client = Self {
            http,
            rpc_url: config.rpc_url,
            signer,
            chain_id: config.chain_id.unwrap_or(0),
            next_nonce: None,
            gas_limit: config.gas_limit,
            max_fee_per_gas_wei: config.max_fee_per_gas_wei,
            max_priority_fee_per_gas_wei: config.max_priority_fee_per_gas_wei,
            poll_limit: config.poll_limit.max(1),
            gas_price_wei: None,
        };
        if client.chain_id == 0 {
            client.chain_id = client.rpc_hex_u64("eth_chainId", json!([]))?;
        }
        if client.max_fee_per_gas_wei.is_none() {
            client.gas_price_wei = Some(sync_send::gas_price_cache(&client)?);
        }
        Ok(client)
    }

    pub fn from_env() -> Result<Self, KuruClientError> {
        Self::try_new(KuruRpcTransactionClientConfig::from_env()?)
    }

    pub fn address_hex(&self) -> String {
        self.signer.address_hex()
    }

    pub fn chain_id(&self) -> u64 {
        self.chain_id
    }

    fn receipt_client(&self) -> KuruRpcReceiptClient {
        KuruRpcReceiptClient::new(self.rpc_url.clone(), self.poll_limit)
    }

    pub fn fetch_orderbook_params(
        &self,
        market_address: &str,
    ) -> Result<KuruOrderBookParams, KuruClientError> {
        let data = function_selector("getMarketParams()");
        let result = self.rpc::<String>(
            "eth_call",
            json!([{
                "to": market_address,
                "data": hex_data(&data),
            }, "latest"]),
        )?;
        let bytes = decode_hex_data(&result)?;
        let words = abi_words_from_bytes(&bytes)?;
        let price_precision = words
            .first()
            .and_then(|word| word_to_u64(word))
            .ok_or_else(|| KuruClientError::new("getMarketParams missing pricePrecision"))?;
        let size_precision = words
            .get(1)
            .and_then(|word| word_to_u128(word))
            .ok_or_else(|| KuruClientError::new("getMarketParams missing sizePrecision"))?;
        let base_asset_decimals = words
            .get(3)
            .and_then(|word| word_to_u64(word))
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| KuruClientError::new("getMarketParams missing baseAssetDecimals"))?;
        let quote_asset_decimals = words
            .get(5)
            .and_then(|word| word_to_u64(word))
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| KuruClientError::new("getMarketParams missing quoteAssetDecimals"))?;
        Ok(KuruOrderBookParams::new(
            price_precision,
            size_precision,
            base_asset_decimals,
            quote_asset_decimals,
        ))
    }

    fn next_nonce(&mut self) -> Result<u64, KuruClientError> {
        if let Some(nonce) = self.next_nonce {
            self.next_nonce = Some(nonce + 1);
            return Ok(nonce);
        }

        let nonce = self.fetch_pending_nonce()?;
        self.next_nonce = Some(nonce + 1);
        Ok(nonce)
    }
    fn fetch_pending_nonce(&self) -> Result<u64, KuruClientError> {
        self.rpc_hex_u64(
            "eth_getTransactionCount",
            json!([self.signer.address_hex(), "pending"]),
        )
    }

    fn fees(&self) -> Result<(u128, u128), KuruClientError> {
        match (self.max_fee_per_gas_wei, self.max_priority_fee_per_gas_wei) {
            (Some(max_fee), Some(priority_fee)) => Ok((max_fee, priority_fee)),
            (Some(max_fee), None) => Ok((max_fee, max_fee)),
            (None, Some(priority_fee)) => {
                let gas_price = self.gas_price()?;
                Ok((gas_price.max(priority_fee), priority_fee))
            }
            (None, None) => {
                let gas_price = self.gas_price()?;
                Ok((gas_price, gas_price))
            }
        }
    }

    fn gas_price(&self) -> Result<u128, KuruClientError> {
        match &self.gas_price_wei {
            Some(wei) => Ok(u128::from(wei.load(Ordering::Relaxed))),
            None => self.rpc_hex_u128("eth_gasPrice", json!([])),
        }
    }

    fn gas_limit(&self, request: &KuruTransactionRequest) -> Result<u64, KuruClientError> {
        if let Some(gas_limit) = request.gas_limit {
            return Ok(gas_limit);
        }
        // `KURU_GAS_LIMIT` is sized for one order, so batches keep their own limit.
        Ok(match (request.action, self.gas_limit) {
            (KuruOnchainAction::BatchUpdate { cancels, submits }, _) => {
                batch::gas_limit(cancels, submits)
            }
            (_, Some(gas_limit)) => gas_limit,
            (KuruOnchainAction::SubmitLimit | KuruOnchainAction::SubmitIoc, None) => {
                KURU_SUBMIT_GAS_LIMIT
            }
            (KuruOnchainAction::Cancel, None) => KURU_CANCEL_GAS_LIMIT,
        })
    }

    fn rpc_hex_u64(&self, method: &str, params: serde_json::Value) -> Result<u64, KuruClientError> {
        parse_hex_u64(&self.rpc::<String>(method, params)?)
    }

    fn rpc_hex_u128(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<u128, KuruClientError> {
        parse_hex_u128(&self.rpc::<String>(method, params)?)
    }

    fn rpc<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<T, KuruClientError> {
        self.rpc_nullable(method, params)?
            .ok_or_else(|| KuruClientError::new(format!("rpc {method} returned no result")))
    }

    fn rpc_nullable<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<Option<T>, KuruClientError> {
        post_json_rpc(&self.http, &self.rpc_url, method, params).map_err(KuruClientError::from)
    }

    /// Sign at `nonce`; no RPC unless fees are unknown. The caller allocates the
    /// nonce so it can hand a failed one back for reuse.
    fn sign_transaction(
        &mut self,
        request: &KuruTransactionRequest,
        nonce: u64,
    ) -> Result<SignedKuruTransaction, KuruClientError> {
        let gas_limit = self.gas_limit(request)?;
        let (max_fee_per_gas, max_priority_fee_per_gas) = self.fees()?;
        if max_fee_per_gas < max_priority_fee_per_gas {
            return Err(KuruClientError::new(format!(
                "max_fee_per_gas {max_fee_per_gas} is below max_priority_fee_per_gas {max_priority_fee_per_gas}"
            )));
        }
        let to = parse_evm_address("transaction.to", &request.to)?;
        let transaction = Eip1559Transaction {
            chain_id: self.chain_id,
            nonce,
            max_priority_fee_per_gas,
            max_fee_per_gas,
            gas_limit,
            to,
            value: request.value,
            data: request.data.clone(),
        };
        let raw = self.signer.sign_eip1559(&transaction)?;
        let tx_hash = hex_data(&Keccak256::digest(&raw));
        Ok(SignedKuruTransaction {
            raw,
            tx_hash,
            nonce,
        })
    }
}

struct SignedKuruTransaction {
    raw: Vec<u8>,
    tx_hash: String,
    nonce: u64,
}

/// The chain disagrees with our nonce sequence, so the local sequence and any
/// reusable nonces are worthless; only a refetch recovers. Every other rejection
/// leaves the nonce unused and reusable.
fn is_nonce_error(error: &KuruClientError) -> bool {
    let message = error.message().to_ascii_lowercase();
    message.contains("nonce too low")
        || message.contains("nonce too high")
        || message.contains("invalid nonce")
        || message.contains("incorrect nonce")
        || message.contains("nonce has already been used")
}

struct KuruRpcReceiptClient {
    http: reqwest::blocking::Client,
    rpc_url: String,
    poll_limit: usize,
}

impl KuruRpcReceiptClient {
    fn new(rpc_url: String, poll_limit: usize) -> Self {
        Self {
            http: reqwest::blocking::Client::new(),
            rpc_url,
            poll_limit: poll_limit.max(1),
        }
    }

    fn poll_limit(&self) -> usize {
        self.poll_limit
    }

    fn transaction_receipt(
        &self,
        tx_hash: &str,
        receipt_poll_start_ts: Timestamp,
    ) -> Result<Option<KuruTransactionReceipt>, KuruClientError> {
        let receipt = self.rpc_nullable::<KuruRpcTransactionReceipt>(
            "eth_getTransactionReceipt",
            json!([tx_hash]),
        )?;
        let Some(receipt) = receipt else {
            return Ok(None);
        };
        let receipt_observed_ts = now_timestamp_ns();
        let chain_block_ts = self.block_timestamp_ns(receipt.block_number.as_deref())?;
        Ok(Some(receipt.into_kuru_receipt(
            receipt_poll_start_ts,
            receipt_observed_ts,
            chain_block_ts,
        )))
    }

    fn block_timestamp_ns(
        &self,
        block_number: Option<&str>,
    ) -> Result<Option<Timestamp>, KuruClientError> {
        let Some(block_number) = block_number else {
            return Ok(None);
        };
        let Some(block) = self
            .rpc_nullable::<KuruRpcBlock>("eth_getBlockByNumber", json!([block_number, false]))?
        else {
            return Ok(None);
        };
        let seconds = parse_hex_u64(&block.timestamp)?;
        Ok(seconds.checked_mul(1_000_000_000))
    }

    fn rpc_nullable<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<Option<T>, KuruClientError> {
        post_json_rpc(&self.http, &self.rpc_url, method, params).map_err(KuruClientError::from)
    }
}

/// A failed JSON-RPC call. `may_be_live` is set when the request may have reached
/// the node without a usable answer, so a sent transaction must still be polled.
/// `code` is the JSON-RPC error code when the node answered with an error.
#[derive(Debug)]
struct RpcCallError {
    message: String,
    may_be_live: bool,
    code: Option<i64>,
}

impl From<RpcCallError> for KuruClientError {
    fn from(error: RpcCallError) -> Self {
        KuruClientError::new(error.message)
    }
}

fn post_json_rpc<T: for<'de> Deserialize<'de>>(
    http: &reqwest::blocking::Client,
    rpc_url: &str,
    method: &str,
    params: serde_json::Value,
) -> Result<Option<T>, RpcCallError> {
    let error = |message: String, may_be_live: bool| RpcCallError {
        message,
        may_be_live,
        code: None,
    };
    let payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params,
    });
    let response = http
        .post(rpc_url)
        .json(&payload)
        .send()
        .map_err(|e| error(format!("rpc {method} send failed: {e}"), !e.is_connect()))?;
    let status = response.status();
    let body = response
        .text()
        .map_err(|e| error(format!("rpc {method} body read failed: {e}"), true))?;
    if !status.is_success() {
        return Err(error(
            format!("rpc {method} failed with HTTP {status}: {body}"),
            status.is_server_error(),
        ));
    }
    let envelope: KuruRpcEnvelope<T> = serde_json::from_str(&body)
        .map_err(|e| error(format!("rpc {method} decode failed: {e}: {body}"), true))?;
    if let Some(rpc_error) = envelope.error {
        return Err(RpcCallError {
            message: format!(
                "rpc {method} returned error {}: {}",
                rpc_error.code, rpc_error.message
            ),
            may_be_live: false,
            code: Some(rpc_error.code),
        });
    }
    Ok(envelope.result)
}

#[derive(Deserialize)]
struct KuruRpcEnvelope<T> {
    result: Option<T>,
    error: Option<KuruRpcError>,
}

#[derive(Deserialize)]
struct KuruRpcError {
    code: i64,
    message: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct KuruRpcTransactionReceipt {
    transaction_hash: String,
    status: String,
    #[serde(rename = "blockNumber")]
    block_number: Option<String>,
    logs: Vec<KuruRpcLog>,
}

#[derive(Deserialize)]
struct KuruRpcBlock {
    timestamp: String,
}

impl KuruRpcTransactionReceipt {
    fn into_kuru_receipt(
        self,
        receipt_poll_start_ts: Timestamp,
        receipt_observed_ts: Timestamp,
        chain_block_ts: Option<Timestamp>,
    ) -> KuruTransactionReceipt {
        KuruTransactionReceipt {
            tx_hash: self.transaction_hash,
            timestamp: receipt_observed_ts,
            receipt_poll_start_ts,
            chain_block_ts,
            success: self.status == "0x1",
            logs: self
                .logs
                .into_iter()
                .map(|log| KuruTransactionLog {
                    address: log.address,
                    topic0: log.topics.first().cloned().unwrap_or_default(),
                    data: decode_hex_data(&log.data).unwrap_or_default(),
                    log_index: log.log_index,
                })
                .collect(),
        }
    }
}

#[derive(Deserialize)]
struct KuruRpcLog {
    address: String,
    topics: Vec<String>,
    data: String,
    #[serde(rename = "logIndex")]
    log_index: Option<String>,
}

#[derive(Clone)]
pub(crate) struct EvmLocalSigner {
    signing_key: SigningKey,
    address: [u8; 20],
}

impl EvmLocalSigner {
    pub(crate) fn from_private_key_hex(private_key_hex: &str) -> Result<Self, KuruClientError> {
        let private_key = decode_hex_data(private_key_hex)?;
        let signing_key = SigningKey::from_slice(&private_key)
            .map_err(|error| KuruClientError::new(format!("invalid Kuru private key: {error}")))?;
        let verifying_key = signing_key.verifying_key();
        let encoded = verifying_key.to_encoded_point(false);
        let point = encoded.as_bytes();
        if point.len() != 65 || point[0] != 4 {
            return Err(KuruClientError::new("invalid uncompressed public key"));
        }
        let hash = Keccak256::digest(&point[1..]);
        let mut address = [0u8; 20];
        address.copy_from_slice(&hash[12..]);
        Ok(Self {
            signing_key,
            address,
        })
    }

    pub(crate) fn address_hex(&self) -> String {
        format!("0x{}", hex::encode(self.address))
    }

    pub(crate) fn sign_eip1559(
        &self,
        transaction: &Eip1559Transaction,
    ) -> Result<Vec<u8>, KuruClientError> {
        let unsigned_payload = transaction.rlp_unsigned();
        let mut signing_payload = Vec::with_capacity(1 + unsigned_payload.len());
        signing_payload.push(0x02);
        signing_payload.extend_from_slice(&unsigned_payload);
        let digest = Keccak256::digest(&signing_payload);
        let (signature, recovery_id) =
            self.signing_key
                .sign_prehash_recoverable(&digest)
                .map_err(|error| {
                    KuruClientError::new(format!("failed to sign transaction: {error}"))
                })?;
        let mut signed = Vec::new();
        signed.push(0x02);
        signed.extend_from_slice(&transaction.rlp_signed(
            recovery_id.is_y_odd() as u8,
            signature.r().to_bytes().as_slice(),
            signature.s().to_bytes().as_slice(),
        ));
        Ok(signed)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Eip1559Transaction {
    pub(crate) chain_id: u64,
    pub(crate) nonce: u64,
    pub(crate) max_priority_fee_per_gas: u128,
    pub(crate) max_fee_per_gas: u128,
    pub(crate) gas_limit: u64,
    pub(crate) to: [u8; 20],
    pub(crate) value: u128,
    pub(crate) data: Vec<u8>,
}

impl Eip1559Transaction {
    fn rlp_unsigned(&self) -> Vec<u8> {
        rlp_list(&[
            rlp_u128(u128::from(self.chain_id)),
            rlp_u128(u128::from(self.nonce)),
            rlp_u128(self.max_priority_fee_per_gas),
            rlp_u128(self.max_fee_per_gas),
            rlp_u128(u128::from(self.gas_limit)),
            rlp_bytes(&self.to),
            rlp_u128(self.value),
            rlp_bytes(&self.data),
            rlp_list(&[]),
        ])
    }

    fn rlp_signed(&self, y_parity: u8, r: &[u8], s: &[u8]) -> Vec<u8> {
        rlp_list(&[
            rlp_u128(u128::from(self.chain_id)),
            rlp_u128(u128::from(self.nonce)),
            rlp_u128(self.max_priority_fee_per_gas),
            rlp_u128(self.max_fee_per_gas),
            rlp_u128(u128::from(self.gas_limit)),
            rlp_bytes(&self.to),
            rlp_u128(self.value),
            rlp_bytes(&self.data),
            rlp_list(&[]),
            rlp_u128(u128::from(y_parity)),
            rlp_bytes_trimmed(r),
            rlp_bytes_trimmed(s),
        ])
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingKuruTransaction {
    client_order_id: ClientOrderId,
    action: KuruOnchainAction,
    side: Option<Side>,
    /// The cancel and submit legs of a `BatchUpdate`; empty otherwise.
    batch: Vec<PendingKuruTransaction>,
    /// What a KURU2 leg asked of its slot; `None` on v1.
    kuru2: Option<v2::Kuru2Leg>,
}

impl PendingKuruTransaction {
    fn batch(legs: Vec<PendingKuruTransaction>) -> Self {
        let cancels = legs
            .iter()
            .filter(|leg| leg.action == KuruOnchainAction::Cancel)
            .count();
        Self {
            client_order_id: legs[0].client_order_id.clone(),
            action: KuruOnchainAction::BatchUpdate {
                cancels,
                submits: legs.len() - cancels,
            },
            side: None,
            batch: legs,
            kuru2: None,
        }
    }

    /// Every order this transaction acts on.
    fn client_order_ids(&self) -> Vec<ClientOrderId> {
        if self.batch.is_empty() {
            return vec![self.client_order_id.clone()];
        }
        self.batch
            .iter()
            .map(|leg| leg.client_order_id.clone())
            .collect()
    }

    fn submit_limit(client_order_id: ClientOrderId, side: Side) -> Self {
        Self {
            client_order_id,
            action: KuruOnchainAction::SubmitLimit,
            side: Some(side),
            batch: Vec::new(),
            kuru2: None,
        }
    }

    fn submit_ioc(client_order_id: ClientOrderId, side: Side) -> Self {
        Self {
            client_order_id,
            action: KuruOnchainAction::SubmitIoc,
            side: Some(side),
            batch: Vec::new(),
            kuru2: None,
        }
    }

    fn cancel(client_order_id: ClientOrderId) -> Self {
        Self {
            client_order_id,
            action: KuruOnchainAction::Cancel,
            side: None,
            batch: Vec::new(),
            kuru2: None,
        }
    }

    fn rejected(
        &self,
        timestamp: Timestamp,
        reason: impl Into<String>,
        transaction_hash: String,
    ) -> KuruOrderEvent {
        match self.action {
            KuruOnchainAction::Cancel => KuruOrderEvent::CancelRejected {
                timestamp,
                client_order_id: self.client_order_id.clone(),
                reason: reason.into(),
                transaction_hash: Some(transaction_hash),
            },
            KuruOnchainAction::SubmitLimit
            | KuruOnchainAction::SubmitIoc
            | KuruOnchainAction::BatchUpdate { .. } => KuruOrderEvent::Rejected {
                timestamp,
                client_order_id: self.client_order_id.clone(),
                reason: reason.into(),
                transaction_hash: Some(transaction_hash),
            },
        }
    }
}

fn events_from_receipt(
    pending: &PendingKuruTransaction,
    receipt: &KuruTransactionReceipt,
    params: &KuruOrderBookParams,
) -> Vec<KuruOrderEvent> {
    match pending.action {
        KuruOnchainAction::SubmitLimit => {
            submit_limit_events_from_receipt(pending, receipt, params)
        }
        KuruOnchainAction::SubmitIoc => submit_ioc_events_from_receipt(pending, receipt, params),
        KuruOnchainAction::BatchUpdate { .. } => {
            batch::events_from_receipt(&pending.batch, receipt)
        }
        KuruOnchainAction::Cancel => vec![KuruOrderEvent::CancelAccepted {
            timestamp: receipt.timestamp,
            client_order_id: pending.client_order_id.clone(),
            transaction_hash: Some(receipt.tx_hash.clone()),
        }],
    }
}

fn submit_limit_events_from_receipt(
    pending: &PendingKuruTransaction,
    receipt: &KuruTransactionReceipt,
    params: &KuruOrderBookParams,
) -> Vec<KuruOrderEvent> {
    let mut events = Vec::new();
    for log in &receipt.logs {
        if log.topic0.eq_ignore_ascii_case(&event_topic_hex(
            "OrderCreated(uint40,address,uint96,uint32,bool)",
        )) && let Ok(words) = abi_words_from_bytes(&log.data)
            && let Some(order_id) = words.first().and_then(|word| word_to_u64(word))
        {
            events.push(KuruOrderEvent::Accepted {
                timestamp: receipt.timestamp,
                client_order_id: pending.client_order_id.clone(),
                venue_order_id: VenueOrderId::from(order_id.to_string()),
                transaction_hash: Some(receipt.tx_hash.clone()),
            });
        } else if log.topic0.eq_ignore_ascii_case(KURU_TRADE_TOPIC0)
            && let Some(event) = fill_event_from_trade_log(pending, receipt, log, params)
        {
            events.push(event);
        }
    }
    if events.is_empty() {
        events.push(KuruOrderEvent::Rejected {
            timestamp: receipt.timestamp,
            client_order_id: pending.client_order_id.clone(),
            reason: "transaction succeeded without OrderCreated event".to_owned(),
            transaction_hash: Some(receipt.tx_hash.clone()),
        });
    }
    events
}

fn submit_ioc_events_from_receipt(
    pending: &PendingKuruTransaction,
    receipt: &KuruTransactionReceipt,
    params: &KuruOrderBookParams,
) -> Vec<KuruOrderEvent> {
    let mut events = vec![KuruOrderEvent::Accepted {
        timestamp: receipt.timestamp,
        client_order_id: pending.client_order_id.clone(),
        venue_order_id: VenueOrderId::from(receipt.tx_hash.clone()),
        transaction_hash: Some(receipt.tx_hash.clone()),
    }];
    for log in &receipt.logs {
        if log.topic0.eq_ignore_ascii_case(KURU_TRADE_TOPIC0)
            && let Some(event) = fill_event_from_trade_log(pending, receipt, log, params)
        {
            events.push(event);
        }
    }
    events.push(KuruOrderEvent::Expired {
        timestamp: receipt.timestamp,
        client_order_id: pending.client_order_id.clone(),
        transaction_hash: Some(receipt.tx_hash.clone()),
    });
    events
}

fn fill_event_from_trade_log(
    pending: &PendingKuruTransaction,
    receipt: &KuruTransactionReceipt,
    log: &KuruTransactionLog,
    params: &KuruOrderBookParams,
) -> Option<KuruOrderEvent> {
    let words = abi_words_from_bytes(&log.data).ok()?;
    let price_raw = words.get(3).and_then(|word| word_to_u128(word))?;
    let filled_raw = words.get(7).and_then(|word| word_to_u128(word))?;
    Some(KuruOrderEvent::Filled {
        timestamp: receipt.timestamp,
        client_order_id: pending.client_order_id.clone(),
        fill_id: format!(
            "{}:{}",
            receipt.tx_hash,
            normalized_receipt_log_index(log.log_index.as_deref())
        ),
        side: pending.side?,
        price: price_raw as f64 / KURU_TRADE_PRICE_PRECISION,
        quantity: filled_raw as f64 / params.size_precision as f64,
        fee_quote: 0.0,
    })
}

fn normalized_receipt_log_index(log_index: Option<&str>) -> String {
    let Some(log_index) = log_index else {
        return "unknown".to_owned();
    };
    let Some(hex) = log_index
        .strip_prefix("0x")
        .or_else(|| log_index.strip_prefix("0X"))
    else {
        return log_index.to_owned();
    };
    u64::from_str_radix(hex, 16)
        .map(|value| value.to_string())
        .unwrap_or_else(|_| log_index.to_owned())
}

fn encode_add_order_call(
    signature: &str,
    price: u32,
    size: u128,
    post_only: bool,
) -> Result<Vec<u8>, KuruClientError> {
    ensure_u96("size", size)?;
    let mut data = function_selector(signature).to_vec();
    push_word_u128(&mut data, u128::from(price));
    push_word_u128(&mut data, size);
    push_word_bool(&mut data, post_only);
    Ok(data)
}

fn encode_ioc_call(
    signature: &str,
    size: u128,
    min_amount_out: u128,
    is_margin: bool,
    fill_or_kill: bool,
) -> Result<Vec<u8>, KuruClientError> {
    ensure_u96("size", size)?;
    let mut data = function_selector(signature).to_vec();
    push_word_u128(&mut data, size);
    push_word_u128(&mut data, min_amount_out);
    push_word_bool(&mut data, is_margin);
    push_word_bool(&mut data, fill_or_kill);
    Ok(data)
}

fn encode_cancel_call(order_id: u64) -> Result<Vec<u8>, KuruClientError> {
    ensure_u40("order_id", order_id)?;
    let mut data = function_selector("batchCancelOrders(uint40[])").to_vec();
    push_word_u128(&mut data, 32);
    push_word_u128(&mut data, 1);
    push_word_u128(&mut data, u128::from(order_id));
    Ok(data)
}

fn function_selector(signature: &str) -> [u8; 4] {
    let hash = Keccak256::digest(signature.as_bytes());
    [hash[0], hash[1], hash[2], hash[3]]
}

fn event_topic_hex(signature: &str) -> String {
    format!("0x{}", hex::encode(Keccak256::digest(signature.as_bytes())))
}

fn push_word_bool(output: &mut Vec<u8>, value: bool) {
    push_word_u128(output, u128::from(value));
}

fn push_word_u128(output: &mut Vec<u8>, value: u128) {
    let mut word = [0u8; 32];
    word[16..].copy_from_slice(&value.to_be_bytes());
    output.extend_from_slice(&word);
}

fn abi_words_from_bytes(data: &[u8]) -> Result<Vec<&[u8]>, KuruClientError> {
    if !data.len().is_multiple_of(32) {
        return Err(KuruClientError::new(format!(
            "ABI data length must be a multiple of 32, got {}",
            data.len()
        )));
    }
    Ok(data.chunks_exact(32).collect())
}

fn word_to_u64(word: &[u8]) -> Option<u64> {
    if word.len() != 32 || word[..24].iter().any(|byte| *byte != 0) {
        return None;
    }
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&word[24..]);
    Some(u64::from_be_bytes(bytes))
}

fn word_to_u128(word: &[u8]) -> Option<u128> {
    if word.len() != 32 || word[..16].iter().any(|byte| *byte != 0) {
        return None;
    }
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&word[16..]);
    Some(u128::from_be_bytes(bytes))
}

fn scale_to_raw_u32(field: &str, value: f64, precision: u128) -> Result<u32, KuruClientError> {
    let value = scale_to_raw_u128(field, value, precision)?;
    u32::try_from(value)
        .map_err(|_| KuruClientError::new(format!("{field} exceeds uint32: {value}")))
}

fn scale_to_raw_u128(field: &str, value: f64, precision: u128) -> Result<u128, KuruClientError> {
    if !value.is_finite() || value <= 0.0 {
        return Err(KuruClientError::new(format!(
            "{field} must be positive and finite; got {value}"
        )));
    }
    if precision == 0 {
        return Err(KuruClientError::new(format!(
            "{field} precision must be positive"
        )));
    }
    let scaled = value * precision as f64;
    if !scaled.is_finite() || scaled > u128::MAX as f64 {
        return Err(KuruClientError::new(format!(
            "{field} exceeds uint128: {scaled}"
        )));
    }
    let epsilon = 1e-9_f64.max(scaled.abs() * 1e-12);
    Ok((scaled + epsilon).floor() as u128)
}

fn pow10_u128(decimals: u32) -> Result<u128, KuruClientError> {
    10u128
        .checked_pow(decimals)
        .ok_or_else(|| KuruClientError::new(format!("10^{decimals} exceeds uint128")))
}

fn ensure_u40(field: &str, value: u64) -> Result<(), KuruClientError> {
    if value > (1u64 << 40) - 1 {
        return Err(KuruClientError::new(format!(
            "{field} exceeds uint40: {value}"
        )));
    }
    Ok(())
}

fn ensure_u96(field: &str, value: u128) -> Result<(), KuruClientError> {
    if value > (1u128 << 96) - 1 {
        return Err(KuruClientError::new(format!(
            "{field} exceeds uint96: {value}"
        )));
    }
    Ok(())
}

fn parse_kuru_order_id(venue_order_id: &VenueOrderId) -> Result<u64, KuruClientError> {
    let value = venue_order_id.as_str().parse::<u64>().map_err(|error| {
        KuruClientError::new(format!(
            "Kuru venue_order_id must be numeric, got {}: {error}",
            venue_order_id.as_str()
        ))
    })?;
    ensure_u40("venue_order_id", value)?;
    Ok(value)
}

fn optional_env_u64(name: &str) -> Result<Option<u64>, KuruClientError> {
    optional_env_parse(name, |value| {
        value
            .parse::<u64>()
            .map_err(|error| KuruClientError::new(format!("{name} must be u64: {error}")))
    })
}

fn optional_env_u128(name: &str) -> Result<Option<u128>, KuruClientError> {
    optional_env_parse(name, |value| {
        value
            .parse::<u128>()
            .map_err(|error| KuruClientError::new(format!("{name} must be u128: {error}")))
    })
}

fn optional_env_usize(name: &str) -> Result<Option<usize>, KuruClientError> {
    optional_env_parse(name, |value| {
        value
            .parse::<usize>()
            .map_err(|error| KuruClientError::new(format!("{name} must be usize: {error}")))
    })
}

fn optional_env_parse<T>(
    name: &str,
    parse: impl FnOnce(String) -> Result<T, KuruClientError>,
) -> Result<Option<T>, KuruClientError> {
    match env::var(name) {
        Ok(value) if value.trim().is_empty() => Ok(None),
        Ok(value) => Ok(Some(parse(value)?)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(KuruClientError::new(format!(
            "{name} is not valid UTF-8: {error}"
        ))),
    }
}

fn parse_hex_u64(value: &str) -> Result<u64, KuruClientError> {
    u64::from_str_radix(hex_body(value), 16)
        .map_err(|error| KuruClientError::new(format!("invalid hex u64 {value}: {error}")))
}

fn parse_hex_u128(value: &str) -> Result<u128, KuruClientError> {
    u128::from_str_radix(hex_body(value), 16)
        .map_err(|error| KuruClientError::new(format!("invalid hex u128 {value}: {error}")))
}

fn parse_evm_address(field: &str, value: &str) -> Result<[u8; 20], KuruClientError> {
    let bytes = decode_hex_data(value)?;
    <[u8; 20]>::try_from(bytes.as_slice()).map_err(|_| {
        KuruClientError::new(format!(
            "{field} must be a 20-byte EVM address, got {} bytes",
            bytes.len()
        ))
    })
}

fn decode_hex_data(value: &str) -> Result<Vec<u8>, KuruClientError> {
    let body = hex_body(value);
    if !body.len().is_multiple_of(2) {
        return Err(KuruClientError::new(format!(
            "hex data must have an even number of digits: {value}"
        )));
    }
    hex::decode(body).map_err(|error| KuruClientError::new(format!("invalid hex data: {error}")))
}

fn hex_body(value: &str) -> &str {
    value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value)
}

fn hex_data(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

fn now_timestamp_ns() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

fn rlp_u128(value: u128) -> Vec<u8> {
    if value == 0 {
        return vec![0x80];
    }
    let bytes = value.to_be_bytes();
    let first_nonzero = bytes
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(bytes.len() - 1);
    rlp_bytes(&bytes[first_nonzero..])
}

fn rlp_bytes(bytes: &[u8]) -> Vec<u8> {
    if bytes.len() == 1 && bytes[0] < 0x80 {
        return vec![bytes[0]];
    }
    let mut output = rlp_prefix(0x80, bytes.len());
    output.extend_from_slice(bytes);
    output
}

fn rlp_bytes_trimmed(bytes: &[u8]) -> Vec<u8> {
    let first_nonzero = bytes.iter().position(|byte| *byte != 0);
    match first_nonzero {
        Some(index) => rlp_bytes(&bytes[index..]),
        None => rlp_u128(0),
    }
}

fn rlp_list(items: &[Vec<u8>]) -> Vec<u8> {
    let payload_len = items.iter().map(Vec::len).sum();
    let mut output = rlp_prefix(0xc0, payload_len);
    for item in items {
        output.extend_from_slice(item);
    }
    output
}

fn rlp_prefix(offset: u8, payload_len: usize) -> Vec<u8> {
    if payload_len < 56 {
        return vec![offset + payload_len as u8];
    }
    let len_bytes = usize_to_minimal_be_bytes(payload_len);
    let mut output = vec![offset + 55 + len_bytes.len() as u8];
    output.extend_from_slice(&len_bytes);
    output
}

fn usize_to_minimal_be_bytes(value: usize) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let first_nonzero = bytes
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(bytes.len() - 1);
    bytes[first_nonzero..].to_vec()
}

pub trait KuruMarketDataClient {
    fn depth_snapshot(
        &self,
        request: &KuruDepthSnapshotRequest,
    ) -> Result<KuruDepthSnapshot, KuruMarketDataClientError>;
}

pub struct KuruHttpMarketDataClient {
    client: reqwest::blocking::Client,
    base_url: String,
}

impl KuruHttpMarketDataClient {
    pub fn new() -> Self {
        Self::with_base_url(DEFAULT_KURU_REST_BASE_URL)
    }

    pub fn with_base_url(base_url: impl Into<String>) -> Self {
        Self {
            client: reqwest::blocking::Client::new(),
            base_url: base_url.into(),
        }
    }

    pub fn endpoint(&self) -> String {
        format!("{}/api/v3/depth", self.base_url.trim_end_matches('/'))
    }
}

impl Default for KuruHttpMarketDataClient {
    fn default() -> Self {
        Self::new()
    }
}

impl KuruMarketDataClient for KuruHttpMarketDataClient {
    fn depth_snapshot(
        &self,
        request: &KuruDepthSnapshotRequest,
    ) -> Result<KuruDepthSnapshot, KuruMarketDataClientError> {
        validate_depth_limit(request.limit)?;
        let response = self
            .client
            .get(self.endpoint())
            .query(&request.query_params())
            .send()?
            .error_for_status()?;
        Ok(response.json()?)
    }
}

pub struct KuruWebSocketMarketDataStream {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl KuruWebSocketMarketDataStream {
    pub async fn connect(
        websocket_url: &str,
        subscriptions: &[KuruWebSocketSubscription],
    ) -> Result<Self, KuruMarketDataClientError> {
        let (mut stream, _) = connect_async(websocket_url).await?;
        let subscribe = KuruWebSocketControlMessage::subscribe(subscriptions, 1).to_json()?;
        stream.send(Message::Text(subscribe.into())).await?;
        Ok(Self { stream })
    }

    pub async fn next_event(
        &mut self,
    ) -> Result<Option<KuruMarketDataEvent>, KuruMarketDataClientError> {
        while let Some(message) = self.stream.next().await {
            match message? {
                Message::Text(text) => {
                    if let Some(event) = decode_kuru_market_data_message(&text)? {
                        return Ok(Some(event));
                    }
                }
                Message::Binary(bytes) => {
                    let text = String::from_utf8(bytes.to_vec()).map_err(|error| {
                        KuruMarketDataClientError::Protocol(format!(
                            "non-UTF8 binary websocket payload: {error}"
                        ))
                    })?;
                    if let Some(event) = decode_kuru_market_data_message(&text)? {
                        return Ok(Some(event));
                    }
                }
                Message::Ping(payload) => {
                    self.stream.send(Message::Pong(payload)).await?;
                }
                Message::Close(_) => return Ok(None),
                Message::Pong(_) | Message::Frame(_) => {}
            }
        }
        Ok(None)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum KuruMarketDataEvent {
    Depth(KuruDepthUpdate),
    Trade(KuruTradeStreamUpdate),
}

pub fn decode_kuru_market_data_message(
    input: &str,
) -> Result<Option<KuruMarketDataEvent>, KuruMarketDataClientError> {
    let value = serde_json::from_str::<serde_json::Value>(input)?;
    if value.get("result").is_some() && value.get("id").is_some() {
        return Ok(None);
    }

    let payload = value.get("data").cloned().unwrap_or(value);
    let Some(event_type) = payload.get("e").and_then(serde_json::Value::as_str) else {
        return Ok(None);
    };

    match event_type {
        "depthUpdate" => Ok(Some(KuruMarketDataEvent::Depth(serde_json::from_value(
            payload,
        )?))),
        "trade" => Ok(Some(KuruMarketDataEvent::Trade(serde_json::from_value(
            payload,
        )?))),
        other => Err(KuruMarketDataClientError::Protocol(format!(
            "unknown Kuru market-data event type {other}"
        ))),
    }
}

pub struct KuruExecutionVenue<C> {
    client: C,
    market: KuruMarket,
    pending_events: VecDeque<OrderEvent>,
}

impl<C> KuruExecutionVenue<C> {
    pub fn new(client: C, market: KuruMarket) -> Self {
        Self {
            client,
            market,
            pending_events: VecDeque::new(),
        }
    }

    pub fn market(&self) -> &KuruMarket {
        &self.market
    }

    pub fn client(&self) -> &C {
        &self.client
    }

    pub fn client_mut(&mut self) -> &mut C {
        &mut self.client
    }

    pub fn into_inner(self) -> C {
        self.client
    }
}

impl<C: KuruExecutionClient> ExecutionVenue for KuruExecutionVenue<C> {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        match (request.order_type, request.time_in_force) {
            (OrderType::Limit, TimeInForce::Gtc) => {
                let request = to_kuru_limit_order(&request, &self.market).map_err(request_error)?;
                self.client.submit_limit(request).map_err(client_error)
            }
            (OrderType::Ioc, TimeInForce::Ioc) => {
                let request = to_kuru_ioc_order(&request, &self.market).map_err(request_error)?;
                self.client.submit_ioc(request).map_err(client_error)
            }
            (order_type, time_in_force) => {
                Err(request_error(KuruRequestError::UnsupportedSubmitShape {
                    order_type,
                    time_in_force,
                }))
            }
        }
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        let request = to_kuru_cancel_order(&request, &self.market).map_err(request_error)?;
        self.client.cancel_order(request).map_err(client_error)
    }

    fn modify(&mut self, request: ModifyOrderRequest) -> Result<(), ExecutionError> {
        let request = to_kuru_modify_order(&request, &self.market).map_err(request_error)?;
        self.client.modify_order(request).map_err(client_error)
    }

    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        let mut sent_client_order_ids = Vec::new();
        let result = (|| {
            // Cycles that can trade must retain the strategy's exact order.
            if !requests.iter().all(batch::can_batch) {
                for request in requests {
                    self.send(request.clone())?;
                    sent_client_order_ids.push(request.client_order_id().clone());
                }
                return Ok(());
            }
            let mut sides = Vec::new();
            for request in requests {
                if !sides.contains(&request.side()) {
                    sides.push(request.side());
                }
            }
            for side in sides {
                let side_requests: Vec<OrderRequest> = requests
                    .iter()
                    .filter(|request| request.side() == side)
                    .cloned()
                    .collect();
                match batch::batchable(&side_requests, &self.market).map_err(request_error)? {
                    Some((cancels, submits)) => {
                        if let Err(error) = self.client.batch_update(cancels, submits) {
                            sent_client_order_ids.extend(error.sent_client_order_ids);
                            return Err(client_error(error.error));
                        }
                        sent_client_order_ids.extend(
                            side_requests
                                .iter()
                                .map(|request| request.client_order_id().clone()),
                        );
                    }
                    None => {
                        for request in side_requests {
                            let id = request.client_order_id().clone();
                            self.send(request)?;
                            sent_client_order_ids.push(id);
                        }
                    }
                }
            }
            Ok(())
        })();
        result.map_err(|error| BatchSendError {
            error,
            sent_client_order_ids,
        })
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.poll_with_timing()
            .into_iter()
            .map(|timed_event| timed_event.event)
            .collect()
    }

    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        let pending_events = self.pending_events.drain(..).map(TimedOrderEvent::untimed);
        let client_events = self
            .client
            .poll_events_with_timing()
            .into_iter()
            .map(|timed_event| {
                TimedOrderEvent::new(OrderEvent::from(timed_event.event), timed_event.timing)
            });
        pending_events.chain(client_events).collect()
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.client.defers_action_records_until_timing()
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.client.poll_action_lifecycle_timestamps()
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.client.check_health().map_err(client_error)
    }
}

pub fn to_kuru_limit_order(
    request: &SubmitOrderRequest,
    market: &KuruMarket,
) -> Result<KuruLimitOrderRequest, KuruRequestError> {
    ensure_market_instrument(&request.instrument, market)?;
    ensure_positive("price", request.price)?;
    ensure_positive("size", request.quantity)?;

    if request.order_type != OrderType::Limit || request.time_in_force != TimeInForce::Gtc {
        return Err(KuruRequestError::UnsupportedSubmitShape {
            order_type: request.order_type,
            time_in_force: request.time_in_force,
        });
    }

    Ok(KuruLimitOrderRequest {
        timestamp: request.timestamp,
        client_order_id: request.client_order_id.clone(),
        instrument: request.instrument.clone(),
        market_address: market.market_address.clone(),
        side: request.side,
        is_buy: side_to_is_buy(request.side),
        price: request.price,
        size: request.quantity,
        post_only: request.post_only,
    })
}

pub fn to_kuru_ioc_order(
    request: &SubmitOrderRequest,
    market: &KuruMarket,
) -> Result<KuruIocOrderRequest, KuruRequestError> {
    ensure_market_instrument(&request.instrument, market)?;
    ensure_positive("limit_price", request.price)?;
    ensure_positive("base_quantity", request.quantity)?;

    if request.order_type != OrderType::Ioc || request.time_in_force != TimeInForce::Ioc {
        return Err(KuruRequestError::UnsupportedSubmitShape {
            order_type: request.order_type,
            time_in_force: request.time_in_force,
        });
    }

    let (size, min_amount_out) = match request.side {
        Side::Buy => (request.price * request.quantity, request.quantity),
        Side::Sell => (request.quantity, request.price * request.quantity),
    };

    Ok(KuruIocOrderRequest {
        timestamp: request.timestamp,
        client_order_id: request.client_order_id.clone(),
        instrument: request.instrument.clone(),
        market_address: market.market_address.clone(),
        side: request.side,
        is_buy: side_to_is_buy(request.side),
        limit_price: request.price,
        base_quantity: request.quantity,
        size,
        min_amount_out,
        fill_or_kill: false,
        is_margin: false,
    })
}

pub fn to_kuru_cancel_order(
    request: &CancelOrderRequest,
    market: &KuruMarket,
) -> Result<KuruCancelOrderRequest, KuruRequestError> {
    ensure_market_instrument(&request.instrument, market)?;
    let venue_order_id =
        request
            .venue_order_id
            .clone()
            .ok_or_else(|| KuruRequestError::MissingVenueOrderId {
                client_order_id: request.client_order_id.clone(),
            })?;

    Ok(KuruCancelOrderRequest {
        timestamp: request.timestamp,
        client_order_id: request.client_order_id.clone(),
        venue_order_id,
        instrument: request.instrument.clone(),
        market_address: market.market_address.clone(),
        side: request.side,
        is_buy: side_to_is_buy(request.side),
    })
}

pub fn to_kuru_modify_order(
    request: &ModifyOrderRequest,
    market: &KuruMarket,
) -> Result<KuruModifyOrderRequest, KuruRequestError> {
    ensure_market_instrument(&request.instrument, market)?;
    ensure_positive("price", request.price)?;
    ensure_positive("size", request.quantity)?;
    let venue_order_id =
        request
            .venue_order_id
            .clone()
            .ok_or_else(|| KuruRequestError::MissingVenueOrderId {
                client_order_id: request.client_order_id.clone(),
            })?;

    Ok(KuruModifyOrderRequest {
        timestamp: request.timestamp,
        client_order_id: request.client_order_id.clone(),
        venue_order_id,
        instrument: request.instrument.clone(),
        market_address: market.market_address.clone(),
        side: request.side,
        is_buy: side_to_is_buy(request.side),
        price: request.price,
        size: request.quantity,
    })
}

pub fn side_to_is_buy(side: Side) -> bool {
    side == Side::Buy
}

pub fn is_buy_to_side(is_buy: bool) -> Side {
    if is_buy { Side::Buy } else { Side::Sell }
}

fn opposite_side(side: Side) -> Side {
    match side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

fn millis_to_timestamp(timestamp_ms: u64) -> Timestamp {
    timestamp_ms.saturating_mul(1_000_000)
}

fn ensure_depth_update_event_type(event_type: &str) -> Result<(), KuruMarketDataError> {
    if event_type == "depthUpdate" {
        Ok(())
    } else {
        Err(KuruMarketDataError::InvalidEventType {
            expected: "depthUpdate",
            actual: event_type.to_owned(),
        })
    }
}

fn ensure_trade_event_type(event_type: &str) -> Result<(), KuruMarketDataError> {
    if event_type == "trade" {
        Ok(())
    } else {
        Err(KuruMarketDataError::InvalidEventType {
            expected: "trade",
            actual: event_type.to_owned(),
        })
    }
}

fn ensure_symbol(symbol: &str, market: &KuruMarket) -> Result<(), KuruMarketDataError> {
    if symbol.eq_ignore_ascii_case(&market.symbol) {
        Ok(())
    } else {
        Err(KuruMarketDataError::UnsupportedSymbol {
            expected: market.symbol.clone(),
            actual: symbol.to_owned(),
        })
    }
}

fn websocket_symbol(symbol: &str) -> String {
    symbol.to_ascii_lowercase()
}

fn validate_depth_limit(limit: u16) -> Result<(), KuruMarketDataClientError> {
    if (1..=5000).contains(&limit) {
        Ok(())
    } else {
        Err(KuruMarketDataClientError::InvalidRequest(format!(
            "depth limit must be between 1 and 5000, got {limit}"
        )))
    }
}

fn parse_levels(
    side: Side,
    levels: &[(String, String)],
) -> Result<Vec<FeedBookLevel>, KuruMarketDataError> {
    parse_price_quantities(side, levels).map(|levels| {
        levels
            .into_iter()
            .map(|(price, quantity)| FeedBookLevel::aggregate(price, quantity))
            .collect()
    })
}

fn parse_price_quantities(
    side: Side,
    levels: &[(String, String)],
) -> Result<Vec<(f64, f64)>, KuruMarketDataError> {
    levels
        .iter()
        .map(|(price, quantity)| {
            Ok((
                parse_finite_positive("price", price, Some(side))?,
                parse_finite_nonnegative("quantity", quantity, Some(side))?,
            ))
        })
        .collect()
}

fn parse_finite_positive(
    field: &'static str,
    value: &str,
    side: Option<Side>,
) -> Result<f64, KuruMarketDataError> {
    let parsed = parse_finite(field, value, side)?;
    if parsed > 0.0 {
        Ok(parsed)
    } else {
        Err(KuruMarketDataError::InvalidLevel {
            side,
            field,
            value: value.to_owned(),
        })
    }
}

fn parse_finite_nonnegative(
    field: &'static str,
    value: &str,
    side: Option<Side>,
) -> Result<f64, KuruMarketDataError> {
    let parsed = parse_finite(field, value, side)?;
    if parsed >= 0.0 {
        Ok(parsed)
    } else {
        Err(KuruMarketDataError::InvalidLevel {
            side,
            field,
            value: value.to_owned(),
        })
    }
}

fn parse_finite(
    field: &'static str,
    value: &str,
    side: Option<Side>,
) -> Result<f64, KuruMarketDataError> {
    value
        .parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
        .ok_or_else(|| KuruMarketDataError::InvalidLevel {
            side,
            field,
            value: value.to_owned(),
        })
}

fn ensure_market_instrument(
    instrument: &InstrumentId,
    market: &KuruMarket,
) -> Result<(), KuruRequestError> {
    if instrument == &market.instrument {
        Ok(())
    } else {
        Err(KuruRequestError::UnsupportedInstrument {
            expected: market.instrument.clone(),
            actual: instrument.clone(),
        })
    }
}

fn ensure_positive(field: &'static str, value: f64) -> Result<(), KuruRequestError> {
    if value.is_finite() && value > 0.0 {
        Ok(())
    } else {
        Err(KuruRequestError::InvalidQuantity { field, value })
    }
}

fn request_error(error: KuruRequestError) -> ExecutionError {
    ExecutionError::new(error.to_string())
}

fn client_error(error: KuruClientError) -> ExecutionError {
    ExecutionError::new(format!("Kuru client error: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug, PartialEq)]
    enum KuruCall {
        SubmitLimit(KuruLimitOrderRequest),
        SubmitIoc(KuruIocOrderRequest),
        Modify(KuruModifyOrderRequest),
        Cancel(KuruCancelOrderRequest),
        BatchUpdate(Vec<KuruCancelOrderRequest>, Vec<KuruLimitOrderRequest>),
    }

    fn expiring_pending(deadline: Instant) -> PendingSubmittedKuruTransaction {
        PendingSubmittedKuruTransaction {
            pending: PendingKuruTransaction::submit_limit(ClientOrderId::from("c1"), Side::Buy),
            action_timing: ActionLifecycleTimestamps::default(),
            action_timing_sent: false,
            poll_deadline: deadline,
        }
    }

    #[test]
    fn unconfirmed_receipts_requeue_until_the_deadline_then_report_a_fatal() {
        let (fatal_tx, fatal_rx) = mpsc::channel();
        let mut pending_by_hash = BTreeMap::new();
        let mut pending_hashes = VecDeque::new();
        pending_by_hash.insert(
            "0xaa".to_owned(),
            expiring_pending(Instant::now() + Duration::from_secs(30)),
        );

        retry_or_expire(
            "0xaa".to_owned(),
            None,
            &mut pending_by_hash,
            &mut pending_hashes,
            &fatal_tx,
        );
        assert_eq!(pending_hashes.pop_front().as_deref(), Some("0xaa"));
        assert!(pending_by_hash.contains_key("0xaa"));
        assert!(fatal_rx.try_recv().is_err());

        // A transaction that never lands must surface rather than poll forever.
        pending_by_hash.insert("0xaa".to_owned(), expiring_pending(Instant::now()));
        retry_or_expire(
            "0xaa".to_owned(),
            Some(KuruClientError::new("connection refused")),
            &mut pending_by_hash,
            &mut pending_hashes,
            &fatal_tx,
        );
        assert!(pending_hashes.is_empty());
        assert!(pending_by_hash.is_empty());
        let fatal = fatal_rx.try_recv().unwrap().to_string();
        assert!(fatal.contains("0xaa"), "{fatal}");
        assert!(fatal.contains("connection refused"), "{fatal}");
    }

    #[derive(Default)]
    struct FakeKuruClient {
        calls: Vec<KuruCall>,
        events: VecDeque<KuruOrderEvent>,
        next_error: Option<KuruClientError>,
        health_error: Option<KuruClientError>,
    }

    impl FakeKuruClient {
        fn push_event(&mut self, event: KuruOrderEvent) {
            self.events.push_back(event);
        }
    }

    impl KuruExecutionClient for FakeKuruClient {
        fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::SubmitLimit(request));
            self.next_error.take().map_or(Ok(()), Err)
        }

        fn submit_ioc(&mut self, request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::SubmitIoc(request));
            self.next_error.take().map_or(Ok(()), Err)
        }

        fn modify_order(&mut self, request: KuruModifyOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::Modify(request));
            self.next_error.take().map_or(Ok(()), Err)
        }

        fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::Cancel(request));
            self.next_error.take().map_or(Ok(()), Err)
        }

        fn batch_update(
            &mut self,
            cancels: Vec<KuruCancelOrderRequest>,
            submits: Vec<KuruLimitOrderRequest>,
        ) -> Result<(), BatchSendError<KuruClientError>> {
            self.calls.push(KuruCall::BatchUpdate(cancels, submits));
            self.next_error
                .take()
                .map_or(Ok(()), |error| Err(error.into()))
        }

        fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
            self.events.drain(..).collect()
        }

        fn check_health(&mut self) -> Result<(), KuruClientError> {
            self.health_error.take().map_or(Ok(()), Err)
        }
    }

    #[test]
    fn limit_submit_maps_to_normal_kuru_request_by_default() {
        let market = market();
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market);

        venue.submit(limit_submit(Side::Buy)).unwrap();

        assert_eq!(
            venue.client().calls,
            vec![KuruCall::SubmitLimit(KuruLimitOrderRequest {
                timestamp: 100,
                client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                market_address: "0xmarket".to_owned(),
                side: Side::Buy,
                is_buy: true,
                price: 99.5,
                size: 10.0,
                post_only: false,
            })]
        );
    }

    #[test]
    fn limit_submit_maps_explicit_post_only_to_kuru_request() {
        let market = market();
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market);
        let mut request = limit_submit(Side::Buy);
        request.post_only = true;

        venue.submit(request).unwrap();

        assert_eq!(
            venue.client().calls,
            vec![KuruCall::SubmitLimit(KuruLimitOrderRequest {
                timestamp: 100,
                client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                market_address: "0xmarket".to_owned(),
                side: Side::Buy,
                is_buy: true,
                price: 99.5,
                size: 10.0,
                post_only: true,
            })]
        );
    }

    #[test]
    fn ioc_buy_converts_base_quantity_to_quote_size_and_min_base_out() {
        let market = market();
        let request = SubmitOrderRequest {
            timestamp: 100,
            client_order_id: ClientOrderId::from("Strategy:s|Aggressor:a|buy|1"),
            actor_id: algo_mm_core::ActorId::from("Aggressor:a"),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 100.0,
            quantity: 2.5,
            post_only: false,
        };

        let kuru = to_kuru_ioc_order(&request, &market).unwrap();

        assert_eq!(kuru.size, 250.0);
        assert_eq!(kuru.min_amount_out, 2.5);
        assert_eq!(kuru.base_quantity, 2.5);
        assert!(kuru.is_buy);
        assert!(!kuru.fill_or_kill);
        assert!(!kuru.is_margin);
    }

    #[test]
    fn ioc_sell_converts_base_quantity_to_min_quote_out() {
        let market = market();
        let request = SubmitOrderRequest {
            timestamp: 100,
            client_order_id: ClientOrderId::from("Strategy:s|Aggressor:a|sell|1"),
            actor_id: algo_mm_core::ActorId::from("Aggressor:a"),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            side: Side::Sell,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 100.0,
            quantity: 2.5,
            post_only: false,
        };

        let kuru = to_kuru_ioc_order(&request, &market).unwrap();

        assert_eq!(kuru.size, 2.5);
        assert_eq!(kuru.min_amount_out, 250.0);
        assert_eq!(kuru.base_quantity, 2.5);
        assert!(!kuru.is_buy);
        assert!(!kuru.fill_or_kill);
        assert!(!kuru.is_margin);
    }

    #[test]
    fn cancel_submit_requires_venue_order_id() {
        let market = market();
        let request = CancelOrderRequest {
            timestamp: 200,
            client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
            venue_order_id: None,
            actor_id: algo_mm_core::ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            side: Side::Buy,
        };

        assert_eq!(
            to_kuru_cancel_order(&request, &market).unwrap_err(),
            KuruRequestError::MissingVenueOrderId {
                client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1")
            }
        );
    }

    #[test]
    fn cancel_submit_maps_venue_order_id_to_kuru_cancel() {
        let market = market();
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market);

        venue
            .cancel(CancelOrderRequest {
                timestamp: 200,
                client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|sell|1"),
                venue_order_id: Some(VenueOrderId::from("11560335")),
                actor_id: algo_mm_core::ActorId::from("Quoter:q"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                side: Side::Sell,
            })
            .unwrap();

        assert_eq!(
            venue.client().calls,
            vec![KuruCall::Cancel(KuruCancelOrderRequest {
                timestamp: 200,
                client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|sell|1"),
                venue_order_id: VenueOrderId::from("11560335"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                market_address: "0xmarket".to_owned(),
                side: Side::Sell,
                is_buy: false,
            })]
        );
    }

    fn requote(side: Side, post_only: bool) -> Vec<OrderRequest> {
        vec![
            OrderRequest::Cancel(CancelOrderRequest {
                timestamp: 200,
                client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|old|1"),
                venue_order_id: Some(VenueOrderId::from("11560335")),
                actor_id: algo_mm_core::ActorId::from("Quoter:q"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                side,
            }),
            OrderRequest::Submit(SubmitOrderRequest {
                post_only,
                ..limit_submit(side)
            }),
        ]
    }

    #[test]
    fn venue_sends_each_side_of_a_post_only_requote_as_one_batch_update() {
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market());

        let mut cycle = requote(Side::Sell, true);
        cycle.extend(requote(Side::Buy, true));
        venue.send_batch(&cycle).unwrap();

        // One batch per side, so a crossing replacement cannot undo the other
        // side's cancel.
        let sides: Vec<(usize, bool)> = venue
            .client()
            .calls
            .iter()
            .map(|call| match call {
                KuruCall::BatchUpdate(cancels, submits) => {
                    (cancels.len() + submits.len(), submits[0].is_buy)
                }
                other => panic!("expected a batch, got {other:?}"),
            })
            .collect();
        // In the strategy's order: sell first, then buy.
        assert_eq!(sides, [(2, false), (2, true)]);
    }

    #[test]
    fn failed_second_side_reports_both_ids_from_first_atomic_batch() {
        let client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(10.0),
                max_quote_notional: None,
            },
        );
        let mut venue = KuruExecutionVenue::new(client, market());
        let mut cycle = requote(Side::Buy, true);
        cycle.extend(requote(Side::Sell, true));
        for (index, request) in cycle.iter_mut().enumerate() {
            match request {
                OrderRequest::Cancel(cancel) => {
                    cancel.client_order_id = format!("order-{index}").into()
                }
                OrderRequest::Submit(submit) => {
                    submit.client_order_id = format!("order-{index}").into();
                    submit.quantity = if submit.side == Side::Buy { 1.0 } else { 20.0 };
                }
                _ => unreachable!(),
            }
        }
        cycle.swap(1, 2);
        let error = venue.send_batch(&cycle).unwrap_err();
        assert_eq!(
            error.sent_client_order_ids,
            vec![
                ClientOrderId::from("order-0"),
                ClientOrderId::from("order-1")
            ]
        );
        assert!(matches!(
            venue.client().inner().calls.as_slice(),
            [KuruCall::BatchUpdate(_, _)]
        ));
    }

    #[test]
    fn venue_sends_a_taker_requote_one_request_at_a_time() {
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market());

        venue.send_batch(&requote(Side::Sell, false)).unwrap();

        assert!(matches!(
            venue.client().calls.as_slice(),
            [KuruCall::Cancel(_), KuruCall::SubmitLimit(_)]
        ));
    }

    #[test]
    fn venue_keeps_the_strategy_order_when_a_cycle_can_trade() {
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market());
        let mut cycle = requote(Side::Sell, true);
        cycle.insert(
            1,
            OrderRequest::Submit(SubmitOrderRequest {
                order_type: OrderType::Ioc,
                time_in_force: TimeInForce::Ioc,
                ..limit_submit(Side::Buy)
            }),
        );

        venue.send_batch(&cycle).unwrap();

        // Cancel our ask before the IOC buy that could otherwise trade with it.
        assert!(matches!(
            venue.client().calls.as_slice(),
            [
                KuruCall::Cancel(_),
                KuruCall::SubmitIoc(_),
                KuruCall::SubmitLimit(_)
            ]
        ));
    }

    #[test]
    fn guarded_client_checks_every_batched_submit_before_inner_call() {
        let market = market();
        let submit = to_kuru_limit_order(&limit_submit(Side::Buy), &market).unwrap();
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(9.0),
                max_quote_notional: None,
            },
        );

        let error = client.batch_update(Vec::new(), vec![submit]).unwrap_err();

        assert!(error.error.message().contains("exceeds max_base_quantity"));
        assert!(error.sent_client_order_ids.is_empty());
        assert!(client.inner().calls.is_empty());
    }

    #[test]
    fn modify_submit_maps_venue_order_id_to_kuru_modify() {
        let market = market();
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market);

        venue
            .modify(ModifyOrderRequest {
                timestamp: 250,
                client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|sell|1"),
                venue_order_id: Some(VenueOrderId::from("11560335")),
                actor_id: algo_mm_core::ActorId::from("Quoter:q"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                side: Side::Sell,
                price: 101.25,
                quantity: 7.0,
            })
            .unwrap();

        assert_eq!(
            venue.client().calls,
            vec![KuruCall::Modify(KuruModifyOrderRequest {
                timestamp: 250,
                client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|sell|1"),
                venue_order_id: VenueOrderId::from("11560335"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                market_address: "0xmarket".to_owned(),
                side: Side::Sell,
                is_buy: false,
                price: 101.25,
                size: 7.0,
            })]
        );
    }

    #[test]
    fn poll_normalizes_kuru_order_events() {
        let market = market();
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market);
        venue.client_mut().push_event(KuruOrderEvent::Accepted {
            timestamp: 101,
            client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
            venue_order_id: VenueOrderId::from("11560335"),
            transaction_hash: None,
        });
        venue.client_mut().push_event(KuruOrderEvent::Filled {
            timestamp: 102,
            client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
            fill_id: "tx-1:0".to_owned(),
            side: Side::Buy,
            price: 99.0,
            quantity: 3.0,
            fee_quote: 0.01,
        });

        assert_eq!(
            venue.poll(),
            vec![
                OrderEvent::Accepted {
                    timestamp: 101,
                    client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
                    venue_order_id: VenueOrderId::from("11560335"),
                    transaction_hash: None,
                },
                OrderEvent::Filled {
                    timestamp: 102,
                    client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
                    fill_id: "tx-1:0".to_owned(),
                    liquidity: FillLiquidity::Aggressive,
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 3.0,
                    fee_quote: 0.01,
                }
            ]
        );
        assert!(venue.poll().is_empty());
    }

    #[test]
    fn unsupported_instrument_is_rejected_before_client_call() {
        let market = market();
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market);
        let mut request = limit_submit(Side::Buy);
        request.instrument = InstrumentId::from("KURU.OTHER");

        let error = venue.submit(request).unwrap_err();

        assert!(error.message().contains("does not match Kuru market"));
        assert!(venue.client().calls.is_empty());
    }

    #[test]
    fn guarded_client_delegates_order_within_limits() {
        let market = market();
        let request = to_kuru_limit_order(&limit_submit(Side::Buy), &market).unwrap();
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(10.0),
                max_quote_notional: Some(1_000.0),
            },
        );

        client.submit_limit(request.clone()).unwrap();

        assert_eq!(client.inner().calls, vec![KuruCall::SubmitLimit(request)]);
    }

    #[test]
    fn guarded_client_rejects_limit_order_over_quantity_before_inner_call() {
        let market = market();
        let request = to_kuru_limit_order(&limit_submit(Side::Buy), &market).unwrap();
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(9.0),
                max_quote_notional: Some(1_000.0),
            },
        );

        let error = client.submit_limit(request).unwrap_err();

        assert!(error.message().contains("exceeds max_base_quantity"));
        assert!(client.inner().calls.is_empty());
    }

    #[test]
    fn guarded_client_rejects_ioc_order_over_quote_notional_before_inner_call() {
        let market = market();
        let request = SubmitOrderRequest {
            timestamp: 100,
            client_order_id: ClientOrderId::from("Strategy:s|Aggressor:a|buy|1"),
            actor_id: algo_mm_core::ActorId::from("Aggressor:a"),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 500.0,
            quantity: 3.0,
            post_only: false,
        };
        let request = to_kuru_ioc_order(&request, &market).unwrap();
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(10.0),
                max_quote_notional: Some(1_000.0),
            },
        );

        let error = client.submit_ioc(request).unwrap_err();

        assert!(error.message().contains("exceeds max_quote_notional"));
        assert!(client.inner().calls.is_empty());
    }

    #[test]
    fn guarded_client_rejects_modify_order_over_quantity_before_inner_call() {
        let request = KuruModifyOrderRequest {
            timestamp: 250,
            client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|sell|1"),
            venue_order_id: VenueOrderId::from("11560335"),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            market_address: "0xmarket".to_owned(),
            side: Side::Sell,
            is_buy: false,
            price: 101.25,
            size: 11.0,
        };
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(10.0),
                max_quote_notional: Some(2_000.0),
            },
        );

        let error = client.modify_order(request).unwrap_err();

        assert!(error.message().contains("exceeds max_base_quantity"));
        assert!(client.inner().calls.is_empty());
    }

    #[test]
    fn guarded_client_delegates_cancels() {
        let request = KuruCancelOrderRequest {
            timestamp: 200,
            client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|sell|1"),
            venue_order_id: VenueOrderId::from("11560335"),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            market_address: "0xmarket".to_owned(),
            side: Side::Sell,
            is_buy: false,
        };
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(1.0),
                max_quote_notional: Some(1.0),
            },
        );

        client.cancel_order(request.clone()).unwrap();

        assert_eq!(client.inner().calls, vec![KuruCall::Cancel(request)]);
    }

    #[test]
    fn venue_check_health_delegates_to_kuru_client() {
        let mut client = FakeKuruClient::default();
        client.health_error = Some(KuruClientError::new("send worker failed"));
        let mut venue = KuruExecutionVenue::new(client, market());

        let error = venue.check_health().unwrap_err();

        assert!(error.message().contains("send worker failed"));
    }

    #[test]
    fn limit_buy_transaction_encodes_add_buy_order() {
        let market = market();
        let request = to_kuru_limit_order(&limit_submit(Side::Buy), &market).unwrap();

        let sent = limit_order_transaction(&orderbook_params(), request)
            .unwrap()
            .request;

        assert_eq!(sent.action, KuruOnchainAction::SubmitLimit);
        assert_eq!(sent.to, "0xmarket");
        assert_eq!(sent.value, 0);
        assert_eq!(
            &sent.data[..4],
            &function_selector("addBuyOrder(uint32,uint96,bool)")
        );
        assert_eq!(word_to_u128(&sent.data[4..36]).unwrap(), 99_500_000);
        assert_eq!(word_to_u128(&sent.data[36..68]).unwrap(), 10_000_000);
        assert_eq!(word_to_u128(&sent.data[68..100]).unwrap(), 0);
    }

    #[test]
    fn cancel_transaction_encodes_batch_cancel_orders() {
        let request = KuruCancelOrderRequest {
            timestamp: 200,
            client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|sell|1"),
            venue_order_id: VenueOrderId::from("11560335"),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            market_address: "0xmarket".to_owned(),
            side: Side::Sell,
            is_buy: false,
        };

        let sent = cancel_transaction(request).unwrap().request;

        assert_eq!(sent.action, KuruOnchainAction::Cancel);
        assert_eq!(
            &sent.data[..4],
            &function_selector("batchCancelOrders(uint40[])")
        );
        assert_eq!(word_to_u128(&sent.data[4..36]).unwrap(), 32);
        assert_eq!(word_to_u128(&sent.data[36..68]).unwrap(), 1);
        assert_eq!(word_to_u128(&sent.data[68..100]).unwrap(), 11_560_335);
    }

    fn transaction_request(action: KuruOnchainAction) -> KuruTransactionRequest {
        KuruTransactionRequest {
            timestamp: 1,
            client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
            action,
            to: "0x0000000000000000000000000000000000000001".to_owned(),
            data: vec![0xab, 0xcd],
            value: 0,
            gas_limit: None,
        }
    }

    fn rpc_transaction_client_config() -> KuruRpcTransactionClientConfig {
        KuruRpcTransactionClientConfig::new(
            "http://127.0.0.1:0",
            "0x0000000000000000000000000000000000000000000000000000000000000001",
        )
        .with_chain_id(10_143)
        .with_fees(100, 2)
    }

    #[test]
    fn rpc_transaction_client_uses_action_specific_default_gas_limits() {
        let client = KuruRpcTransactionClient::try_new(rpc_transaction_client_config()).unwrap();

        assert_eq!(
            client
                .gas_limit(&transaction_request(KuruOnchainAction::SubmitLimit))
                .unwrap(),
            KURU_SUBMIT_GAS_LIMIT
        );
        assert_eq!(
            client
                .gas_limit(&transaction_request(KuruOnchainAction::SubmitIoc))
                .unwrap(),
            KURU_SUBMIT_GAS_LIMIT
        );
        assert_eq!(
            client
                .gas_limit(&transaction_request(KuruOnchainAction::Cancel))
                .unwrap(),
            KURU_CANCEL_GAS_LIMIT
        );
    }

    #[test]
    fn rpc_transaction_client_explicit_gas_limit_overrides_action_defaults() {
        let client = KuruRpcTransactionClient::try_new(
            rpc_transaction_client_config().with_gas_limit(123_456),
        )
        .unwrap();

        assert_eq!(
            client
                .gas_limit(&transaction_request(KuruOnchainAction::SubmitLimit))
                .unwrap(),
            123_456
        );
        assert_eq!(
            client
                .gas_limit(&transaction_request(KuruOnchainAction::Cancel))
                .unwrap(),
            123_456
        );
        let batch = KuruOnchainAction::BatchUpdate {
            cancels: 1,
            submits: 1,
        };
        assert_eq!(
            client.gas_limit(&transaction_request(batch)).unwrap(),
            batch::gas_limit(1, 1)
        );
    }

    fn send_error(message: &str) -> KuruClientError {
        // The shape `post_json_rpc` produces for a node-reported send failure.
        KuruClientError::new(format!(
            "rpc eth_sendRawTransactionSync returned error -32000: {message}"
        ))
    }

    /// A false negative here reuses a nonce the chain has moved past; a false
    /// positive throws away a sequence that was still good.
    #[test]
    fn nonce_error_detector_matches_common_rpc_nonce_errors() {
        for message in [
            "nonce too low",
            "nonce too high",
            "invalid nonce",
            "incorrect nonce",
            "nonce has already been used",
            "Nonce Too Low: next nonce 42, tx nonce 41",
        ] {
            assert!(is_nonce_error(&send_error(message)), "{message}");
        }
        for message in [
            "execution reverted",
            "insufficient funds for gas * price + value",
            "already known",
        ] {
            assert!(!is_nonce_error(&send_error(message)), "{message}");
        }
    }

    #[test]
    fn async_client_rejects_modify_requests() {
        let transaction_client =
            KuruRpcTransactionClient::try_new(rpc_transaction_client_config()).unwrap();
        let mut client = KuruAsyncExecutionClient::new(transaction_client, orderbook_params());

        let error = client
            .modify_order(KuruModifyOrderRequest {
                timestamp: 250,
                client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|sell|1"),
                venue_order_id: VenueOrderId::from("11560335"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                market_address: "0xmarket".to_owned(),
                side: Side::Sell,
                is_buy: false,
                price: 101.25,
                size: 7.0,
            })
            .unwrap_err();

        assert!(error.message().contains("modify is not supported"));
    }

    fn submit_receipt(success: bool, logs: Vec<KuruTransactionLog>) -> KuruTransactionReceipt {
        KuruTransactionReceipt {
            tx_hash: "0xtx1".to_owned(),
            timestamp: 300,
            receipt_poll_start_ts: 250,
            chain_block_ts: None,
            success,
            logs,
        }
    }

    fn submit_limit_pending() -> PendingKuruTransaction {
        let market = market();
        let request = to_kuru_limit_order(&limit_submit(Side::Buy), &market).unwrap();
        limit_order_transaction(&orderbook_params(), request)
            .unwrap()
            .pending
    }

    #[test]
    fn order_created_log_maps_to_acceptance() {
        let receipt = submit_receipt(true, vec![order_created_log(42)]);

        let events =
            events_for_kuru_receipt(&submit_limit_pending(), &receipt, &orderbook_params());

        assert_eq!(
            events,
            vec![KuruOrderEvent::Accepted {
                timestamp: 300,
                client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
                venue_order_id: VenueOrderId::from("42"),
                transaction_hash: Some("0xtx1".to_owned()),
            }]
        );
    }

    #[test]
    fn trade_log_maps_to_fill() {
        let receipt = submit_receipt(
            true,
            vec![
                order_created_log(42),
                trade_log(42, 99_500_000_000_000_000_000, 2_500_000),
            ],
        );

        let events =
            events_for_kuru_receipt(&submit_limit_pending(), &receipt, &orderbook_params());

        assert_eq!(
            events,
            vec![
                KuruOrderEvent::Accepted {
                    timestamp: 300,
                    client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
                    venue_order_id: VenueOrderId::from("42"),
                    transaction_hash: Some("0xtx1".to_owned()),
                },
                KuruOrderEvent::Filled {
                    timestamp: 300,
                    client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
                    fill_id: "0xtx1:7".to_owned(),
                    side: Side::Buy,
                    price: 99.5,
                    quantity: 2.5,
                    fee_quote: 0.0,
                }
            ]
        );
    }

    #[test]
    fn reverted_submit_receipt_maps_to_rejection() {
        let receipt = submit_receipt(false, Vec::new());

        let events =
            events_for_kuru_receipt(&submit_limit_pending(), &receipt, &orderbook_params());

        assert_eq!(
            events,
            vec![KuruOrderEvent::Rejected {
                timestamp: 300,
                client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
                reason: "transaction reverted".to_owned(),
                transaction_hash: Some("0xtx1".to_owned()),
            }]
        );
    }

    #[test]
    fn evm_signer_derives_address_from_private_key() {
        let signer = EvmLocalSigner::from_private_key_hex(
            "0x0000000000000000000000000000000000000000000000000000000000000001",
        )
        .unwrap();

        assert_eq!(
            signer.address_hex(),
            "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf"
        );
    }

    #[test]
    fn evm_signer_builds_typed_eip1559_transaction() {
        let signer = EvmLocalSigner::from_private_key_hex(
            "0x0000000000000000000000000000000000000000000000000000000000000001",
        )
        .unwrap();
        let transaction = Eip1559Transaction {
            chain_id: 10_143,
            nonce: 7,
            max_priority_fee_per_gas: 1_000_000_000,
            max_fee_per_gas: 1_000_000_000,
            gas_limit: 250_000,
            to: [0x11; 20],
            value: 0,
            data: vec![0xab, 0xcd],
        };

        let raw = signer.sign_eip1559(&transaction).unwrap();

        assert_eq!(raw[0], 0x02);
        assert!(raw.len() > transaction.rlp_unsigned().len());
    }

    #[test]
    fn rlp_encoder_matches_small_known_values() {
        assert_eq!(rlp_u128(0), vec![0x80]);
        assert_eq!(rlp_u128(15), vec![0x0f]);
        assert_eq!(rlp_bytes(b"dog"), vec![0x83, b'd', b'o', b'g']);
        assert_eq!(
            rlp_list(&[rlp_bytes(b"cat"), rlp_bytes(b"dog")]),
            vec![0xc8, 0x83, b'c', b'a', b't', 0x83, b'd', b'o', b'g']
        );
    }

    #[test]
    fn depth_snapshot_builds_sorted_feed() {
        let snapshot: KuruDepthSnapshot = serde_json::from_str(
            r#"{
                "lastUpdateId": 54467392,
                "E": 1711000000000,
                "T": 1711000000,
                "bids": [["100.50", "10.5"], ["100.49", "5.0"]],
                "asks": [["100.51", "8.2"], ["100.52", "12.0"]]
            }"#,
        )
        .unwrap();

        let feed = snapshot.to_feed(&market()).unwrap();

        assert_eq!(snapshot.timestamp(), 1_711_000_000_000_000_000);
        assert_eq!(feed.best_bid().unwrap().price, 100.50);
        assert_eq!(feed.best_bid().unwrap().quantity, 10.5);
        assert_eq!(feed.best_ask().unwrap().price, 100.51);
        assert_eq!(feed.best_ask().unwrap().quantity, 8.2);
    }

    #[test]
    fn depth_update_applies_to_feed_and_reports_qty_before_after() {
        let update: KuruDepthUpdate = serde_json::from_str(
            r#"{
                "e": "depthUpdate",
                "E": 1711000000000,
                "T": 1711000000,
                "s": "MON_USDC",
                "U": 1234567,
                "u": 1234567,
                "b": [["100.50", "10.5"], ["100.49", "5.0"]],
                "a": [["100.51", "0"], ["100.52", "12.0"]]
            }"#,
        )
        .unwrap();
        let mut feed = Feed::from_levels(
            "KURU.MONUSDC",
            vec![FeedBookLevel::aggregate(100.50, 1.0)],
            vec![FeedBookLevel::aggregate(100.51, 8.2)],
        );

        let updates = update.apply_to_feed(&market(), &mut feed).unwrap();

        assert_eq!(
            updates,
            vec![
                BookUpdate::new(1_711_000_000_000_000_000, Side::Buy, 100.50, 1.0, 10.5),
                BookUpdate::new(1_711_000_000_000_000_000, Side::Buy, 100.49, 0.0, 5.0),
                BookUpdate::new(1_711_000_000_000_000_000, Side::Sell, 100.51, 8.2, 0.0),
                BookUpdate::new(1_711_000_000_000_000_000, Side::Sell, 100.52, 0.0, 12.0),
            ]
        );
        assert_eq!(feed.buy_book().quantity_at(100.50), 10.5);
        assert_eq!(feed.sell_book().quantity_at(100.51), 0.0);
        assert_eq!(feed.best_ask().unwrap().price, 100.52);
    }

    #[test]
    fn depth_update_rejects_wrong_symbol() {
        let update = KuruDepthUpdate {
            event_type: "depthUpdate".to_owned(),
            event_time_ms: 1711000000000,
            block_time_s: 1711000000,
            symbol: "ETHUSDC".to_owned(),
            first_update_id: 1,
            final_update_id: 1,
            bids: Vec::new(),
            asks: Vec::new(),
        };
        let mut feed = Feed::new("KURU.MONUSDC");

        assert_eq!(
            update.apply_to_feed(&market(), &mut feed).unwrap_err(),
            KuruMarketDataError::UnsupportedSymbol {
                expected: "MON_USDC".to_owned(),
                actual: "ETHUSDC".to_owned(),
            }
        );
    }

    #[test]
    fn orderbook_trade_normalizes_with_explicit_side_semantics() {
        let trade = KuruOrderBookTradeEvent {
            timestamp_ms: 1711000000000,
            order_id: VenueOrderId::from("11560335"),
            market_address: "0xmarket".to_owned(),
            maker: "0xmaker".to_owned(),
            taker: "0xtaker".to_owned(),
            origin: "0xorigin".to_owned(),
            is_buy: true,
            price: "100.25".to_owned(),
            updated_size: "2.0".to_owned(),
            filled_size: "3.5".to_owned(),
        };

        assert_eq!(
            trade
                .to_trade_update(KuruTradeSideMode::MakerOrder)
                .unwrap(),
            TradeUpdate::new(1_711_000_000_000_000_000, Side::Buy, 100.25, 3.5)
        );
        assert_eq!(
            trade.to_trade_update(KuruTradeSideMode::Taker).unwrap(),
            TradeUpdate::new(1_711_000_000_000_000_000, Side::Sell, 100.25, 3.5)
        );
    }

    #[test]
    fn depth_snapshot_request_builds_rest_query_params() {
        let request = KuruDepthSnapshotRequest::new("MON_USDC")
            .with_limit(500)
            .unwrap()
            .with_state(KuruBookState::Finalized);

        assert_eq!(
            request.query_params(),
            [
                ("symbol", "MON_USDC".to_owned()),
                ("limit", "500".to_owned()),
                ("state", "finalized".to_owned()),
            ]
        );
        assert_eq!(
            KuruDepthSnapshotRequest::new("MON_USDC")
                .with_limit(0)
                .unwrap_err()
                .to_string(),
            "invalid Kuru market-data request: depth limit must be between 1 and 5000, got 0"
        );
    }

    #[test]
    fn http_market_data_client_builds_depth_endpoint() {
        let client = KuruHttpMarketDataClient::with_base_url("https://exchange.kuru.io/");

        assert_eq!(client.endpoint(), "https://exchange.kuru.io/api/v3/depth");
    }

    #[test]
    fn websocket_subscription_messages_match_kuru_stream_names() {
        let subscriptions = [
            KuruWebSocketSubscription::depth("MON_USDC"),
            KuruWebSocketSubscription::depth_for_state("MON_USDC", KuruBookState::Voted),
            KuruWebSocketSubscription::trade("ETHUSDC"),
        ];

        let message = KuruWebSocketControlMessage::subscribe(&subscriptions, 42)
            .to_json()
            .unwrap();

        assert_eq!(
            message,
            r#"{"method":"SUBSCRIBE","params":["mon_usdc@depth","mon_usdc@depth@voted","ethusdc@trade"],"id":42}"#
        );
    }

    #[test]
    fn websocket_decoder_ignores_subscription_ack_and_decodes_depth_updates() {
        assert_eq!(
            decode_kuru_market_data_message(r#"{"result":null,"id":1}"#).unwrap(),
            None
        );

        let decoded = decode_kuru_market_data_message(
            r#"{
                "e": "depthUpdate",
                "E": 1711000000000,
                "T": 1711000000,
                "s": "MON_USDC",
                "U": 1234567,
                "u": 1234567,
                "b": [["100.50", "10.5"]],
                "a": [["100.51", "8.2"]]
            }"#,
        )
        .unwrap();

        assert!(matches!(decoded, Some(KuruMarketDataEvent::Depth(_))));
    }

    #[test]
    fn websocket_decoder_decodes_wrapped_trade_updates() {
        let decoded = decode_kuru_market_data_message(
            r#"{
                "stream": "mon_usdc@trade",
                "data": {
                    "e": "trade",
                    "E": 1711000000000,
                    "T": 1711000000,
                    "s": "MON_USDC",
                    "t": "123456",
                    "p": "100.50",
                    "q": "10.5",
                    "b": 54467392,
                    "m": false,
                    "M": true
                }
            }"#,
        )
        .unwrap();

        let Some(KuruMarketDataEvent::Trade(trade)) = decoded else {
            panic!("expected trade update");
        };
        assert_eq!(
            trade
                .to_trade_update_for_market(&market(), KuruTradeSideMode::Taker)
                .unwrap(),
            TradeUpdate::new(1_711_000_000_000_000_000, Side::Buy, 100.50, 10.5)
        );
        assert_eq!(
            trade
                .to_trade_update_for_market(&market(), KuruTradeSideMode::MakerOrder)
                .unwrap(),
            TradeUpdate::new(1_711_000_000_000_000_000, Side::Sell, 100.50, 10.5)
        );
    }

    fn market() -> KuruMarket {
        KuruMarket::with_symbol("KURU.MONUSDC", "0xmarket", "MON_USDC")
    }

    fn orderbook_params() -> KuruOrderBookParams {
        KuruOrderBookParams::new(1_000_000, 1_000_000, 6, 6)
    }

    fn order_created_log(order_id: u64) -> KuruTransactionLog {
        let mut data = Vec::new();
        push_word_u128(&mut data, u128::from(order_id));
        push_word_u128(&mut data, 0);
        push_word_u128(&mut data, 10_000_000);
        push_word_u128(&mut data, 99_500_000);
        push_word_bool(&mut data, true);
        KuruTransactionLog {
            address: "0xmarket".to_owned(),
            topic0: event_topic_hex("OrderCreated(uint40,address,uint96,uint32,bool)"),
            data,
            log_index: Some("0x6".to_owned()),
        }
    }

    fn trade_log(order_id: u64, price_raw: u128, filled_size_raw: u128) -> KuruTransactionLog {
        let mut data = Vec::new();
        push_word_u128(&mut data, u128::from(order_id));
        push_word_u128(&mut data, 0);
        push_word_bool(&mut data, true);
        push_word_u128(&mut data, price_raw);
        push_word_u128(&mut data, 7_500_000);
        push_word_u128(&mut data, 0);
        push_word_u128(&mut data, 0);
        push_word_u128(&mut data, filled_size_raw);
        KuruTransactionLog {
            address: "0xmarket".to_owned(),
            topic0: KURU_TRADE_TOPIC0.to_owned(),
            data,
            log_index: Some("0x7".to_owned()),
        }
    }

    fn limit_submit(side: Side) -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: 100,
            client_order_id: ClientOrderId::from(format!(
                "Strategy:s|Quoter:q|{}|1",
                if side == Side::Buy { "buy" } else { "sell" }
            )),
            actor_id: algo_mm_core::ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            side,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 99.5,
            quantity: 10.0,
            post_only: false,
        }
    }
}
