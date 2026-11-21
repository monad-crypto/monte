use algo_mm_config::{ConfigError, KuruVenueConfig, RuntimeConfig, VenueConfig};
use algo_mm_core::{InstrumentId, InternalOrderId, VenueOrderId};
use algo_mm_engine::{
    BookSnapshot, ClockTick, EventLoopClockConfig, EventLoopConfigError, EventLoopHandler,
    MarketDataPacket, MarketDataUpdate, MarketDataUpdatePayload, SourceExchange, TradeOrderUpdate,
    VenueEventLoop,
};
use algo_mm_execution::{
    CancelOrderIdentifier, ExecutionVenue, FillLiquidity, LiveOrder, OrderEvent, OrderStatus,
};
use algo_mm_feed::Feed;
use algo_mm_post_trade::{
    AsyncPostTradeSink, JsonlPostTradeWriter, PostTradeLogWriter, PostTradeSink,
    derived_csv_paths_from_jsonl,
};
use algo_mm_signals::SignalRegistry;
use algo_mm_strategy::{
    RuntimeBuildOptions, StrategyEngine, StrategyEngineBuildError, StrategyEngineCycle,
    StrategyEngineOrderEventCycle, StrategyRunner, StrategyRunnerError,
    cancel_identifier_for_exchange,
};
use algo_mm_venues::kuru::{
    GuardedKuruExecutionClient, KuruBookState, KuruDepthSnapshot, KuruDepthSnapshotRequest,
    KuruDepthUpdate, KuruExecutionClient, KuruExecutionLimits, KuruExecutionVenue, KuruMarket,
    KuruMarketDataClient, KuruMarketDataClientError, KuruMarketDataError, KuruOrderBookTradeEvent,
    KuruTradeSideMode, KuruTradeStreamUpdate,
};
pub mod crystal;
pub mod hellotrade;
mod onchain;
pub mod perpl;
pub mod venue_position;
pub mod wallet_lock;
pub mod wallet_telemetry;
pub mod worker_venue;

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter};
use std::path::{Path, PathBuf};

pub type RuntimeJsonlPostTradeSink = JsonlPostTradeWriter<BufWriter<File>>;
pub type RuntimeFilePostTradeSink =
    PostTradeLogWriter<BufWriter<File>, BufWriter<File>, BufWriter<File>>;
pub type RuntimePostTradeSink = AsyncPostTradeSink<RuntimeFilePostTradeSink>;
pub const DEFAULT_POST_TRADE_QUEUE_CAPACITY: usize = 65_536;

#[derive(Debug)]
pub enum RuntimeBuildError {
    Config(ConfigError),
    EventLoop(EventLoopConfigError),
    Strategy(StrategyEngineBuildError),
    Io(io::Error),
    MissingField(&'static str),
    InvalidField {
        field: &'static str,
        message: String,
    },
    UnsupportedVenue(String),
    /// A venue's startup checks or connection failed.
    Venue(String),
}

#[derive(Debug)]
pub enum KuruRuntimeError<SinkError> {
    MarketData(KuruMarketDataError),
    MarketDataClient(KuruMarketDataClientError),
    Runner(StrategyRunnerError<SinkError>),
}

impl<SinkError> From<KuruMarketDataError> for KuruRuntimeError<SinkError> {
    fn from(error: KuruMarketDataError) -> Self {
        Self::MarketData(error)
    }
}

impl<SinkError> From<StrategyRunnerError<SinkError>> for KuruRuntimeError<SinkError> {
    fn from(error: StrategyRunnerError<SinkError>) -> Self {
        Self::Runner(error)
    }
}

impl<SinkError> From<KuruMarketDataClientError> for KuruRuntimeError<SinkError> {
    fn from(error: KuruMarketDataClientError) -> Self {
        Self::MarketDataClient(error)
    }
}

pub struct KuruRuntime<C, S> {
    pub runner: StrategyRunner<KuruExecutionVenue<C>, S>,
    pub event_loop: VenueEventLoop,
    pub feed: Feed,
    pub trade_side_mode: KuruTradeSideMode,
}

impl<C, S> KuruRuntime<C, S>
where
    C: KuruExecutionClient,
    S: PostTradeSink,
{
    pub fn new(
        runner: StrategyRunner<KuruExecutionVenue<C>, S>,
        instrument: impl Into<InstrumentId>,
        event_loop: VenueEventLoop,
        trade_side_mode: KuruTradeSideMode,
    ) -> Self {
        Self {
            runner,
            event_loop,
            feed: Feed::new(instrument),
            trade_side_mode,
        }
    }

    pub fn from_config(
        config: &RuntimeConfig,
        client: C,
        sink: S,
        signal_registry: &SignalRegistry,
        trade_side_mode: KuruTradeSideMode,
    ) -> Result<Self, RuntimeBuildError> {
        Self::from_config_with_prod_strategy_id(
            config,
            client,
            sink,
            signal_registry,
            trade_side_mode,
            0,
        )
    }

    pub fn from_config_with_prod_strategy_id(
        config: &RuntimeConfig,
        client: C,
        sink: S,
        signal_registry: &SignalRegistry,
        trade_side_mode: KuruTradeSideMode,
        prod_strategy_id: u64,
    ) -> Result<Self, RuntimeBuildError> {
        let instrument = config
            .venue
            .instrument()
            .cloned()
            .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
        let runner = build_kuru_runner_with_prod_strategy_id(
            config,
            client,
            sink,
            signal_registry,
            prod_strategy_id,
        )?;
        let event_loop = VenueEventLoop::live(EventLoopClockConfig::from_signal_configs(
            &config.strategy.signals,
        )?);
        Ok(Self::new(runner, instrument, event_loop, trade_side_mode))
    }

    pub fn market(&self) -> &KuruMarket {
        self.runner.venue.market()
    }

    /// A depth snapshot is a whole book, so it reaches the engine as a
    /// snapshot rather than as the level updates it implies. That is what
    /// seeds the engine's feed; a strategy quotes nothing until every feed it
    /// trades on has applied one.
    pub fn on_depth_snapshot(
        &mut self,
        snapshot: &KuruDepthSnapshot,
    ) -> Result<Vec<StrategyEngineCycle>, KuruRuntimeError<S::Error>> {
        let market = self.market().clone();
        snapshot.apply_to_feed(&market, &mut self.feed)?;
        let packet = MarketDataPacket::book_snapshot(BookSnapshot::new(
            snapshot.timestamp(),
            market.instrument.clone(),
            self.feed.buy_book().levels().to_vec(),
            self.feed.sell_book().levels().to_vec(),
        ));
        self.on_market_data_packet(packet)
    }

    pub fn load_depth_snapshot<M>(
        &mut self,
        market_data: &M,
        limit: u16,
        state: KuruBookState,
    ) -> Result<Vec<StrategyEngineCycle>, KuruRuntimeError<S::Error>>
    where
        M: KuruMarketDataClient,
    {
        let request = KuruDepthSnapshotRequest::for_market(self.market())
            .with_limit(limit)?
            .with_state(state);
        let snapshot = market_data.depth_snapshot(&request)?;
        self.on_depth_snapshot(&snapshot)
    }

    pub fn on_depth_update(
        &mut self,
        update: &KuruDepthUpdate,
    ) -> Result<Vec<StrategyEngineCycle>, KuruRuntimeError<S::Error>> {
        let market = self.market().clone();
        let updates = update.apply_to_feed(&market, &mut self.feed)?;
        self.apply_book_updates(updates)
    }

    pub fn on_trade_event(
        &mut self,
        event: &KuruOrderBookTradeEvent,
    ) -> Result<Vec<StrategyEngineCycle>, KuruRuntimeError<S::Error>> {
        let instrument = self.market().instrument.clone();
        let update = event.to_trade_update(self.trade_side_mode)?;
        self.on_market_data_packet(MarketDataPacket::trade_update(instrument, update))
    }

    pub fn on_trade_stream_update(
        &mut self,
        update: &KuruTradeStreamUpdate,
    ) -> Result<Vec<StrategyEngineCycle>, KuruRuntimeError<S::Error>> {
        let market = self.market().clone();
        let update = update.to_trade_update_for_market(&market, self.trade_side_mode)?;
        self.on_market_data_packet(MarketDataPacket::trade_update(market.instrument, update))
    }

    pub fn poll_venue(
        &mut self,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, KuruRuntimeError<S::Error>> {
        Ok(self.runner.poll_venue()?)
    }

    fn apply_book_updates(
        &mut self,
        updates: Vec<algo_mm_feed::BookUpdate>,
    ) -> Result<Vec<StrategyEngineCycle>, KuruRuntimeError<S::Error>> {
        if updates.is_empty() {
            return Ok(Vec::new());
        }
        let instrument = self.market().instrument.clone();
        let packet = MarketDataPacket::new(
            updates
                .into_iter()
                .map(|update| MarketDataUpdate::book_update(instrument.clone(), update))
                .collect(),
        );
        self.on_market_data_packet(packet)
    }

    pub fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
    ) -> Result<Vec<StrategyEngineCycle>, KuruRuntimeError<S::Error>> {
        let mut handler = KuruRuntimeLoopHandler {
            runner: &mut self.runner,
            cycles: Vec::new(),
        };
        // No wall-clock loop drives this runtime, so its clocks run on packet
        // time: the ticks due before the packet, then those due with it.
        let timestamp = packet.timestamp();
        self.event_loop
            .emit_clocks_before(timestamp, false, &mut handler)?;
        self.event_loop
            .process_live_packet(packet, timestamp, &mut handler)?;
        self.event_loop
            .emit_clocks_before(timestamp, true, &mut handler)?;
        Ok(handler.cycles)
    }
}

struct KuruRuntimeLoopHandler<'a, C, S> {
    runner: &'a mut StrategyRunner<KuruExecutionVenue<C>, S>,
    cycles: Vec<StrategyEngineCycle>,
}

impl<C, S> EventLoopHandler for KuruRuntimeLoopHandler<'_, C, S>
where
    C: KuruExecutionClient,
    S: PostTradeSink,
{
    type Error = KuruRuntimeError<S::Error>;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<(), Self::Error> {
        if tick.has_time_clock() {
            self.cycles.push(
                self.runner
                    .on_time_clock(tick.timestamp_ns, &tick.time_clock_intervals_ns)?,
            );
        }
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<(), Self::Error> {
        process_kuru_market_data_order_fills(self.runner, &packet)?;
        self.cycles.push(self.runner.on_market_data_packet(packet)?);
        Ok(())
    }
}

pub fn process_kuru_market_data_order_fills<V, S>(
    runner: &mut StrategyRunner<V, S>,
    packet: &MarketDataPacket,
) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>>
where
    V: ExecutionVenue,
    S: PostTradeSink,
{
    if !has_kuru_trade_order(packet) {
        return Ok(Vec::new());
    }
    let events = kuru_market_data_order_fill_events(
        packet,
        runner.engine.order_manager.orders().values().collect(),
    );
    let mut cycles = Vec::with_capacity(events.len());
    for event in events {
        cycles.push(runner.on_order_event(event)?);
    }
    Ok(cycles)
}

/// Whether `packet` carries a Kuru trade against a resting order, the only
/// update fill matching reads. The order manager keeps every order it has
/// seen, so collecting them costs more the longer a strategy runs; most
/// packets are other venues' and skip it.
fn has_kuru_trade_order(packet: &MarketDataPacket) -> bool {
    packet.updates().iter().any(|update| {
        matches!(
            update.payload,
            MarketDataUpdatePayload::TradeOrder(
                TradeOrderUpdate::Kuru(_) | TradeOrderUpdate::Kuru2(_)
            )
        )
    })
}

/// Whether `packet` carries a KURU2 maker fill of `account_id`, the only
/// update [`kuru2_unmatched_own_fills`] can return.
pub fn has_kuru2_fill_of(packet: &MarketDataPacket, account_id: u64) -> bool {
    packet.updates().iter().any(|update| {
        matches!(
            &update.payload,
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(trade))
                if trade.maker_account_id == account_id
        )
    })
}

fn kuru_market_data_order_fill_events(
    packet: &MarketDataPacket,
    orders: Vec<&LiveOrder>,
) -> Vec<OrderEvent> {
    let mut events = Vec::new();
    for update in packet.updates() {
        if let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(trade)) = &update.payload
        {
            events.extend(kuru2_market_data_order_fill(update, trade, &orders));
            continue;
        }
        let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(trade)) = &update.payload
        else {
            continue;
        };
        let venue_order_id = trade.order_id.to_string();
        let Some(order) = orders.iter().copied().find(|order| {
            order.is_open()
                && &order.instrument == update.instrument()
                && order
                    .venue_order_id
                    .as_ref()
                    .is_some_and(|id| id.as_str() == venue_order_id)
        }) else {
            continue;
        };
        events.push(OrderEvent::Filled {
            timestamp: trade.trade_update.timestamp,
            internal_order_id: order.internal_order_id.clone(),
            fill_id: kuru_market_data_order_fill_id(trade),
            liquidity: FillLiquidity::Passive,
            side: trade.maker_side,
            price: trade.price,
            quantity: trade.filled_size,
            fee_quote: 0.0,
            transaction_hash: trade_transaction_hash(&trade.order_book_update),
            left_book: false,
        });
    }
    events
}

/// The transaction a market data trade happened in, when the stream names it.
fn trade_transaction_hash(update: &algo_mm_feed::OrderBookUpdate) -> Option<String> {
    update
        .book_update
        .blockchain_attrs
        .as_ref()
        .and_then(|attrs| attrs.transaction_hash.clone())
}

/// A KURU2 maker fill against one of our resting orders. Order ids are
/// unique within a market, and the fill id is the market's trade id, which a
/// receipt names the same way.
fn kuru2_market_data_order_fill(
    update: &algo_mm_engine::MarketDataUpdate,
    trade: &algo_mm_engine::Kuru2TradeOrderUpdate,
    orders: &[&LiveOrder],
) -> Option<OrderEvent> {
    let fill = Kuru2PassiveFill::new(trade);
    let order = kuru2_fill_order(update, &fill.venue_order_id, orders)?;
    Some(fill.filled(order.internal_order_id.clone()))
}

/// The order a KURU2 maker fill is against, found by the venue order id its
/// receipt gave it (unique within a market). Usually it is open; it can also
/// be one we already saw canceled, when the trade happened a block before the
/// cancel and its market data arrived after the cancel's receipt. That fill
/// still happened, so it applies to the canceled order.
fn kuru2_fill_order<'a>(
    update: &algo_mm_engine::MarketDataUpdate,
    venue_order_id: &VenueOrderId,
    orders: &[&'a LiveOrder],
) -> Option<&'a LiveOrder> {
    let named = || {
        orders.iter().copied().filter(|order| {
            &order.instrument == update.instrument()
                && order.venue_order_id.as_ref() == Some(venue_order_id)
        })
    };
    named()
        .find(|order| order.is_open())
        .or_else(|| named().find(|order| order.status == OrderStatus::Canceled))
}

/// A KURU2 maker fill from market data, before it is matched to an order.
#[derive(Clone, Debug, PartialEq)]
pub struct Kuru2PassiveFill {
    pub venue_order_id: VenueOrderId,
    pub timestamp: u64,
    pub fill_id: String,
    pub side: algo_mm_core::Side,
    pub price: f64,
    pub quantity: f64,
    pub fee_quote: f64,
    pub transaction_hash: Option<String>,
    /// The fill took the order's whole remaining size.
    pub left_book: bool,
}

impl Kuru2PassiveFill {
    fn new(trade: &algo_mm_engine::Kuru2TradeOrderUpdate) -> Self {
        Self {
            venue_order_id: VenueOrderId::from(trade.order_id.to_string()),
            timestamp: trade.trade_update.timestamp,
            fill_id: algo_mm_venues::kuru::v2::fill_id(trade.trade_id),
            side: trade.maker_side,
            price: trade.price,
            quantity: trade.filled_size,
            fee_quote: trade.maker_fee_quote,
            transaction_hash: trade_transaction_hash(&trade.order_book_update),
            left_book: trade.remaining_size_raw == 0,
        }
    }

    pub fn filled(&self, internal_order_id: InternalOrderId) -> OrderEvent {
        OrderEvent::Filled {
            timestamp: self.timestamp,
            internal_order_id,
            fill_id: self.fill_id.clone(),
            liquidity: FillLiquidity::Passive,
            side: self.side,
            price: self.price,
            quantity: self.quantity,
            fee_quote: self.fee_quote,
            transaction_hash: self.transaction_hash.clone(),
            left_book: self.left_book,
        }
    }
}

/// KURU2 maker fills of `account_id` in `packet` that match no open order.
///
/// Market data can carry a fill before the receipt that tells us the order's
/// id: an order placed and filled in the same block. These are ours, so the
/// caller holds them until the order's acceptance names it, rather than
/// dropping them as fills of someone else's order. A fill of an order we
/// already know, open or canceled, is not one of these.
pub fn kuru2_unmatched_own_fills(
    packet: &MarketDataPacket,
    orders: &[&LiveOrder],
    account_id: u64,
) -> Vec<Kuru2PassiveFill> {
    packet
        .updates()
        .iter()
        .filter_map(|update| match &update.payload {
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(trade))
                if trade.maker_account_id == account_id =>
            {
                let fill = Kuru2PassiveFill::new(trade);
                kuru2_fill_order(update, &fill.venue_order_id, orders)
                    .is_none()
                    .then_some(fill)
            }
            _ => None,
        })
        .collect()
}

fn kuru_market_data_order_fill_id(trade: &algo_mm_engine::KuruTradeOrderUpdate) -> String {
    if let Some(attrs) = trade
        .order_book_update
        .book_update
        .blockchain_attrs
        .as_ref()
    {
        if let Some(transaction_hash) = attrs.transaction_hash.as_ref() {
            return format!("{}:{}", transaction_hash, attrs.log_index);
        }
        if let Some(transaction_index) = attrs.transaction_index {
            return format!(
                "kuru:{}:{}:{}",
                attrs.block_number, transaction_index, attrs.log_index
            );
        }
        return format!("kuru:{}:{}", attrs.block_number, attrs.log_index);
    }
    format!(
        "kuru:{}:{}:{}:{}",
        trade.order_id,
        trade.trade_update.timestamp,
        trade.filled_size_raw,
        trade.remaining_size_raw
    )
}

impl fmt::Display for RuntimeBuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(error) => error.fmt(f),
            Self::EventLoop(error) => error.fmt(f),
            Self::Strategy(error) => write!(f, "{error:?}"),
            Self::Io(error) => error.fmt(f),
            Self::MissingField(field) => write!(f, "missing runtime config field {field}"),
            Self::InvalidField { field, message } => {
                write!(f, "invalid runtime config field {field}: {message}")
            }
            Self::UnsupportedVenue(venue_type) => write!(f, "unsupported venue type {venue_type}"),
            Self::Venue(message) => write!(f, "venue setup failed: {message}"),
        }
    }
}

impl std::error::Error for RuntimeBuildError {}

impl From<ConfigError> for RuntimeBuildError {
    fn from(error: ConfigError) -> Self {
        Self::Config(error)
    }
}

impl From<EventLoopConfigError> for RuntimeBuildError {
    fn from(error: EventLoopConfigError) -> Self {
        Self::EventLoop(error)
    }
}

impl From<StrategyEngineBuildError> for RuntimeBuildError {
    fn from(error: StrategyEngineBuildError) -> Self {
        Self::Strategy(error)
    }
}

impl From<io::Error> for RuntimeBuildError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub fn build_runtime_options(
    config: &RuntimeConfig,
) -> Result<RuntimeBuildOptions, RuntimeBuildError> {
    build_runtime_options_with_prod_strategy_id(config, 0)
}

pub fn build_runtime_options_with_prod_strategy_id(
    config: &RuntimeConfig,
    prod_strategy_id: u64,
) -> Result<RuntimeBuildOptions, RuntimeBuildError> {
    let strategy_id = config
        .strategy_id
        .clone()
        .ok_or(RuntimeBuildError::MissingField("strategy_id"))?;
    let instrument = config
        .venue
        .instrument()
        .cloned()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let tick_size = config
        .venue
        .tick_size()
        .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;

    let options = RuntimeBuildOptions::new(tick_size)
        .with_strategy_id(strategy_id)
        .with_prod_strategy_id(prod_strategy_id)
        .with_cancel_identifier_for_instrument(
            instrument.clone(),
            cancel_identifier_for_venue(&config.venue),
        )
        .with_tick_size(instrument, tick_size);
    Ok(options)
}

fn cancel_identifier_for_venue(venue: &VenueConfig) -> CancelOrderIdentifier {
    cancel_identifier_for_exchange(&match venue {
        VenueConfig::Kuru(_) => SourceExchange::Kuru,
        VenueConfig::Kuru2(_) => SourceExchange::Kuru2,
        VenueConfig::Perpl(_) => SourceExchange::Perpl,
        VenueConfig::Crystal(_) => SourceExchange::Crystal,
        VenueConfig::HelloTrade(_) => SourceExchange::HelloTrade,
    })
}

pub fn build_kuru_market(venue_config: &VenueConfig) -> Result<KuruMarket, RuntimeBuildError> {
    let venue = ensure_kuru_venue(venue_config)?;
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    // KURU2 trades on chain only, so it needs no exchange symbol; name the
    // market after its instrument.
    let symbol = match (venue_config, &venue.symbol) {
        (_, Some(symbol)) => symbol.clone(),
        (VenueConfig::Kuru2(_), None) => instrument
            .as_str()
            .split_once('.')
            .map_or(instrument.as_str(), |(_, symbol)| symbol)
            .to_owned(),
        (_, None) => return Err(RuntimeBuildError::MissingField("venue.symbol")),
    };
    Ok(KuruMarket::with_symbol(
        instrument,
        venue
            .market_address
            .clone()
            .ok_or(RuntimeBuildError::MissingField("venue.market_address"))?,
        symbol,
    ))
}

/// The AccountCore account a KURU2 venue trades, if configured; otherwise the
/// signer's own root account is used.
pub fn kuru2_account_id(venue: &VenueConfig) -> Result<Option<u64>, RuntimeBuildError> {
    let VenueConfig::Kuru2(venue) = venue else {
        return Err(RuntimeBuildError::UnsupportedVenue(
            venue.venue_type().to_owned(),
        ));
    };
    venue
        .params
        .get("account_id")
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| RuntimeBuildError::InvalidField {
                    field: "account_id",
                    message: "must be a positive integer".to_owned(),
                })
        })
        .transpose()
}

pub fn build_kuru_execution_limits(
    venue: &VenueConfig,
) -> Result<KuruExecutionLimits, RuntimeBuildError> {
    let venue = ensure_kuru_venue(venue)?;
    Ok(KuruExecutionLimits {
        max_base_quantity: optional_venue_positive_numeric_param(venue, "max_order_quantity")?,
        max_quote_notional: optional_venue_positive_numeric_param(
            venue,
            "max_order_quote_notional",
        )?,
    })
}

fn optional_venue_positive_numeric_param(
    venue: &KuruVenueConfig,
    field: &'static str,
) -> Result<Option<f64>, RuntimeBuildError> {
    let Some(value) = venue.params.get(field) else {
        return Ok(None);
    };
    let Some(value) = value.as_f64() else {
        return Err(RuntimeBuildError::InvalidField {
            field,
            message: "must be a number".to_owned(),
        });
    };
    if !value.is_finite() {
        return Err(RuntimeBuildError::InvalidField {
            field,
            message: "must be finite".to_owned(),
        });
    }
    if value <= 0.0 {
        return Err(RuntimeBuildError::InvalidField {
            field,
            message: "must be positive".to_owned(),
        });
    }
    Ok(Some(value))
}

pub fn build_strategy_engine(
    config: &RuntimeConfig,
    signal_registry: &SignalRegistry,
) -> Result<StrategyEngine, RuntimeBuildError> {
    build_strategy_engine_with_prod_strategy_id(config, signal_registry, 0)
}

pub fn build_strategy_engine_with_prod_strategy_id(
    config: &RuntimeConfig,
    signal_registry: &SignalRegistry,
    prod_strategy_id: u64,
) -> Result<StrategyEngine, RuntimeBuildError> {
    build_strategy_engine_starting_at(config, signal_registry, prod_strategy_id, BTreeMap::new())
}

/// The strategy engine, starting at `starting_positions` (unlisted
/// instruments start flat). Live, these come from the account; see
/// [`venue_position`].
pub fn build_strategy_engine_starting_at(
    config: &RuntimeConfig,
    signal_registry: &SignalRegistry,
    prod_strategy_id: u64,
    starting_positions: BTreeMap<InstrumentId, f64>,
) -> Result<StrategyEngine, RuntimeBuildError> {
    config.validate()?;
    let mut options = build_runtime_options_with_prod_strategy_id(config, prod_strategy_id)?;
    options.starting_positions = starting_positions;
    Ok(StrategyEngine::from_config(
        &config.strategy,
        &options,
        signal_registry,
    )?)
}

pub fn build_kuru_runner<C, S>(
    config: &RuntimeConfig,
    client: C,
    sink: S,
    signal_registry: &SignalRegistry,
) -> Result<StrategyRunner<KuruExecutionVenue<C>, S>, RuntimeBuildError>
where
    C: KuruExecutionClient,
    S: PostTradeSink,
{
    build_kuru_runner_with_prod_strategy_id(config, client, sink, signal_registry, 0)
}

pub fn build_kuru_runner_with_prod_strategy_id<C, S>(
    config: &RuntimeConfig,
    client: C,
    sink: S,
    signal_registry: &SignalRegistry,
    prod_strategy_id: u64,
) -> Result<StrategyRunner<KuruExecutionVenue<C>, S>, RuntimeBuildError>
where
    C: KuruExecutionClient,
    S: PostTradeSink,
{
    let engine =
        build_strategy_engine_with_prod_strategy_id(config, signal_registry, prod_strategy_id)?;
    let market = build_kuru_market(&config.venue)?;
    let venue = KuruExecutionVenue::new(client, market);
    Ok(StrategyRunner::new(engine, venue, sink))
}

pub fn build_guarded_kuru_runner<C, S>(
    config: &RuntimeConfig,
    client: C,
    sink: S,
    signal_registry: &SignalRegistry,
) -> Result<StrategyRunner<KuruExecutionVenue<GuardedKuruExecutionClient<C>>, S>, RuntimeBuildError>
where
    C: KuruExecutionClient,
    S: PostTradeSink,
{
    build_guarded_kuru_runner_with_prod_strategy_id(config, client, sink, signal_registry, 0)
}

pub fn build_guarded_kuru_runner_with_prod_strategy_id<C, S>(
    config: &RuntimeConfig,
    client: C,
    sink: S,
    signal_registry: &SignalRegistry,
    prod_strategy_id: u64,
) -> Result<StrategyRunner<KuruExecutionVenue<GuardedKuruExecutionClient<C>>, S>, RuntimeBuildError>
where
    C: KuruExecutionClient,
    S: PostTradeSink,
{
    build_guarded_kuru_runner_starting_at(
        config,
        client,
        sink,
        signal_registry,
        prod_strategy_id,
        BTreeMap::new(),
    )
}

/// [`build_guarded_kuru_runner_with_prod_strategy_id`], with the strategy
/// starting at `starting_positions` instead of flat.
pub fn build_guarded_kuru_runner_starting_at<C, S>(
    config: &RuntimeConfig,
    client: C,
    sink: S,
    signal_registry: &SignalRegistry,
    prod_strategy_id: u64,
    starting_positions: BTreeMap<InstrumentId, f64>,
) -> Result<StrategyRunner<KuruExecutionVenue<GuardedKuruExecutionClient<C>>, S>, RuntimeBuildError>
where
    C: KuruExecutionClient,
    S: PostTradeSink,
{
    let engine = build_strategy_engine_starting_at(
        config,
        signal_registry,
        prod_strategy_id,
        starting_positions,
    )?;
    let market = build_kuru_market(&config.venue)?;
    let limits = build_kuru_execution_limits(&config.venue)?;
    let client = GuardedKuruExecutionClient::new(client, limits);
    let venue = KuruExecutionVenue::new(client, market);
    Ok(StrategyRunner::new(engine, venue, sink))
}

pub fn open_post_trade_sink(
    config: &RuntimeConfig,
) -> Result<RuntimePostTradeSink, RuntimeBuildError> {
    let post_trade = config
        .post_trade
        .as_ref()
        .ok_or(RuntimeBuildError::MissingField("post_trade"))?;
    let jsonl_path = post_trade
        .jsonl_path
        .as_ref()
        .ok_or(RuntimeBuildError::MissingField("post_trade.jsonl_path"))?;
    let jsonl_path = PathBuf::from(jsonl_path);
    let (default_actions_path, default_responses_path) = derived_csv_paths_from_jsonl(&jsonl_path);
    let actions_path = post_trade
        .actions_csv_path
        .as_ref()
        .map(PathBuf::from)
        .unwrap_or(default_actions_path);
    let responses_path = post_trade
        .responses_csv_path
        .as_ref()
        .map(PathBuf::from)
        .unwrap_or(default_responses_path);
    let queue_capacity = post_trade
        .async_queue_capacity
        .unwrap_or(DEFAULT_POST_TRADE_QUEUE_CAPACITY);
    open_async_post_trade_log_sink_with_capacity(
        &jsonl_path,
        &actions_path,
        &responses_path,
        queue_capacity,
    )
}

pub fn open_async_post_trade_log_sink(
    jsonl_path: &Path,
    actions_path: &Path,
    responses_path: &Path,
) -> Result<RuntimePostTradeSink, RuntimeBuildError> {
    Ok(AsyncPostTradeSink::try_new(
        open_post_trade_log_sink(jsonl_path, actions_path, responses_path)?,
        DEFAULT_POST_TRADE_QUEUE_CAPACITY,
    )?)
}

pub fn open_async_post_trade_log_sink_with_capacity(
    jsonl_path: &Path,
    actions_path: &Path,
    responses_path: &Path,
    queue_capacity: usize,
) -> Result<RuntimePostTradeSink, RuntimeBuildError> {
    Ok(AsyncPostTradeSink::try_new(
        open_post_trade_log_sink(jsonl_path, actions_path, responses_path)?,
        queue_capacity,
    )?)
}

pub fn open_post_trade_log_sink(
    jsonl_path: &Path,
    actions_path: &Path,
    responses_path: &Path,
) -> Result<RuntimeFilePostTradeSink, RuntimeBuildError> {
    Ok(PostTradeLogWriter::open(
        jsonl_path,
        actions_path,
        responses_path,
    )?)
}

pub fn open_jsonl_post_trade_sink(
    path: impl AsRef<Path>,
) -> Result<RuntimeJsonlPostTradeSink, RuntimeBuildError> {
    let path = path.as_ref();
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let file = OpenOptions::new().create(true).append(true).open(path)?;
    Ok(JsonlPostTradeWriter::new(BufWriter::new(file)))
}

fn ensure_kuru_venue(venue: &VenueConfig) -> Result<&KuruVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Kuru(config) | VenueConfig::Kuru2(config) => Ok(config),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use algo_mm_core::{InternalOrderId, Side, VenueOrderId};
    use algo_mm_engine::KuruTradeOrderUpdate;
    use algo_mm_feed::{BlockchainAttrs, BookUpdate, OrderBookUpdate, TradeUpdate};
    use algo_mm_post_trade::InMemoryPostTradeSink;
    use algo_mm_venues::kuru::{
        KuruCancelOrderRequest, KuruClientError, KuruIocOrderRequest, KuruLimitOrderRequest,
        KuruOrderEvent,
    };
    use std::cell::RefCell;
    use std::collections::VecDeque;

    #[derive(Clone, Debug, PartialEq)]
    enum KuruCall {
        SubmitLimit(KuruLimitOrderRequest),
        SubmitIoc(KuruIocOrderRequest),
        Cancel(KuruCancelOrderRequest),
    }

    #[derive(Default)]
    struct FakeKuruClient {
        calls: Vec<KuruCall>,
        events: VecDeque<KuruOrderEvent>,
    }

    impl KuruExecutionClient for FakeKuruClient {
        fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::SubmitLimit(request));
            Ok(())
        }

        fn submit_ioc(&mut self, request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::SubmitIoc(request));
            Ok(())
        }

        fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::Cancel(request));
            Ok(())
        }

        fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
            self.events.drain(..).collect()
        }
    }

    struct FakeMarketDataClient {
        requests: RefCell<Vec<KuruDepthSnapshotRequest>>,
        snapshot: KuruDepthSnapshot,
    }

    impl FakeMarketDataClient {
        fn new(snapshot: KuruDepthSnapshot) -> Self {
            Self {
                requests: RefCell::new(Vec::new()),
                snapshot,
            }
        }
    }

    impl KuruMarketDataClient for FakeMarketDataClient {
        fn depth_snapshot(
            &self,
            request: &KuruDepthSnapshotRequest,
        ) -> Result<KuruDepthSnapshot, KuruMarketDataClientError> {
            self.requests.borrow_mut().push(request.clone());
            Ok(self.snapshot.clone())
        }
    }

    #[test]
    fn builds_runtime_options_from_runtime_config() {
        let config = valid_config();

        let options = build_runtime_options(&config).unwrap();

        assert_eq!(options.strategy_id.as_str(), "Strategy:test");
        assert_eq!(options.prod_strategy_id, 0);
        assert_eq!(options.default_tick_size, 0.01);
        let instrument = InstrumentId::from("KURU1.MONUSDC");
        assert_eq!(
            options.cancel_identifier_for(&instrument),
            CancelOrderIdentifier::VenueOrderId
        );
        assert_eq!(options.tick_sizes.get(&instrument).copied(), Some(0.01));
    }

    #[test]
    fn builds_runtime_options_with_external_prod_strategy_id() {
        let config = valid_config();

        let options = build_runtime_options_with_prod_strategy_id(&config, 42).unwrap();

        assert_eq!(options.strategy_id.as_str(), "Strategy:test");
        assert_eq!(options.prod_strategy_id, 42);
    }

    #[test]
    fn builds_kuru_market_from_venue_config() {
        let config = valid_config();

        let market = build_kuru_market(&config.venue).unwrap();

        assert_eq!(market.instrument.as_str(), "KURU1.MONUSDC");
        assert_eq!(market.market_address, "0xmarket");
        assert_eq!(market.symbol, "MON_USDC");
    }

    #[test]
    fn builds_kuru_execution_limits_from_venue_config() {
        let mut config = valid_config();
        let VenueConfig::Kuru(venue) = &mut config.venue else {
            unreachable!("the fixture is a Kuru venue")
        };
        venue
            .params
            .insert("max_order_quantity".to_owned(), serde_json::json!(0.05));
        venue.params.insert(
            "max_order_quote_notional".to_owned(),
            serde_json::json!(250.0),
        );

        let limits = build_kuru_execution_limits(&config.venue).unwrap();

        assert_eq!(
            limits,
            KuruExecutionLimits {
                max_base_quantity: Some(0.05),
                max_quote_notional: Some(250.0),
            }
        );
    }

    #[test]
    fn builds_runner_with_kuru_venue_and_strategy_engine() {
        let config = valid_config();

        let runner = build_kuru_runner(
            &config,
            FakeKuruClient::default(),
            InMemoryPostTradeSink::new(),
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert_eq!(
            runner.engine.order_manager.strategy_id().as_str(),
            "Strategy:test"
        );
        assert_eq!(runner.venue.market().symbol, "MON_USDC");
    }

    #[test]
    fn builds_runner_with_external_prod_strategy_id() {
        let config = valid_config();

        let runner = build_kuru_runner_with_prod_strategy_id(
            &config,
            FakeKuruClient::default(),
            InMemoryPostTradeSink::new(),
            &SignalRegistry::with_builtins(),
            42,
        )
        .unwrap();

        assert_eq!(runner.engine.prod_strategy_id, 42);
    }

    #[test]
    fn builds_guarded_runner_with_external_prod_strategy_id_and_limits() {
        let mut config = valid_config();
        let VenueConfig::Kuru(venue) = &mut config.venue else {
            unreachable!("the fixture is a Kuru venue")
        };
        venue
            .params
            .insert("max_order_quantity".to_owned(), serde_json::json!(0.05));
        venue.params.insert(
            "max_order_quote_notional".to_owned(),
            serde_json::json!(250.0),
        );

        let runner = build_guarded_kuru_runner_with_prod_strategy_id(
            &config,
            FakeKuruClient::default(),
            InMemoryPostTradeSink::new(),
            &SignalRegistry::with_builtins(),
            42,
        )
        .unwrap();

        assert_eq!(runner.engine.prod_strategy_id, 42);
        assert_eq!(
            runner.venue.client().limits(),
            KuruExecutionLimits {
                max_base_quantity: Some(0.05),
                max_quote_notional: Some(250.0),
            }
        );
    }

    #[test]
    fn opens_configured_post_trade_sink_and_creates_parent_dirs() {
        let mut config = valid_config();
        let root = std::env::current_dir()
            .unwrap()
            .join("target")
            .join("test-output")
            .join(format!("post-trade-sink-{}", std::process::id()));
        let path = root.with_extension("jsonl");
        let actions_path = root.join("actions.csv");
        let responses_path = root.join("responses.csv");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&actions_path);
        let _ = std::fs::remove_file(&responses_path);
        config.post_trade.as_mut().unwrap().jsonl_path = Some(path.to_string_lossy().to_string());

        let sink = open_post_trade_sink(&config).unwrap();
        drop(sink);

        assert!(path.exists());
        assert!(actions_path.exists());
        assert!(responses_path.exists());
    }

    #[test]
    fn runner_routes_polled_kuru_events_into_strategy_engine() {
        let config = valid_config();
        let mut client = FakeKuruClient::default();
        client.events.push_back(KuruOrderEvent::Accepted {
            timestamp: 101,
            internal_order_id: InternalOrderId::from("Strategy:test|Quoter:q1|buy|1"),
            venue_order_id: VenueOrderId::from("11560335"),
            transaction_hash: None,
        });
        let mut runner = build_kuru_runner(
            &config,
            client,
            InMemoryPostTradeSink::new(),
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let cycles = runner.poll_venue().unwrap_err();

        assert!(matches!(
            cycles,
            algo_mm_strategy::StrategyRunnerError::Strategy(_)
        ));
    }

    #[test]
    fn kuru_runtime_routes_depth_snapshot_to_strategy_and_venue_orders() {
        let config = valid_config();
        let mut bot = KuruRuntime::from_config(
            &config,
            FakeKuruClient::default(),
            InMemoryPostTradeSink::new(),
            &SignalRegistry::with_builtins(),
            KuruTradeSideMode::Taker,
        )
        .unwrap();
        let snapshot = KuruDepthSnapshot {
            last_update_id: 1,
            event_time_ms: 1_711_000_000_000,
            block_time_s: 1_711_000_000,
            bids: vec![("99.0".to_owned(), "10.0".to_owned())],
            asks: vec![("101.0".to_owned(), "11.0".to_owned())],
        };

        let cycles = bot.on_depth_snapshot(&snapshot).unwrap();

        assert_eq!(cycles.len(), 1);
        assert_eq!(bot.feed.best_bid().unwrap().price, 99.0);
        assert_eq!(bot.feed.best_ask().unwrap().price, 101.0);
        assert_eq!(bot.runner.venue.client().calls.len(), 2);
        assert!(matches!(
            bot.runner.venue.client().calls[0],
            KuruCall::SubmitLimit(_)
        ));
        assert!(matches!(
            bot.runner.venue.client().calls[1],
            KuruCall::SubmitLimit(_)
        ));
    }

    #[test]
    fn kuru_runtime_loads_initial_snapshot_from_market_data_client() {
        let config = valid_config();
        let mut bot = KuruRuntime::from_config(
            &config,
            FakeKuruClient::default(),
            InMemoryPostTradeSink::new(),
            &SignalRegistry::with_builtins(),
            KuruTradeSideMode::Taker,
        )
        .unwrap();
        let market_data = FakeMarketDataClient::new(depth_snapshot());

        let cycles = bot
            .load_depth_snapshot(&market_data, 500, KuruBookState::Finalized)
            .unwrap();

        assert_eq!(
            market_data.requests.borrow().as_slice(),
            &[KuruDepthSnapshotRequest::new("MON_USDC")
                .with_limit(500)
                .unwrap()
                .with_state(KuruBookState::Finalized)]
        );
        assert_eq!(cycles.len(), 1);
        assert_eq!(bot.feed.best_bid().unwrap().price, 99.0);
        assert_eq!(bot.feed.best_ask().unwrap().price, 101.0);
    }

    #[test]
    fn kuru_runtime_routes_websocket_trade_updates() {
        let config = valid_config();
        let mut bot = KuruRuntime::from_config(
            &config,
            FakeKuruClient::default(),
            InMemoryPostTradeSink::new(),
            &SignalRegistry::with_builtins(),
            KuruTradeSideMode::Taker,
        )
        .unwrap();

        let cycles = bot
            .on_trade_stream_update(&KuruTradeStreamUpdate {
                event_type: "trade".to_owned(),
                event_time_ms: 1_711_000_000_000,
                block_time_s: 1_711_000_000,
                symbol: "MON_USDC".to_owned(),
                trade_id: "123456".to_owned(),
                price: "100.50".to_owned(),
                quantity: "10.5".to_owned(),
                block_number: 54_467_392,
                buyer_is_maker: false,
                ignored: true,
            })
            .unwrap();

        assert_eq!(cycles.len(), 1);
        assert!(cycles[0].order_requests.is_empty());
    }

    #[test]
    fn kuru_runtime_records_market_data_trade_order_as_passive_fill() {
        let config = valid_config();
        let mut bot = KuruRuntime::from_config(
            &config,
            FakeKuruClient::default(),
            InMemoryPostTradeSink::new(),
            &SignalRegistry::with_builtins(),
            KuruTradeSideMode::Taker,
        )
        .unwrap();

        bot.on_depth_snapshot(&depth_snapshot()).unwrap();
        let buy_internal_order_id = match &bot.runner.venue.client().calls[0] {
            KuruCall::SubmitLimit(request) => request.internal_order_id.clone(),
            call => panic!("expected first call to submit a limit order, got {call:?}"),
        };
        bot.runner
            .venue
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 1_711_000_000_000_000_000,
                internal_order_id: buy_internal_order_id.clone(),
                venue_order_id: VenueOrderId::from("12066455"),
                transaction_hash: Some("0xsubmit".to_owned()),
            });
        bot.poll_venue().unwrap();

        let timestamp = 1_711_000_000_100_000_000;
        let attrs = BlockchainAttrs::new(54_467_392, 12, 34).with_transaction_hash(
            "0xc6106519a757afe9d5b01a13e6026f490e8a94f5d45894269b5762d74b7f8f3b",
        );
        let order_book_update = OrderBookUpdate::new(
            BookUpdate::new(timestamp, Side::Buy, 99.0, 1000.0, 999.998)
                .with_blockchain_attrs(attrs),
            "12066455",
            999.998,
        );
        let packet = MarketDataPacket::single(MarketDataUpdate::kuru_trade_order(
            "KURU1.MONUSDC",
            KuruTradeOrderUpdate {
                order_book_update,
                trade_update: TradeUpdate::new(timestamp, Side::Sell, 99.0, 0.002),
                order_id: 12_066_455,
                maker: "0xmaker".to_owned(),
                taker: "0xtaker".to_owned(),
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: "9900000".to_owned(),
                price: 99.0,
                filled_size_raw: "2000".to_owned(),
                filled_size: 0.002,
                remaining_size_raw: "999998000".to_owned(),
                remaining_size: 999.998,
                notional: 0.198,
            },
        ));

        bot.on_market_data_packet(packet).unwrap();

        let order = bot
            .runner
            .engine
            .order_manager
            .live_order(&buy_internal_order_id)
            .unwrap();
        assert_eq!(order.filled_quantity, 0.002);
        assert_eq!(
            bot.runner
                .engine
                .strategy
                .position_for_instrument(&InstrumentId::from("KURU1.MONUSDC")),
            0.002
        );
    }

    #[test]
    fn kuru2_market_data_trade_order_is_a_passive_fill_with_its_maker_fee() {
        let config = valid_config();
        let mut bot = KuruRuntime::from_config(
            &config,
            FakeKuruClient::default(),
            InMemoryPostTradeSink::new(),
            &SignalRegistry::with_builtins(),
            KuruTradeSideMode::Taker,
        )
        .unwrap();
        bot.on_depth_snapshot(&depth_snapshot()).unwrap();
        let buy_internal_order_id = match &bot.runner.venue.client().calls[0] {
            KuruCall::SubmitLimit(request) => request.internal_order_id.clone(),
            call => panic!("expected first call to submit a limit order, got {call:?}"),
        };
        bot.runner
            .venue
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 1_711_000_000_000_000_000,
                internal_order_id: buy_internal_order_id.clone(),
                venue_order_id: VenueOrderId::from("396558"),
                transaction_hash: Some("0xsubmit".to_owned()),
            });
        bot.poll_venue().unwrap();

        let timestamp = 1_711_000_000_100_000_000;
        // A fill of another order at the same price is not ours.
        let fill_leaving = |order_id: u64, trade_id: u64, remaining_size_raw: u128| {
            MarketDataUpdate::kuru2_trade_order(
                "KURU1.MONUSDC",
                algo_mm_engine::Kuru2TradeOrderUpdate {
                    order_book_update: OrderBookUpdate::new(
                        BookUpdate::new(timestamp, Side::Buy, 99.0, 1000.0, 999.998)
                            .with_blockchain_attrs(
                                BlockchainAttrs::new(54_467_392, 3, trade_id)
                                    .with_transaction_hash("0xtrade"),
                            ),
                        order_id.to_string(),
                        999.998,
                    ),
                    trade_update: TradeUpdate::new(timestamp, Side::Sell, 99.0, 0.002),
                    trade_id,
                    order_id,
                    maker_account_id: 4,
                    taker_account_id: 9,
                    maker_side: Side::Buy,
                    taker_side: Side::Sell,
                    price_raw: 990_000,
                    price: 99.0,
                    filled_size_raw: 20_000_000,
                    filled_size: 0.002,
                    remaining_size_raw,
                    remaining_size: remaining_size_raw as f64 / 1e10,
                    notional: 0.198,
                    maker_fee_pps: 1_000,
                    maker_fee_quote: 0.000019,
                },
            )
        };
        let fill = |order_id, trade_id| fill_leaving(order_id, trade_id, 9_999_980_000_000);
        bot.on_market_data_packet(MarketDataPacket::new(vec![fill(1, 7), fill(396_558, 8)]))
            .unwrap();

        let order = bot
            .runner
            .engine
            .order_manager
            .live_order(&buy_internal_order_id)
            .unwrap();
        assert_eq!(order.filled_quantity, 0.002);
        let fills = kuru_market_data_order_fill_events(
            &MarketDataPacket::single(fill(396_558, 8)),
            vec![order],
        );
        assert!(matches!(
            &fills[..],
            [OrderEvent::Filled {
                fill_id,
                fee_quote,
                liquidity: FillLiquidity::Passive,
                transaction_hash: Some(transaction_hash),
                left_book: false,
                ..
            }] if fill_id == "kuru2:8"
                && *fee_quote == 0.000019
                && transaction_hash == "0xtrade"
        ));
        // A fill that leaves nothing of the order says it left the book.
        let fills = kuru_market_data_order_fill_events(
            &MarketDataPacket::single(fill_leaving(396_558, 9, 0)),
            vec![order],
        );
        assert!(matches!(
            &fills[..],
            [OrderEvent::Filled {
                left_book: true,
                ..
            }]
        ));

        // Only a packet with a trade against a resting order is matched to
        // orders; a held fill needs one of this account's.
        let trade = MarketDataPacket::single(fill(396_558, 10));
        assert!(has_kuru_trade_order(&trade));
        assert!(has_kuru2_fill_of(&trade, 4));
        assert!(!has_kuru2_fill_of(&trade, 9));
        let book = MarketDataPacket::single(MarketDataUpdate::book_update(
            "KURU.MONUSDC",
            BookUpdate::new(timestamp, Side::Buy, 99.0, 1000.0, 999.998),
        ));
        assert!(!has_kuru_trade_order(&book));
        assert!(!has_kuru2_fill_of(&book, 4));
    }

    /// A trade a block before our cancel can reach us after the cancel's
    /// receipt: the order is already canceled when market data reports the
    /// fill. It still counts toward position, and it is not held as a fill
    /// of an order we have yet to hear about.
    #[test]
    fn kuru2_fill_of_an_order_already_canceled_still_counts() {
        let config = valid_config();
        let mut bot = KuruRuntime::from_config(
            &config,
            FakeKuruClient::default(),
            InMemoryPostTradeSink::new(),
            &SignalRegistry::with_builtins(),
            KuruTradeSideMode::Taker,
        )
        .unwrap();
        bot.on_depth_snapshot(&depth_snapshot()).unwrap();
        let buy = match &bot.runner.venue.client().calls[0] {
            KuruCall::SubmitLimit(request) => request.internal_order_id.clone(),
            call => panic!("expected first call to submit a limit order, got {call:?}"),
        };
        bot.runner
            .venue
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 1,
                internal_order_id: buy.clone(),
                venue_order_id: VenueOrderId::from("700"),
                transaction_hash: None,
            });
        bot.poll_venue().unwrap();
        bot.runner.engine.request_shutdown_cancels(2).unwrap();
        bot.runner
            .venue
            .client_mut()
            .events
            .push_back(KuruOrderEvent::CancelAccepted {
                timestamp: 3,
                internal_order_id: buy.clone(),
                transaction_hash: Some("0xcancel".to_owned()),
            });
        bot.poll_venue().unwrap();
        let order = bot.runner.engine.order_manager.live_order(&buy).unwrap();
        assert_eq!(order.status, OrderStatus::Canceled);
        let instrument = InstrumentId::from("KURU1.MONUSDC");
        assert_eq!(
            bot.runner
                .engine
                .strategy
                .position_for_instrument(&instrument),
            0.0
        );

        // The trade was in the block before the cancel: 0.002 filled, 999.998 left.
        let trade = MarketDataUpdate::kuru2_trade_order(
            "KURU1.MONUSDC",
            algo_mm_engine::Kuru2TradeOrderUpdate {
                order_book_update: OrderBookUpdate::new(
                    BookUpdate::new(4, Side::Buy, 99.0, 1000.0, 999.998).with_blockchain_attrs(
                        BlockchainAttrs::new(1_000, 4, 2).with_transaction_hash("0xtrade"),
                    ),
                    "700".to_owned(),
                    999.998,
                ),
                trade_update: TradeUpdate::new(4, Side::Sell, 99.0, 0.002),
                trade_id: 70,
                order_id: 700,
                maker_account_id: 42,
                taker_account_id: 9,
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: 990_000,
                price: 99.0,
                filled_size_raw: 20_000_000,
                filled_size: 0.002,
                remaining_size_raw: 9_999_980_000_000,
                remaining_size: 999.998,
                notional: 0.198,
                maker_fee_pps: 1_000,
                maker_fee_quote: 0.000019,
            },
        );
        let packet = MarketDataPacket::single(trade);
        let orders: Vec<&LiveOrder> = bot.runner.engine.order_manager.orders().values().collect();
        assert!(kuru2_unmatched_own_fills(&packet, &orders, 42).is_empty());
        bot.on_market_data_packet(packet).unwrap();

        let order = bot.runner.engine.order_manager.live_order(&buy).unwrap();
        assert_eq!(order.status, OrderStatus::Canceled);
        assert_eq!(order.filled_quantity, 0.002);
        assert_eq!(
            bot.runner
                .engine
                .strategy
                .position_for_instrument(&instrument),
            0.002
        );
    }

    /// Market data can report a fill of ours before the receipt that gives the
    /// order its id. Only those are returned: not fills of orders we already
    /// know, nor fills of other accounts.
    #[test]
    fn kuru2_unmatched_own_fills_are_ours_and_not_yet_matched() {
        let config = valid_config();
        let mut bot = KuruRuntime::from_config(
            &config,
            FakeKuruClient::default(),
            InMemoryPostTradeSink::new(),
            &SignalRegistry::with_builtins(),
            KuruTradeSideMode::Taker,
        )
        .unwrap();
        bot.on_depth_snapshot(&depth_snapshot()).unwrap();
        let known = match &bot.runner.venue.client().calls[0] {
            KuruCall::SubmitLimit(request) => request.internal_order_id.clone(),
            call => panic!("expected first call to submit a limit order, got {call:?}"),
        };
        bot.runner
            .venue
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 1,
                internal_order_id: known,
                venue_order_id: VenueOrderId::from("100"),
                transaction_hash: None,
            });
        bot.poll_venue().unwrap();

        let fill = |order_id: u64, trade_id: u64, maker_account_id: u64, remaining: u128| {
            MarketDataUpdate::kuru2_trade_order(
                "KURU1.MONUSDC",
                algo_mm_engine::Kuru2TradeOrderUpdate {
                    order_book_update: OrderBookUpdate::new(
                        BookUpdate::new(5, Side::Buy, 99.0, 1.0, 0.0).with_blockchain_attrs(
                            BlockchainAttrs::new(1, 3, trade_id).with_transaction_hash("0xtrade"),
                        ),
                        order_id.to_string(),
                        0.0,
                    ),
                    trade_update: TradeUpdate::new(5, Side::Sell, 99.0, 0.002),
                    trade_id,
                    order_id,
                    maker_account_id,
                    taker_account_id: 9,
                    maker_side: Side::Buy,
                    taker_side: Side::Sell,
                    price_raw: 990_000,
                    price: 99.0,
                    filled_size_raw: 20_000_000,
                    filled_size: 0.002,
                    remaining_size_raw: remaining,
                    remaining_size: remaining as f64 / 1e10,
                    notional: 0.198,
                    maker_fee_pps: 1_000,
                    maker_fee_quote: 0.000019,
                },
            )
        };
        let packet = MarketDataPacket::new(vec![
            fill(100, 1, 54, 0),
            fill(200, 2, 54, 0),
            fill(300, 3, 7, 0),
            fill(400, 4, 54, 5),
        ]);
        let orders: Vec<&LiveOrder> = bot.runner.engine.order_manager.orders().values().collect();
        let unmatched = kuru2_unmatched_own_fills(&packet, &orders, 54);

        assert_eq!(
            unmatched,
            vec![
                Kuru2PassiveFill {
                    venue_order_id: VenueOrderId::from("200"),
                    timestamp: 5,
                    fill_id: "kuru2:2".to_owned(),
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 0.002,
                    fee_quote: 0.000019,
                    transaction_hash: Some("0xtrade".to_owned()),
                    left_book: true,
                },
                Kuru2PassiveFill {
                    venue_order_id: VenueOrderId::from("400"),
                    timestamp: 5,
                    fill_id: "kuru2:4".to_owned(),
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 0.002,
                    fee_quote: 0.000019,
                    transaction_hash: Some("0xtrade".to_owned()),
                    left_book: false,
                },
            ]
        );
    }

    fn valid_config() -> RuntimeConfig {
        RuntimeConfig::from_json(
            r#"
            {
              "strategy_id": "Strategy:test",
              "venue": {
                "type": "Kuru1",
                "instrument": "KURU1.MONUSDC",
                "tick_size": 0.01,
                "market_address": "0xmarket",
                "symbol": "MON_USDC"
              },
              "strategy": {
                "actors": [
                  {
                    "id": "Quoter:q1",
                    "type": "Quoter",
                    "valuation": "LinearCombination:fair",
                    "instrument": "KURU1.MONUSDC",
                    "quantity": 1000,
                    "iterations_widen": 50,
                    "iterations_max": 100,
                    "baseline_edge_bps": 2,
                    "prop_skew_entry": 0.5,
                    "prop_skew_exit": 0.25,
                    "prop_maintain": 0.3
                  }
                ],
                "signals": [
                  {
                    "id": "Midpoint:spot",
                    "type": "Midpoint",
                    "instrument": "KURU1.MONUSDC"
                  },
                  {
                    "id": "LinearCombination:fair",
                    "type": "LinearCombination",
                    "weights": [1.0],
                    "signals": ["Midpoint:spot"]
                  }
                ],
                "feeds": [
                  {
                    "instrument": "KURU1.MONUSDC"
                  }
                ],
                "pnl_mark_signal": "LinearCombination:fair",
                "pnl_monitor_params": {
                  "drawdown_reduce": 500,
                  "drawdown_shutdown": 1500
                },
                "max_short_position": 500000
              },
              "post_trade": {
                "jsonl_path": "logs/post_trade.jsonl"
              }
            }
            "#,
        )
        .unwrap()
    }

    fn depth_snapshot() -> KuruDepthSnapshot {
        KuruDepthSnapshot {
            last_update_id: 1,
            event_time_ms: 1_711_000_000_000,
            block_time_s: 1_711_000_000,
            bids: vec![("99.0".to_owned(), "10.0".to_owned())],
            asks: vec![("101.0".to_owned(), "11.0".to_owned())],
        }
    }
}
