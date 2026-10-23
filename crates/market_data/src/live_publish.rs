use algo_mm_core::Side;
use algo_mm_engine::{
    AddOrderUpdate, CancelOrderUpdate, ChangeOrderUpdate, DrakeAddOrderUpdate,
    DrakeCancelOrderUpdate, DrakeChangeOrderUpdate, DrakeSourceEventType, DrakeTradeOrderUpdate,
    Kuru2TradeOrderUpdate, KuruAddOrderUpdate, KuruCancelOrderUpdate, KuruSourceEventType,
    KuruTradeOrderUpdate, MarketDataUpdate, MarketDataUpdatePayload, OrderUpdate,
    PerplMakerOrderFilledUpdate, PerplSourceEventType, PublicTradeUpdate, SnapshotUpdate,
    SourceEventType, TradeOrderUpdate,
};
use algo_mm_feed::{BlockchainAttrs, FeedBookLevel, OrderBookUpdate};
use serde_json::{Value as JsonValue, json};
use std::{
    env,
    io::{BufRead, BufReader, Write},
    net::TcpStream,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const DEFAULT_NATS_QUEUE_CAPACITY: usize = 8192;
const DEFAULT_CHANNEL: &str = "default";

#[derive(Clone)]
pub struct BestEffortNatsPublisher {
    inner: Option<Arc<PublisherInner>>,
}

struct PublisherInner {
    sender: SyncSender<PublishMessage>,
    dropped_messages: AtomicU64,
}

struct PublishMessage {
    subject: String,
    payload: Vec<u8>,
}

impl BestEffortNatsPublisher {
    pub fn from_env(name: &str) -> Self {
        let Some(url) = env_var_any(&["MARKET_DATA_NATS_URL", "NATS_URL", "NATS_ADDR"]) else {
            return Self::disabled();
        };
        let addr = match nats_addr_from_url(&url) {
            Ok(addr) => addr,
            Err(error) => {
                eprintln!("live market-data NATS disabled: invalid address {url}: {error}");
                return Self::disabled();
            }
        };
        let queue_capacity = env::var("MARKET_DATA_NATS_QUEUE_CAPACITY")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(DEFAULT_NATS_QUEUE_CAPACITY);
        let (sender, receiver) = mpsc::sync_channel(queue_capacity);
        let client_name = format!("algo-mm-{name}");
        let thread_name = format!("live-nats-{name}");
        match thread::Builder::new().name(thread_name).spawn(move || {
            publisher_loop(addr, client_name, receiver);
        }) {
            Ok(_) => Self {
                inner: Some(Arc::new(PublisherInner {
                    sender,
                    dropped_messages: AtomicU64::new(0),
                })),
            },
            Err(error) => {
                eprintln!("live market-data NATS disabled: failed to spawn publisher: {error}");
                Self::disabled()
            }
        }
    }

    pub fn disabled() -> Self {
        Self { inner: None }
    }

    pub fn publish_envelope(&self, meta: LiveEnvelopeMeta, updates: Vec<LiveMarketDataUpdate>) {
        let Some(inner) = &self.inner else {
            return;
        };
        let subject = market_data_subject(&meta.exchange, &meta.instrument, &meta.channel);
        let payload = match serde_json::to_vec(&market_data_envelope(meta, updates)) {
            Ok(payload) => payload,
            Err(error) => {
                eprintln!("failed to serialize live market-data envelope: {error}");
                return;
            }
        };
        match inner.sender.try_send(PublishMessage { subject, payload }) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                let dropped = inner.dropped_messages.fetch_add(1, Ordering::Relaxed) + 1;
                if dropped == 1 || dropped.is_power_of_two() {
                    eprintln!("dropped {dropped} live market-data NATS messages");
                }
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct LiveEnvelopeMeta {
    pub exchange: String,
    pub instrument: String,
    pub market_type: Option<String>,
    pub channel: String,
    pub publisher_sequence: u64,
    pub publisher_session_id: String,
    pub event_ts_ns: u64,
    pub received_ts_ns: u64,
    pub normalized_ts_ns: u64,
    pub source_sequence: Option<i64>,
}

impl LiveEnvelopeMeta {
    pub fn new(
        exchange: impl Into<String>,
        instrument: impl Into<String>,
        publisher_sequence: i64,
        publisher_session_id: impl Into<String>,
        event_ts_ns: i64,
        received_ts_ns: i64,
    ) -> Self {
        let event_ts_ns = ns_i64_to_u64(event_ts_ns);
        let received_ts_ns = ns_i64_to_u64(received_ts_ns);
        Self {
            exchange: exchange.into(),
            instrument: instrument.into(),
            market_type: None,
            channel: DEFAULT_CHANNEL.to_string(),
            publisher_sequence: publisher_sequence.max(0) as u64,
            publisher_session_id: publisher_session_id.into(),
            event_ts_ns,
            received_ts_ns,
            normalized_ts_ns: event_ts_ns,
            source_sequence: None,
        }
    }

    pub fn with_market_type(mut self, market_type: impl Into<String>) -> Self {
        self.market_type = Some(market_type.into());
        self
    }

    pub fn with_source_sequence(mut self, source_sequence: Option<i64>) -> Self {
        self.source_sequence = source_sequence;
        self
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum LiveMarketDataUpdate {
    BookSnapshot {
        bids: Vec<LiveBookLevel>,
        asks: Vec<LiveBookLevel>,
        /// A recorder's book snapshot rather than a venue snapshot, so a live
        /// consumer can apply it to seed and ignore it afterwards.
        recorder: bool,
    },
    BookDelta {
        side: LiveSide,
        price: f64,
        qty_before: Option<f64>,
        qty_after: f64,
        level: Option<u64>,
    },
    OrderBookDelta {
        side: LiveSide,
        price: f64,
        qty_before: Option<f64>,
        qty_after: f64,
        order_id: String,
        order_qty_after: f64,
        previous_order_side: Option<LiveSide>,
        previous_order_price: Option<f64>,
    },
    KuruAddOrder {
        source_event_type: KuruSourceEventType,
        update: KuruAddOrderUpdate,
    },
    KuruCancelOrder {
        update: KuruCancelOrderUpdate,
    },
    KuruTradeOrder {
        update: KuruTradeOrderUpdate,
    },
    Kuru2TradeOrder {
        update: Kuru2TradeOrderUpdate,
    },
    PerplOrderUpdate {
        source_event_type: PerplSourceEventType,
        update: OrderBookUpdate,
    },
    PerplMakerOrderFilled {
        update: PerplMakerOrderFilledUpdate,
    },
    DrakeAddOrder {
        update: DrakeAddOrderUpdate,
    },
    DrakeChangeOrder {
        update: DrakeChangeOrderUpdate,
    },
    DrakeCancelOrder {
        source_event_type: DrakeSourceEventType,
        update: DrakeCancelOrderUpdate,
    },
    DrakeMakerOrderMatched {
        update: DrakeTradeOrderUpdate,
    },
    Trade {
        side: LiveSide,
        price: f64,
        quantity: f64,
        trade_id: Option<String>,
    },
    Status {
        message: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiveSide {
    Buy,
    Sell,
}

impl From<Side> for LiveSide {
    fn from(side: Side) -> Self {
        match side {
            Side::Buy => Self::Buy,
            Side::Sell => Self::Sell,
        }
    }
}

pub fn live_updates_from_market_data_updates(
    updates: Vec<MarketDataUpdate>,
) -> Vec<LiveMarketDataUpdate> {
    updates
        .into_iter()
        .filter_map(live_update_from_market_data_update)
        .collect()
}

fn live_update_from_market_data_update(update: MarketDataUpdate) -> Option<LiveMarketDataUpdate> {
    let recorder = update.is_recorder_book_snapshot();
    let source_event_type = update.header.source_event_type;
    match update.payload {
        MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)) => {
            Some(LiveMarketDataUpdate::BookSnapshot {
                recorder,
                bids: snapshot
                    .bids
                    .iter()
                    .map(live_book_level_from_feed_level)
                    .collect(),
                asks: snapshot
                    .asks
                    .iter()
                    .map(live_book_level_from_feed_level)
                    .collect(),
            })
        }
        MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::Kuru(kuru))) => {
            let source_event_type = match source_event_type {
                SourceEventType::Kuru(source_event_type) => source_event_type,
                _ => KuruSourceEventType::OrderCreated,
            };
            Some(LiveMarketDataUpdate::KuruAddOrder {
                source_event_type,
                update: kuru,
            })
        }
        MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::Drake(drake))) => {
            Some(LiveMarketDataUpdate::DrakeAddOrder { update: drake })
        }
        MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::Kuru(kuru))) => {
            Some(LiveMarketDataUpdate::KuruCancelOrder { update: kuru })
        }
        MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::Drake(drake))) => {
            let source_event_type = match source_event_type {
                SourceEventType::Drake(source_event_type) => source_event_type,
                _ => DrakeSourceEventType::OrderCancelled,
            };
            Some(LiveMarketDataUpdate::DrakeCancelOrder {
                source_event_type,
                update: drake,
            })
        }
        MarketDataUpdatePayload::Order(OrderUpdate::Change(ChangeOrderUpdate::Drake(drake))) => {
            Some(LiveMarketDataUpdate::DrakeChangeOrder { update: drake })
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(kuru)) => {
            Some(LiveMarketDataUpdate::KuruTradeOrder { update: kuru })
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(kuru2)) => {
            Some(LiveMarketDataUpdate::Kuru2TradeOrder { update: kuru2 })
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Perpl(perpl)) => {
            Some(LiveMarketDataUpdate::PerplMakerOrderFilled { update: perpl })
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Drake(drake)) => {
            Some(LiveMarketDataUpdate::DrakeMakerOrderMatched { update: drake })
        }
        MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(update)))
        | MarketDataUpdatePayload::Order(OrderUpdate::Change(ChangeOrderUpdate::BookUpdate(
            update,
        )))
        | MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::BookUpdate(
            update,
        ))) => Some(live_order_book_delta_from_update(source_event_type, update)),
        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(update)) => {
            Some(LiveMarketDataUpdate::Trade {
                side: update.side.into(),
                price: update.price,
                quantity: update.size,
                trade_id: None,
            })
        }
        _ => None,
    }
}

/// Carry per-order detail into the live snapshot. An order-keyed consumer
/// rebuilds its book by `(price, order_id)`, so a level published as one
/// anonymous quantity cannot be maintained: the first delta at that price
/// discards it. Levels whose orders have no id stay aggregate, because the
/// consumer requires an id on every entry it parses.
fn live_book_level_from_feed_level(level: &FeedBookLevel) -> LiveBookLevel {
    let mut live = LiveBookLevel::new(level.price, level.quantity());
    if !level.orders.is_empty() && level.orders.iter().all(|order| order.order_id.is_some()) {
        live.orders = level.orders.clone();
    }
    live
}

fn live_order_book_delta_from_update(
    source_event_type: SourceEventType,
    update: OrderBookUpdate,
) -> LiveMarketDataUpdate {
    if let SourceEventType::Perpl(source_event_type) = source_event_type {
        return LiveMarketDataUpdate::PerplOrderUpdate {
            source_event_type,
            update,
        };
    }
    let previous_order_side = update.previous_order_side.map(Into::into);
    let previous_order_price = update.previous_order_price;
    LiveMarketDataUpdate::OrderBookDelta {
        side: update.book_update.side.into(),
        price: update.book_update.price,
        qty_before: Some(update.book_update.qty_before),
        qty_after: update.book_update.qty_after,
        order_id: update.order_id.to_string(),
        order_qty_after: update.order_qty_after,
        previous_order_side,
        previous_order_price,
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct LiveBookLevel {
    pub price: f64,
    pub quantity: f64,
    pub orders: Vec<algo_mm_feed::BookOrder>,
}

impl LiveBookLevel {
    pub fn new(price: f64, quantity: f64) -> Self {
        Self {
            price,
            quantity,
            orders: Vec::new(),
        }
    }
}

pub fn new_publisher_session_id(prefix: &str) -> String {
    format!(
        "{}-{}-{}",
        subject_token(prefix),
        std::process::id(),
        now_unix_nanos()
    )
}

pub fn market_data_subject(exchange: &str, instrument: &str, channel: &str) -> String {
    format!(
        "md.{}.{}.{}",
        subject_token(exchange),
        subject_token(instrument),
        subject_token(channel)
    )
}

pub fn nats_addr_from_url(value: &str) -> Result<String, String> {
    let raw = value.trim();
    if raw.is_empty() {
        return Err("address is empty".to_string());
    }
    let stripped = raw
        .strip_prefix("nats://")
        .or_else(|| raw.strip_prefix("tcp://"))
        .unwrap_or(raw);
    if stripped.starts_with("tls://") {
        return Err("tls:// URLs are not supported by the built-in publisher".to_string());
    }
    let without_path = stripped.split('/').next().unwrap_or(stripped);
    if without_path.is_empty() {
        return Err("address must include host:port".to_string());
    }
    Ok(without_path.to_string())
}

fn publisher_loop(addr: String, client_name: String, receiver: Receiver<PublishMessage>) {
    let mut reconnect_delay = Duration::from_millis(250);
    loop {
        match NatsPublishClient::connect(&addr, &client_name) {
            Ok(mut client) => {
                reconnect_delay = Duration::from_millis(250);
                loop {
                    match receiver.recv() {
                        Ok(message) => {
                            if let Err(error) = client.publish(&message.subject, &message.payload) {
                                eprintln!("live market-data NATS publish failed: {error}");
                                break;
                            }
                        }
                        Err(_) => return,
                    }
                }
            }
            Err(error) => {
                eprintln!("live market-data NATS connect failed: {error}");
                thread::sleep(reconnect_delay);
                reconnect_delay = (reconnect_delay * 2).min(Duration::from_secs(10));
            }
        }
    }
}

struct NatsPublishClient {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl NatsPublishClient {
    fn connect(addr: &str, client_name: &str) -> std::io::Result<Self> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        let writer = stream.try_clone()?;
        let mut client = Self {
            reader: BufReader::new(stream),
            writer,
        };
        client.read_info_line()?;
        client.write_line(&format!(
            r#"CONNECT {{"verbose":false,"pedantic":false,"name":"{client_name}"}}"#
        ))?;
        client.write_line("PING")?;
        client.writer.flush()?;
        Ok(client)
    }

    fn read_info_line(&mut self) -> std::io::Result<()> {
        let mut line = String::new();
        self.reader.read_line(&mut line)?;
        Ok(())
    }

    fn publish(&mut self, subject: &str, payload: &[u8]) -> std::io::Result<()> {
        write!(self.writer, "PUB {subject} {}\r\n", payload.len())?;
        self.writer.write_all(payload)?;
        self.writer.write_all(b"\r\n")?;
        Ok(())
    }

    fn write_line(&mut self, line: &str) -> std::io::Result<()> {
        self.writer.write_all(line.as_bytes())?;
        self.writer.write_all(b"\r\n")
    }
}

fn market_data_envelope(meta: LiveEnvelopeMeta, updates: Vec<LiveMarketDataUpdate>) -> JsonValue {
    let mut source = serde_json::Map::new();
    if let Some(source_sequence) = meta.source_sequence {
        source.insert("source_sequence".to_string(), json!(source_sequence));
    }
    let feed_instrument = if meta.instrument.contains('.') {
        meta.instrument.to_ascii_uppercase()
    } else {
        format!(
            "{}.{}",
            meta.exchange.to_ascii_uppercase(),
            meta.instrument.to_ascii_uppercase()
        )
    };
    json!({
        "schema_version": 1,
        "feed_id": format!("{}.{}", feed_instrument, meta.channel),
        "exchange": meta.exchange.to_ascii_uppercase(),
        "instrument": meta.instrument,
        "market_type": meta.market_type,
        "channel": meta.channel,
        "publisher_sequence": meta.publisher_sequence,
        "publisher_session_id": meta.publisher_session_id,
        "packet_type": "Data",
        "event_ts_ns": meta.event_ts_ns,
        "received_ts_ns": meta.received_ts_ns,
        "normalized_ts_ns": meta.normalized_ts_ns,
        "published_ts_ns": now_unix_nanos(),
        "source": JsonValue::Object(source),
        "updates": updates.into_iter().map(update_json).collect::<Vec<_>>(),
    })
}

fn update_json(update: LiveMarketDataUpdate) -> JsonValue {
    match update {
        LiveMarketDataUpdate::BookSnapshot {
            bids,
            asks,
            recorder,
        } => {
            let mut value = json!({
                "type": "BookSnapshot",
                "bids": bids.into_iter().map(level_json).collect::<Vec<_>>(),
                "asks": asks.into_iter().map(level_json).collect::<Vec<_>>(),
            });
            if recorder {
                value["recorder"] = json!(true);
            }
            value
        }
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
        LiveMarketDataUpdate::OrderBookDelta {
            side,
            price,
            qty_before,
            qty_after,
            order_id,
            order_qty_after,
            previous_order_side,
            previous_order_price,
        } => {
            let mut value = serde_json::Map::new();
            value.insert("type".to_string(), json!("OrderBookDelta"));
            value.insert("side".to_string(), json!(side.as_str()));
            value.insert("price".to_string(), json!(price));
            if let Some(qty_before) = qty_before {
                value.insert("qty_before".to_string(), json!(qty_before));
            }
            value.insert("qty_after".to_string(), json!(qty_after));
            value.insert("order_id".to_string(), json!(order_id));
            value.insert("order_qty_after".to_string(), json!(order_qty_after));
            if let Some(previous_order_side) = previous_order_side {
                value.insert(
                    "previous_order_side".to_string(),
                    json!(previous_order_side.as_str()),
                );
            }
            if let Some(previous_order_price) = previous_order_price {
                value.insert(
                    "previous_order_price".to_string(),
                    json!(previous_order_price),
                );
            }
            JsonValue::Object(value)
        }
        LiveMarketDataUpdate::KuruAddOrder {
            source_event_type,
            update,
        } => {
            let mut value = typed_order_update_json("KuruAddOrder", &update.order_book_update);
            value.insert(
                "source_event_type".to_string(),
                json!(kuru_source_event_type_str(source_event_type)),
            );
            value.insert("order_id".to_string(), json!(update.order_id));
            value.insert("owner".to_string(), json!(update.owner));
            value.insert(
                "side".to_string(),
                json!(LiveSide::from(update.side).as_str()),
            );
            value.insert("price_raw".to_string(), json!(update.price_raw));
            value.insert("price".to_string(), json!(update.price));
            value.insert("size_raw".to_string(), json!(update.size_raw));
            value.insert("size".to_string(), json!(update.size));
            value.insert("flipped_id".to_string(), json!(update.flipped_id));
            value.insert(
                "flipped_price_raw".to_string(),
                json!(update.flipped_price_raw),
            );
            value.insert("flipped_price".to_string(), json!(update.flipped_price));
            JsonValue::Object(value)
        }
        LiveMarketDataUpdate::KuruCancelOrder { update } => {
            let mut value = typed_order_update_json("KuruCancelOrder", &update.order_book_update);
            value.insert("order_id".to_string(), json!(update.order_id));
            value.insert("owner".to_string(), json!(update.owner));
            value.insert(
                "side".to_string(),
                json!(LiveSide::from(update.side).as_str()),
            );
            value.insert("price_raw".to_string(), json!(update.price_raw));
            value.insert("price".to_string(), json!(update.price));
            value.insert("size_raw".to_string(), json!(update.size_raw));
            value.insert("size".to_string(), json!(update.size));
            JsonValue::Object(value)
        }
        LiveMarketDataUpdate::KuruTradeOrder { update } => {
            let mut value = typed_order_update_json("KuruTradeOrder", &update.order_book_update);
            value.insert("order_id".to_string(), json!(update.order_id));
            value.insert("maker".to_string(), json!(update.maker));
            value.insert("taker".to_string(), json!(update.taker));
            value.insert(
                "maker_side".to_string(),
                json!(LiveSide::from(update.maker_side).as_str()),
            );
            value.insert(
                "taker_side".to_string(),
                json!(LiveSide::from(update.taker_side).as_str()),
            );
            value.insert("price_raw".to_string(), json!(update.price_raw));
            value.insert("price".to_string(), json!(update.price));
            value.insert("filled_size_raw".to_string(), json!(update.filled_size_raw));
            value.insert("filled_size".to_string(), json!(update.filled_size));
            value.insert(
                "remaining_size_raw".to_string(),
                json!(update.remaining_size_raw),
            );
            value.insert("remaining_size".to_string(), json!(update.remaining_size));
            value.insert("notional".to_string(), json!(update.notional));
            JsonValue::Object(value)
        }
        LiveMarketDataUpdate::Kuru2TradeOrder { update } => {
            let mut value = typed_order_update_json("Kuru2TradeOrder", &update.order_book_update);
            value.insert("trade_id".to_string(), json!(update.trade_id));
            value.insert("maker_order_id".to_string(), json!(update.order_id));
            value.insert(
                "maker_account_id".to_string(),
                json!(update.maker_account_id),
            );
            value.insert(
                "taker_account_id".to_string(),
                json!(update.taker_account_id),
            );
            value.insert(
                "maker_side".to_string(),
                json!(LiveSide::from(update.maker_side).as_str()),
            );
            value.insert(
                "taker_side".to_string(),
                json!(LiveSide::from(update.taker_side).as_str()),
            );
            value.insert("price_raw".to_string(), json!(update.price_raw));
            value.insert("price".to_string(), json!(update.price));
            // Raw sizes are uint96 on chain, past what a JSON number holds.
            value.insert(
                "filled_size_raw".to_string(),
                json!(update.filled_size_raw.to_string()),
            );
            value.insert("filled_size".to_string(), json!(update.filled_size));
            value.insert(
                "remaining_size_raw".to_string(),
                json!(update.remaining_size_raw.to_string()),
            );
            value.insert("remaining_size".to_string(), json!(update.remaining_size));
            value.insert("notional".to_string(), json!(update.notional));
            value.insert("maker_fee_pps".to_string(), json!(update.maker_fee_pps));
            value.insert("maker_fee_quote".to_string(), json!(update.maker_fee_quote));
            JsonValue::Object(value)
        }
        LiveMarketDataUpdate::PerplOrderUpdate {
            source_event_type,
            update,
        } => {
            let mut value = typed_order_update_json("PerplOrderUpdate", &update);
            value.insert(
                "source_event_type".to_string(),
                json!(perpl_source_event_type_str(source_event_type)),
            );
            JsonValue::Object(value)
        }
        LiveMarketDataUpdate::PerplMakerOrderFilled { update } => {
            let mut value =
                typed_order_update_json("PerplMakerOrderFilled", &update.order_book_update);
            // `order_id` is the book's key, `account:order`; the exchange's own
            // number for the order goes beside it, never over it.
            value.insert("maker_order_id".to_string(), json!(update.order_id));
            value.insert("account_id".to_string(), json!(update.account_id));
            value.insert(
                "maker_side".to_string(),
                json!(LiveSide::from(update.maker_side).as_str()),
            );
            value.insert(
                "taker_side".to_string(),
                json!(LiveSide::from(update.taker_side).as_str()),
            );
            value.insert("price_raw".to_string(), json!(update.price_raw));
            value.insert("price".to_string(), json!(update.price));
            value.insert("filled_lot_raw".to_string(), json!(update.filled_lot_raw));
            value.insert("filled_lot".to_string(), json!(update.filled_lot));
            if let Some(remaining_lot) = update.remaining_lot {
                value.insert("remaining_lot".to_string(), json!(remaining_lot));
            }
            JsonValue::Object(value)
        }
        LiveMarketDataUpdate::DrakeAddOrder { update } => {
            let mut value = typed_order_update_json("DrakeAddOrder", &update.order_book_update);
            value.insert("order_id".to_string(), json!(update.order_id));
            if let Some(portfolio) = update.portfolio {
                value.insert("portfolio".to_string(), json!(portfolio));
            }
            value.insert(
                "side".to_string(),
                json!(LiveSide::from(update.side).as_str()),
            );
            value.insert("price_raw".to_string(), json!(update.price_raw));
            value.insert("price".to_string(), json!(update.price));
            value.insert("size_raw".to_string(), json!(update.size_raw));
            value.insert("size".to_string(), json!(update.size));
            JsonValue::Object(value)
        }
        LiveMarketDataUpdate::DrakeChangeOrder { update } => {
            let mut value = typed_order_update_json("DrakeChangeOrder", &update.order_book_update);
            value.insert("order_id".to_string(), json!(update.order_id));
            if let Some(portfolio) = update.portfolio {
                value.insert("portfolio".to_string(), json!(portfolio));
            }
            value.insert(
                "side".to_string(),
                json!(LiveSide::from(update.side).as_str()),
            );
            value.insert("price_raw".to_string(), json!(update.price_raw));
            value.insert("price".to_string(), json!(update.price));
            value.insert("size_raw".to_string(), json!(update.size_raw));
            value.insert("size".to_string(), json!(update.size));
            JsonValue::Object(value)
        }
        LiveMarketDataUpdate::DrakeCancelOrder {
            source_event_type,
            update,
        } => {
            let mut value = typed_order_update_json("DrakeCancelOrder", &update.order_book_update);
            value.insert(
                "source_event_type".to_string(),
                json!(drake_source_event_type_str(source_event_type)),
            );
            value.insert("order_id".to_string(), json!(update.order_id));
            if let Some(portfolio) = update.portfolio {
                value.insert("portfolio".to_string(), json!(portfolio));
            }
            value.insert(
                "side".to_string(),
                json!(LiveSide::from(update.side).as_str()),
            );
            value.insert("price_raw".to_string(), json!(update.price_raw));
            value.insert("price".to_string(), json!(update.price));
            value.insert("size_raw".to_string(), json!(update.size_raw));
            value.insert("size".to_string(), json!(update.size));
            JsonValue::Object(value)
        }
        LiveMarketDataUpdate::DrakeMakerOrderMatched { update } => {
            let mut value =
                typed_order_update_json("DrakeMakerOrderMatched", &update.order_book_update);
            value.insert("order_id".to_string(), json!(update.order_id));
            if let Some(portfolio) = update.portfolio {
                value.insert("portfolio".to_string(), json!(portfolio));
            }
            value.insert(
                "maker_side".to_string(),
                json!(LiveSide::from(update.maker_side).as_str()),
            );
            value.insert(
                "taker_side".to_string(),
                json!(LiveSide::from(update.taker_side).as_str()),
            );
            value.insert("price_raw".to_string(), json!(update.price_raw));
            value.insert("price".to_string(), json!(update.price));
            value.insert("filled_size_raw".to_string(), json!(update.filled_size_raw));
            value.insert("filled_size".to_string(), json!(update.filled_size));
            if let Some(remaining_size_raw) = update.remaining_size_raw {
                value.insert("remaining_size_raw".to_string(), json!(remaining_size_raw));
            }
            if let Some(remaining_size) = update.remaining_size {
                value.insert("remaining_size".to_string(), json!(remaining_size));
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
    }
}

fn typed_order_update_json(
    update_type: &str,
    update: &OrderBookUpdate,
) -> serde_json::Map<String, JsonValue> {
    let mut value = serde_json::Map::new();
    value.insert("type".to_string(), json!(update_type));
    value.insert(
        "side".to_string(),
        json!(LiveSide::from(update.book_update.side).as_str()),
    );
    value.insert("price".to_string(), json!(update.book_update.price));
    value.insert(
        "qty_before".to_string(),
        json!(update.book_update.qty_before),
    );
    value.insert("qty_after".to_string(), json!(update.book_update.qty_after));
    value.insert("order_id".to_string(), json!(update.order_id.to_string()));
    value.insert("order_qty_after".to_string(), json!(update.order_qty_after));
    if let Some(sequence) = update.queue_sequence {
        value.insert("queue_sequence".to_string(), json!(sequence));
    }
    if let Some(previous_order_side) = update.previous_order_side {
        value.insert(
            "previous_order_side".to_string(),
            json!(LiveSide::from(previous_order_side).as_str()),
        );
    }
    if let Some(previous_order_price) = update.previous_order_price {
        value.insert(
            "previous_order_price".to_string(),
            json!(previous_order_price),
        );
    }
    if let Some(attrs) = update.book_update.blockchain_attrs.as_ref() {
        value.insert("blockchain_attrs".to_string(), blockchain_attrs_json(attrs));
    }
    value
}

fn blockchain_attrs_json(attrs: &BlockchainAttrs) -> JsonValue {
    let mut value = serde_json::Map::new();
    value.insert("block_number".to_string(), json!(attrs.block_number));
    if let Some(transaction_index) = attrs.transaction_index {
        value.insert("transaction_index".to_string(), json!(transaction_index));
    }
    value.insert("log_index".to_string(), json!(attrs.log_index));
    if let Some(transaction_hash) = attrs.transaction_hash.as_ref() {
        value.insert("transaction_hash".to_string(), json!(transaction_hash));
    }
    JsonValue::Object(value)
}

fn kuru_source_event_type_str(source_event_type: KuruSourceEventType) -> &'static str {
    match source_event_type {
        KuruSourceEventType::OrderBookSnapshot => "OrderBookSnapshot",
        KuruSourceEventType::OrderCreated => "OrderCreated",
        KuruSourceEventType::FlipOrderCreated => "FlipOrderCreated",
        KuruSourceEventType::FlippedOrderCreated => "FlippedOrderCreated",
        KuruSourceEventType::OrderCanceled => "OrderCanceled",
        KuruSourceEventType::Trade => "Trade",
    }
}

fn perpl_source_event_type_str(source_event_type: PerplSourceEventType) -> &'static str {
    match source_event_type {
        PerplSourceEventType::OrderBookSnapshot => "OrderBookSnapshot",
        PerplSourceEventType::OrderPlaced => "OrderPlaced",
        PerplSourceEventType::OrderChanged => "OrderChanged",
        PerplSourceEventType::OrderCancelled => "OrderCancelled",
        PerplSourceEventType::OrderCancelledByAuthority => "OrderCancelledByAuthority",
        PerplSourceEventType::ClearingOrder => "ClearingOrder",
        PerplSourceEventType::OrderExpired => "OrderExpired",
        PerplSourceEventType::MakerOrderFilled => "MakerOrderFilled",
        PerplSourceEventType::TakerOrderFilled => "TakerOrderFilled",
        PerplSourceEventType::OrderRequest => "OrderRequest",
        PerplSourceEventType::OrderPostFailed => "OrderPostFailed",
        PerplSourceEventType::UnableToCancelOrder => "UnableToCancelOrder",
        PerplSourceEventType::MakerOrderSettlementFailed => "MakerOrderSettlementFailed",
    }
}

fn drake_source_event_type_str(source_event_type: DrakeSourceEventType) -> &'static str {
    match source_event_type {
        DrakeSourceEventType::OrderBookSnapshot => "OrderBookSnapshot",
        DrakeSourceEventType::LimitOrderCreated => "LimitOrderCreated",
        DrakeSourceEventType::LimitOrderModified => "LimitOrderModified",
        DrakeSourceEventType::OrderCancelled => "OrderCancelled",
        DrakeSourceEventType::OrderRejectedAndRemoved => "OrderRejectedAndRemoved",
        DrakeSourceEventType::OrderStateChanged => "OrderStateChanged",
        DrakeSourceEventType::MakerOrderMatched => "MakerOrderMatched",
    }
}

fn level_json(level: LiveBookLevel) -> JsonValue {
    let mut value = json!({ "price": level.price, "quantity": level.quantity });
    if !level.orders.is_empty() {
        value["orders"] = json!(
            level
                .orders
                .iter()
                .map(|o| json!({
                    "order_id": o.order_id.as_ref().map(ToString::to_string),
                    "quantity": o.quantity, "queue_sequence": o.queue_sequence,
                }))
                .collect::<Vec<_>>()
        );
    }
    value
}

fn subject_token(value: &str) -> String {
    let token = value
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() {
                ch.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect::<String>()
        .trim_matches('_')
        .to_string();
    if token.is_empty() {
        "unknown".to_string()
    } else {
        token
    }
}

impl LiveSide {
    fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
        }
    }
}

fn ns_i64_to_u64(value: i64) -> u64 {
    value.max(0) as u64
}

fn now_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u64::MAX as u128) as u64
}

fn env_var_any(names: &[&str]) -> Option<String> {
    names
        .iter()
        .find_map(|name| env::var(name).ok())
        .filter(|value| !value.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live_consume::parse_market_data_envelope;
    use algo_mm_core::InstrumentId;
    use algo_mm_engine::BookSnapshot;
    use algo_mm_engine::{
        CancelOrderUpdate, DrakeTradeOrderUpdate, Kuru2TradeOrderUpdate, KuruTradeOrderUpdate,
        MarketDataUpdate, MarketDataUpdatePayload, OrderUpdate, PerplSourceEventType,
        SourceEventType, TradeOrderUpdate,
    };
    use algo_mm_feed::{
        BlockchainAttrs, BookOrder, BookUpdate, FeedBookLevel, OrderBookUpdate, TradeUpdate,
    };

    #[test]
    fn parses_nats_addresses() {
        assert_eq!(
            nats_addr_from_url("nats://127.0.0.1:4222").unwrap(),
            "127.0.0.1:4222"
        );
        assert_eq!(
            nats_addr_from_url("127.0.0.1:4222").unwrap(),
            "127.0.0.1:4222"
        );
        assert!(nats_addr_from_url("").is_err());
        assert!(nats_addr_from_url("tls://127.0.0.1:4222").is_err());
    }

    #[test]
    fn builds_sanitized_subjects() {
        assert_eq!(
            market_data_subject("OKX", "MON-USDT-SWAP", "default"),
            "md.okx.mon_usdt_swap.default"
        );
    }

    #[test]
    fn serializes_viewer_compatible_envelope() {
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new("coinbase", "MONUSD", 7, "session-1", 11, 12)
                .with_market_type("spot")
                .with_source_sequence(Some(99)),
            vec![
                LiveMarketDataUpdate::BookDelta {
                    side: LiveSide::Buy,
                    price: 1.23,
                    qty_before: None,
                    qty_after: 4.56,
                    level: Some(0),
                },
                LiveMarketDataUpdate::Trade {
                    side: LiveSide::Sell,
                    price: 1.24,
                    quantity: 3.0,
                    trade_id: Some("abc".to_string()),
                },
            ],
        );
        assert_eq!(envelope["schema_version"], json!(1));
        assert_eq!(envelope["feed_id"], json!("COINBASE.MONUSD.default"));
        assert_eq!(envelope["updates"][0]["type"], json!("BookDelta"));
        assert_eq!(envelope["updates"][0]["qty_after"], json!(4.56));
        assert_eq!(envelope["updates"][1]["quantity"], json!(3.0));
    }

    /// An order-keyed consumer rebuilds its book by `(price, order_id)`, so a
    /// snapshot has to name the orders it is seeding.
    #[test]
    fn snapshot_levels_keep_their_order_ids() {
        let snapshot = BookSnapshot::new(
            7,
            InstrumentId::from("KURU.MONUSDC"),
            vec![FeedBookLevel::new(
                1.0,
                vec![BookOrder::new("11", 2.0), BookOrder::new("12", 3.0)],
            )],
            vec![FeedBookLevel::new(1.1, vec![BookOrder::new("13", 4.0)])],
        );
        let updates =
            live_updates_from_market_data_updates(vec![MarketDataUpdate::book_snapshot(snapshot)]);
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new("kuru", "MONUSDC", 1, "session-1", 11, 12),
            updates,
        );

        let bid = &envelope["updates"][0]["bids"][0];
        assert_eq!(bid["price"], json!(1.0));
        assert_eq!(bid["quantity"], json!(5.0));
        assert_eq!(bid["orders"][0]["order_id"], json!("11"));
        assert_eq!(bid["orders"][0]["quantity"], json!(2.0));
        assert_eq!(bid["orders"][1]["order_id"], json!("12"));
        assert_eq!(
            envelope["updates"][0]["asks"][0]["orders"][0]["order_id"],
            json!("13")
        );
    }

    /// A venue whose levels are genuinely aggregate keeps the old shape. The
    /// consumer rejects an entry without an id, so a null would fail the parse.
    #[test]
    fn aggregate_snapshot_levels_stay_aggregate() {
        let snapshot = BookSnapshot::new(
            7,
            InstrumentId::from("BINANCE.BTCUSDT"),
            vec![FeedBookLevel::aggregate(1.0, 5.0)],
            vec![FeedBookLevel::aggregate(1.1, 4.0)],
        );
        let updates =
            live_updates_from_market_data_updates(vec![MarketDataUpdate::book_snapshot(snapshot)]);
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new("binance", "BTCUSDT", 1, "session-1", 11, 12),
            updates,
        );

        let bid = &envelope["updates"][0]["bids"][0];
        assert_eq!(bid["quantity"], json!(5.0));
        assert_eq!(bid.get("orders"), None);
    }

    /// A live strategy seeds from a recorder's book snapshot and then ignores
    /// them, but applies every venue snapshot, so the two must stay distinct.
    #[test]
    fn recorder_book_snapshots_stay_distinct_from_venue_snapshots_live() {
        let snapshot = |instrument: &str| {
            BookSnapshot::new(
                7,
                InstrumentId::from(instrument),
                vec![FeedBookLevel::aggregate(1.0, 2.0)],
                vec![FeedBookLevel::aggregate(1.1, 3.0)],
            )
        };
        let round_trip = |update: MarketDataUpdate| {
            let envelope = market_data_envelope(
                LiveEnvelopeMeta::new("kuru2", "WETHUSDC", 1, "session-1", 11, 12),
                live_updates_from_market_data_updates(vec![update]),
            );
            let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
                .unwrap()
                .unwrap();
            (envelope, parsed.packet.unwrap().updates()[0].clone())
        };

        let (envelope, recorder) = round_trip(MarketDataUpdate::kuru2_order_book_snapshot(
            snapshot("KURU2.WETHUSDC"),
        ));
        assert_eq!(envelope["updates"][0]["recorder"], json!(true));
        assert!(recorder.as_book_snapshot().is_some());
        assert!(recorder.is_recorder_book_snapshot());

        let (envelope, venue) =
            round_trip(MarketDataUpdate::book_snapshot(snapshot("BINANCE.ETHUSDT")));
        assert!(envelope["updates"][0].get("recorder").is_none());
        assert!(venue.as_book_snapshot().is_some());
        assert!(!venue.is_recorder_book_snapshot());
    }

    /// A recorder with nothing to normalize still publishes, so the
    /// publisher sequence a consumer checks for lost messages has no holes in
    /// it. The envelope carries its meta and no packet.
    #[test]
    fn an_envelope_with_no_updates_carries_its_sequence_and_no_packet() {
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new("hellotrade", "BTCUSDCP", 41, "session-1", 11, 12),
            Vec::new(),
        );

        let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        assert_eq!(parsed.meta.publisher_sequence, Some(41));
        assert!(parsed.packet.is_none());
    }

    #[test]
    fn snapshot_order_ids_survive_a_publish_and_consume_round_trip() {
        let snapshot = BookSnapshot::new(
            7,
            InstrumentId::from("KURU.MONUSDC"),
            vec![FeedBookLevel::new(
                1.0,
                vec![BookOrder::new("11", 2.0), BookOrder::new("12", 3.0)],
            )],
            vec![FeedBookLevel::new(1.1, vec![BookOrder::new("13", 4.0)])],
        );
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new("kuru", "MONUSDC", 1, "session-1", 11, 12),
            live_updates_from_market_data_updates(vec![MarketDataUpdate::book_snapshot(snapshot)]),
        );

        let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        let packet = parsed.packet.unwrap();
        let bids = &packet.updates()[0].as_book_snapshot().unwrap().bids;
        assert_eq!(bids[0].quantity(), 5.0);
        assert_eq!(
            bids[0]
                .orders
                .iter()
                .map(|order| (
                    order.order_id.as_ref().map(ToString::to_string),
                    order.quantity
                ))
                .collect::<Vec<_>>(),
            vec![(Some("11".to_owned()), 2.0), (Some("12".to_owned()), 3.0),]
        );
    }

    #[test]
    fn serializes_order_book_delta() {
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new("kuru", "MONUSDC", 1, "session-1", 11, 12),
            vec![LiveMarketDataUpdate::OrderBookDelta {
                side: LiveSide::Buy,
                price: 1.0,
                qty_before: None,
                qty_after: 2.0,
                order_id: "42".to_string(),
                order_qty_after: 2.0,
                previous_order_side: None,
                previous_order_price: None,
            }],
        );
        assert_eq!(envelope["updates"][0]["type"], json!("OrderBookDelta"));
        assert_eq!(envelope["updates"][0]["order_id"], json!("42"));
        assert_eq!(envelope["updates"][0]["order_qty_after"], json!(2.0));
    }

    #[test]
    fn kuru_trade_order_round_trips_through_live_envelope_as_typed_update() {
        let timestamp = 1_784_180_413_000_000_000_u64;
        let timestamp_i64 = i64::try_from(timestamp).unwrap();
        let attrs = BlockchainAttrs::new(88_069_416, 2, 48).with_transaction_hash(
            "0xeac96a43b7465026e9f33a95fa7203d05e1fa479fd76d93ee71db721ecefaf0c",
        );
        let order_book_update = OrderBookUpdate::new(
            BookUpdate::new(timestamp, Side::Buy, 4032.41, 0.002, 0.0).with_blockchain_attrs(attrs),
            "13331658",
            0.0,
        );
        let update = MarketDataUpdate::kuru_trade_order(
            "KURU.XAUT0USDC",
            KuruTradeOrderUpdate {
                order_book_update,
                trade_update: TradeUpdate::new(timestamp, Side::Sell, 4032.41, 0.002),
                order_id: 13_331_658,
                maker: "0x9ace90d5ac288d52e4f9583cb91dd737f9dd1264".to_owned(),
                taker: "0x2b46c08ca648e2334a1182d31228a79e2bec1669".to_owned(),
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: "4032410000000000000000".to_owned(),
                price: 4032.41,
                filled_size_raw: "2000".to_owned(),
                filled_size: 0.002,
                remaining_size_raw: "0".to_owned(),
                remaining_size: 0.0,
                notional: 8.06482,
            },
        );
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new(
                "kuru",
                "XAUT0USDC",
                1,
                "session-1",
                timestamp_i64,
                timestamp_i64,
            ),
            live_updates_from_market_data_updates(vec![update]),
        );

        assert_eq!(envelope["updates"][0]["type"], json!("KuruTradeOrder"));
        let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        let packet = parsed.packet.unwrap();
        assert_eq!(packet.len(), 1);
        let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)) =
            &packet.updates()[0].payload
        else {
            panic!("expected typed Kuru trade-order update");
        };
        assert_eq!(update.order_id, 13_331_658);
        assert_eq!(update.maker_side, Side::Buy);
        assert_eq!(update.taker_side, Side::Sell);
        assert_eq!(update.filled_size, 0.002);
        assert_eq!(update.remaining_size, 0.0);
        assert_eq!(
            update
                .order_book_update
                .book_update
                .blockchain_attrs
                .as_ref()
                .and_then(|attrs| attrs.transaction_hash.as_deref()),
            Some("0xeac96a43b7465026e9f33a95fa7203d05e1fa479fd76d93ee71db721ecefaf0c")
        );
    }

    #[test]
    fn kuru2_trade_order_round_trips_with_exact_raw_sizes() {
        let timestamp = 1_784_180_413_000_000_000_u64;
        let timestamp_i64 = i64::try_from(timestamp).unwrap();
        // Past 2^53, so a JSON number would round it.
        let filled_size_raw = 9_007_199_254_740_993_u128;
        let order_book_update = OrderBookUpdate::new(
            BookUpdate::new(timestamp, Side::Sell, 0.020615, 2.0, 1.0)
                .with_blockchain_attrs(BlockchainAttrs::new(114_838_521, 3, 7)),
            "1213374",
            1.0,
        );
        let update = MarketDataUpdate::kuru2_trade_order(
            "KURU2.MONUSDC",
            Kuru2TradeOrderUpdate {
                order_book_update,
                trade_update: TradeUpdate::new(timestamp, Side::Buy, 0.020615, 1.0),
                trade_id: 412,
                order_id: 1_213_374,
                maker_account_id: 31,
                taker_account_id: 7,
                maker_side: Side::Sell,
                taker_side: Side::Buy,
                price_raw: 2_061_500,
                price: 0.020615,
                filled_size_raw,
                filled_size: 1.0,
                remaining_size_raw: 10_000_000_000,
                remaining_size: 1.0,
                notional: 0.020615,
                maker_fee_pps: 1_000,
                maker_fee_quote: 0.000002,
            },
        );
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new(
                "kuru2",
                "MONUSDC",
                1,
                "session-1",
                timestamp_i64,
                timestamp_i64,
            ),
            live_updates_from_market_data_updates(vec![update.clone()]),
        );

        assert_eq!(envelope["updates"][0]["type"], json!("Kuru2TradeOrder"));
        let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        let packet = parsed.packet.unwrap();
        assert_eq!(packet.updates(), std::slice::from_ref(&update));
    }

    #[test]
    fn perpl_expiry_round_trips_as_order_expired() {
        let timestamp = 1_784_180_500_000_000_000_u64;
        let timestamp_i64 = i64::try_from(timestamp).unwrap();
        let update = MarketDataUpdate::perpl_order_update(
            "PERPL.MONAUSDP",
            PerplSourceEventType::OrderExpired,
            OrderBookUpdate::new(
                BookUpdate::new(timestamp, Side::Buy, 0.031, 10.0, 0.0),
                "25:14",
                0.0,
            ),
        );
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new(
                "perpl",
                "MONAUSDP",
                1,
                "session-1",
                timestamp_i64,
                timestamp_i64,
            ),
            live_updates_from_market_data_updates(vec![update]),
        );

        assert_eq!(
            envelope["updates"][0]["source_event_type"],
            json!("OrderExpired")
        );
        let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        let packet = parsed.packet.unwrap();
        let update = &packet.updates()[0];
        assert_eq!(
            update.header.source_event_type,
            SourceEventType::Perpl(PerplSourceEventType::OrderExpired)
        );
        // An expiry removes depth, so it must not arrive as a change.
        assert_eq!(update.as_order_book_update().unwrap().order_qty_after, 0.0);
    }

    #[test]
    fn perpl_order_update_round_trips_with_source_event_type() {
        let timestamp = 1_784_180_500_000_000_000_u64;
        let timestamp_i64 = i64::try_from(timestamp).unwrap();
        let order_book_update = OrderBookUpdate::new(
            BookUpdate::new(timestamp, Side::Sell, 0.031, 10.0, 8.0),
            "25:14",
            0.0,
        );
        let update = MarketDataUpdate::perpl_order_update(
            "PERPL.MONAUSDP",
            PerplSourceEventType::OrderCancelledByAuthority,
            order_book_update,
        );
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new(
                "perpl",
                "MONAUSDP",
                1,
                "session-1",
                timestamp_i64,
                timestamp_i64,
            ),
            live_updates_from_market_data_updates(vec![update]),
        );

        assert_eq!(envelope["updates"][0]["type"], json!("PerplOrderUpdate"));
        assert_eq!(
            envelope["updates"][0]["source_event_type"],
            json!("OrderCancelledByAuthority")
        );
        let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        let packet = parsed.packet.unwrap();
        assert_eq!(packet.len(), 1);
        assert_eq!(
            packet.updates()[0].header.source_event_type,
            SourceEventType::Perpl(PerplSourceEventType::OrderCancelledByAuthority)
        );
        let MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::BookUpdate(
            update,
        ))) = &packet.updates()[0].payload
        else {
            panic!("expected typed Perpl cancel order update");
        };
        assert_eq!(update.order_id.as_str(), "25:14");
        assert_eq!(update.book_update.qty_after, 8.0);
    }

    /// Every typed order update the live stream carries, with every optional
    /// field set, must come out of a publish and consume round trip exactly
    /// as it went in: payload, instrument, and source event type. The encoder
    /// and decoder are written field by field, so a field one side writes and
    /// the other drops or misreads (as Perpl maker fills once overwrote their
    /// book key) fails here rather than in a live strategy's book.
    #[test]
    fn every_typed_order_update_round_trips_through_the_live_envelope() {
        use algo_mm_engine::{
            DrakeAddOrderUpdate, DrakeCancelOrderUpdate, DrakeChangeOrderUpdate,
            DrakeSourceEventType, KuruAddOrderUpdate, KuruCancelOrderUpdate, KuruSourceEventType,
            PerplMakerOrderFilledUpdate,
        };
        const T: u64 = 1_792_783_860_000_000_000;
        // Every optional field set, so a dropped one shows.
        let order = |side: Side, price: f64, key: &str, left: f64| {
            let mut book_update = BookUpdate::new(T, side, price, 7.5, 7.5 - (4.0 - left));
            book_update.blockchain_attrs = Some(BlockchainAttrs {
                block_number: 115_981_310,
                transaction_index: Some(4),
                log_index: 17,
                transaction_hash: Some(format!("0x{:064x}", 0xabc)),
            });
            let mut update = OrderBookUpdate::new(book_update, key, left)
                .with_previous_order_location(side, price + 0.5);
            update.queue_sequence = Some(10_827);
            update
        };
        let trade = |side: Side, price: f64, size: f64| TradeUpdate::new(T, side, price, size);
        // KURU2's plain order updates (`kuru2_order_update`) are not here: they
        // go out as generic `OrderBookDelta`s, which do not carry their source
        // event type, blockchain attributes, or queue sequence, and arrive as
        // changes. Typing them would change the wire format every level venue
        // shares, so it is left to its own change.
        let cases: Vec<(&str, &str, MarketDataUpdate)> = vec![
            (
                "kuru",
                "MONUSDC",
                MarketDataUpdate::kuru_add_order(
                    "KURU.MONUSDC",
                    KuruSourceEventType::FlipOrderCreated,
                    KuruAddOrderUpdate {
                        order_book_update: order(Side::Buy, 0.0215, "123", 4.0),
                        order_id: 123,
                        owner: "0x1111111111111111111111111111111111111111".into(),
                        side: Side::Buy,
                        price_raw: 21_500,
                        price: 0.0215,
                        size_raw: "4000".into(),
                        size: 4.0,
                        flipped_id: 124,
                        flipped_price_raw: 21_600,
                        flipped_price: 0.0216,
                    },
                ),
            ),
            (
                "kuru",
                "MONUSDC",
                MarketDataUpdate::kuru_cancel_order(
                    "KURU.MONUSDC",
                    KuruCancelOrderUpdate {
                        order_book_update: order(Side::Sell, 0.0216, "125", 0.0),
                        order_id: 125,
                        owner: "0x1111111111111111111111111111111111111111".into(),
                        side: Side::Sell,
                        price_raw: 21_600,
                        price: 0.0216,
                        size_raw: "4000".into(),
                        size: 4.0,
                    },
                ),
            ),
            (
                "kuru",
                "MONUSDC",
                MarketDataUpdate::kuru_trade_order(
                    "KURU.MONUSDC",
                    KuruTradeOrderUpdate {
                        order_book_update: order(Side::Sell, 0.0216, "126", 1.5),
                        trade_update: trade(Side::Buy, 0.0216, 2.5),
                        order_id: 126,
                        maker: "0x1111111111111111111111111111111111111111".into(),
                        taker: "0x2222222222222222222222222222222222222222".into(),
                        maker_side: Side::Sell,
                        taker_side: Side::Buy,
                        price_raw: "21600".into(),
                        price: 0.0216,
                        filled_size_raw: "2500".into(),
                        filled_size: 2.5,
                        remaining_size_raw: "1500".into(),
                        remaining_size: 1.5,
                        notional: 0.054,
                    },
                ),
            ),
            (
                "kuru2",
                "MONUSDC",
                MarketDataUpdate::kuru2_trade_order(
                    "KURU2.MONUSDC",
                    Kuru2TradeOrderUpdate {
                        order_book_update: order(Side::Buy, 0.0215, "77", 1.5),
                        trade_update: trade(Side::Sell, 0.0215, 2.5),
                        trade_id: 9_001,
                        order_id: 77,
                        maker_account_id: 3,
                        taker_account_id: 4,
                        maker_side: Side::Buy,
                        taker_side: Side::Sell,
                        price_raw: 21_500,
                        price: 0.0215,
                        filled_size_raw: 2_500,
                        filled_size: 2.5,
                        remaining_size_raw: 1_500,
                        remaining_size: 1.5,
                        notional: 0.05375,
                        maker_fee_pps: 12,
                        maker_fee_quote: 0.0001,
                    },
                ),
            ),
            (
                "perpl",
                "BTCAUSDP",
                MarketDataUpdate::perpl_order_update(
                    "PERPL.BTCAUSDP",
                    PerplSourceEventType::OrderChanged,
                    order(Side::Buy, 81252.6, "8:42", 4.0),
                ),
            ),
            (
                "perpl",
                "BTCAUSDP",
                MarketDataUpdate::perpl_maker_order_filled(
                    "PERPL.BTCAUSDP",
                    PerplMakerOrderFilledUpdate {
                        order_book_update: order(Side::Buy, 81252.6, "8:42", 1.5),
                        trade_update: trade(Side::Sell, 81252.6, 2.5),
                        order_id: 42,
                        account_id: 8,
                        maker_side: Side::Buy,
                        taker_side: Side::Sell,
                        price_raw: "812526".into(),
                        price: 81252.6,
                        filled_lot_raw: "250000".into(),
                        filled_lot: 2.5,
                        remaining_lot: Some(1.5),
                    },
                ),
            ),
            (
                "drake",
                "BTCAUSDP",
                MarketDataUpdate::drake_add_order(
                    "DRAKE.BTCAUSDP",
                    DrakeAddOrderUpdate {
                        order_book_update: order(Side::Buy, 81250.0, "55", 4.0),
                        order_id: 55,
                        portfolio: Some("0xportfolio".into()),
                        side: Side::Buy,
                        price_raw: "8125000".into(),
                        price: 81250.0,
                        size_raw: "400".into(),
                        size: 4.0,
                    },
                ),
            ),
            (
                "drake",
                "BTCAUSDP",
                MarketDataUpdate::drake_change_order(
                    "DRAKE.BTCAUSDP",
                    DrakeChangeOrderUpdate {
                        order_book_update: order(Side::Buy, 81251.0, "55", 3.0),
                        order_id: 55,
                        portfolio: Some("0xportfolio".into()),
                        side: Side::Buy,
                        price_raw: "8125100".into(),
                        price: 81251.0,
                        size_raw: "300".into(),
                        size: 3.0,
                    },
                ),
            ),
            (
                "drake",
                "BTCAUSDP",
                MarketDataUpdate::drake_cancel_order(
                    "DRAKE.BTCAUSDP",
                    DrakeSourceEventType::OrderRejectedAndRemoved,
                    DrakeCancelOrderUpdate {
                        order_book_update: order(Side::Buy, 81251.0, "55", 0.0),
                        order_id: 55,
                        portfolio: Some("0xportfolio".into()),
                        side: Side::Buy,
                        price_raw: "8125100".into(),
                        price: 81251.0,
                        size_raw: "300".into(),
                        size: 3.0,
                    },
                ),
            ),
            (
                "drake",
                "BTCAUSDP",
                MarketDataUpdate::drake_maker_order_matched(
                    "DRAKE.BTCAUSDP",
                    DrakeTradeOrderUpdate {
                        order_book_update: order(Side::Sell, 81260.0, "56", 1.5),
                        trade_update: trade(Side::Buy, 81260.0, 2.5),
                        order_id: 56,
                        portfolio: Some("0xportfolio".into()),
                        maker_side: Side::Sell,
                        taker_side: Side::Buy,
                        price_raw: "8126000".into(),
                        price: 81260.0,
                        filled_size_raw: "250".into(),
                        filled_size: 2.5,
                        remaining_size_raw: Some("150".into()),
                        remaining_size: Some(1.5),
                    },
                ),
            ),
        ];
        let mut failures = Vec::new();
        for (exchange, symbol, update) in cases {
            let envelope = market_data_envelope(
                LiveEnvelopeMeta::new(exchange, symbol, 1, "session-1", T as i64, T as i64),
                live_updates_from_market_data_updates(vec![update.clone()]),
            );
            let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
                .unwrap()
                .unwrap()
                .packet
                .unwrap();
            let [decoded] = parsed.updates() else {
                failures.push(format!("{exchange}: {} updates", parsed.updates().len()));
                continue;
            };
            if decoded.payload != update.payload
                || decoded.header.instrument != update.header.instrument
                || decoded.header.source_event_type != update.header.source_event_type
            {
                failures.push(format!(
                    "{:?}\n  sent     {:?}\n  received {:?}",
                    update.header.source_event_type, update, decoded
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    fn perpl_envelope(updates: Vec<MarketDataUpdate>, sequence: i64) -> JsonValue {
        let timestamp = 1_792_783_860_000_000_000_i64;
        market_data_envelope(
            LiveEnvelopeMeta::new(
                "perpl",
                "BTCAUSDP",
                sequence,
                "session-1",
                timestamp,
                timestamp,
            ),
            live_updates_from_market_data_updates(updates),
        )
    }

    /// Account 8's bid, exchange order 42, after a fill of `filled` from 0.00123.
    fn perpl_maker_fill(filled: f64) -> MarketDataUpdate {
        let left = 0.00123 - filled;
        MarketDataUpdate::perpl_maker_order_filled(
            "PERPL.BTCAUSDP",
            algo_mm_engine::PerplMakerOrderFilledUpdate {
                order_book_update: OrderBookUpdate::new(
                    BookUpdate::new(1_792_783_860_000_000_000, Side::Buy, 81252.6, 0.00123, left),
                    "8:42",
                    left,
                ),
                trade_update: TradeUpdate::new(
                    1_792_783_860_000_000_000,
                    Side::Sell,
                    81252.6,
                    filled,
                ),
                order_id: 42,
                account_id: 8,
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: "812526".into(),
                price: 81252.6,
                filled_lot_raw: format!("{}", (filled * 1e5).round()),
                filled_lot: filled,
                remaining_lot: Some(left),
            },
        )
    }

    fn parsed_perpl_fill(envelope: &JsonValue) -> algo_mm_engine::PerplMakerOrderFilledUpdate {
        let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        let packet = parsed.packet.unwrap();
        let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Perpl(fill)) =
            &packet.updates()[0].payload
        else {
            panic!("expected a Perpl maker fill");
        };
        fill.clone()
    }

    /// A maker fill names the filled order by the book's `account:order` key,
    /// as the placement did, with the exchange's own order number beside it.
    #[test]
    fn perpl_maker_fill_keeps_the_book_order_key_through_the_live_envelope() {
        let envelope = perpl_envelope(vec![perpl_maker_fill(0.0005)], 1);
        assert_eq!(envelope["updates"][0]["order_id"], json!("8:42"));
        assert_eq!(envelope["updates"][0]["maker_order_id"], json!(42));
        let fill = parsed_perpl_fill(&envelope);
        assert_eq!(fill.order_book_update.order_id.as_str(), "8:42");
        assert_eq!((fill.account_id, fill.order_id), (8, 42));
    }

    /// Recorders before `maker_order_id` wrote the exchange's order number over
    /// the book key; a consumer rebuilds the key from the fill's account.
    #[test]
    fn perpl_maker_fill_from_an_older_recorder_still_names_the_book_order() {
        let mut envelope = perpl_envelope(vec![perpl_maker_fill(0.0005)], 1);
        let update = envelope["updates"][0].as_object_mut().unwrap();
        update.remove("maker_order_id");
        update.insert("order_id".into(), json!(42));
        let fill = parsed_perpl_fill(&envelope);
        assert_eq!(fill.order_book_update.order_id.as_str(), "8:42");
        assert_eq!((fill.account_id, fill.order_id), (8, 42));
    }

    /// The live feed must shrink and then drop a resting Perpl order as it
    /// fills. Before the fix it kept the order at full size, the fill landed on
    /// an order `42` no book held, and the stale order stayed until a trade
    /// through it was taken as proof it had gone.
    #[test]
    fn perpl_maker_fills_from_the_live_envelope_fill_the_resting_order() {
        let instrument = InstrumentId::from("PERPL.BTCAUSDP");
        let mut engine = algo_mm_engine::MarketDataEngine::from_signal_configs(
            &[],
            vec![instrument.clone()],
            &algo_mm_signals::SignalRegistry::new(),
        )
        .unwrap();
        let placed = MarketDataUpdate::perpl_order_update(
            "PERPL.BTCAUSDP",
            PerplSourceEventType::OrderPlaced,
            OrderBookUpdate::new(
                BookUpdate::new(1_792_783_859_000_000_000, Side::Buy, 81252.6, 0.0, 0.00123),
                "8:42",
                0.00123,
            ),
        );
        let mut partial = perpl_maker_fill(0.0005);
        let mut full = perpl_maker_fill(0.00123);
        if let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Perpl(fill)) =
            &mut full.payload
        {
            fill.order_book_update.book_update.qty_before = 0.00073;
            fill.order_book_update.book_update.qty_after = 0.0;
            fill.order_book_update.order_qty_after = 0.0;
            fill.trade_update.size = 0.00073;
        }
        if let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Perpl(fill)) =
            &mut partial.payload
        {
            fill.remaining_lot = Some(0.00073);
        }
        let resting = |engine: &algo_mm_engine::MarketDataEngine| -> Vec<(String, f64)> {
            engine.feeds[&instrument]
                .buy_book()
                .levels()
                .iter()
                .flat_map(|level| {
                    level.orders.iter().map(|order| {
                        (
                            order.order_id.as_ref().unwrap().to_string(),
                            (order.quantity * 1e5).round() / 1e5,
                        )
                    })
                })
                .collect()
        };
        for (sequence, update) in [(1, placed), (2, partial)] {
            let envelope = perpl_envelope(vec![update], sequence);
            let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
                .unwrap()
                .unwrap();
            for update in parsed.packet.unwrap().into_updates() {
                engine.on_update(update);
            }
        }
        assert_eq!(resting(&engine), [("8:42".to_owned(), 0.00073)]);
        let envelope = perpl_envelope(vec![full], 3);
        let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        for update in parsed.packet.unwrap().into_updates() {
            engine.on_update(update);
        }
        assert!(resting(&engine).is_empty(), "{:?}", resting(&engine));
    }

    #[test]
    fn drake_maker_match_round_trips_through_live_envelope_as_typed_update() {
        let timestamp = 1_784_180_600_000_000_000_u64;
        let timestamp_i64 = i64::try_from(timestamp).unwrap();
        let attrs = BlockchainAttrs::new(88_069_500, 3, 51).with_transaction_hash(
            "0xac960a43b7465026e9f33a95fa7203d05e1fa479fd76d93ee71db721ecefaf0d",
        );
        let order_book_update = OrderBookUpdate::new(
            BookUpdate::new(timestamp, Side::Sell, 4033.0, 0.005, 0.003)
                .with_blockchain_attrs(attrs),
            "44",
            0.003,
        );
        let update = MarketDataUpdate::drake_maker_order_matched(
            "DRAKE.ETHAUSDP",
            DrakeTradeOrderUpdate {
                order_book_update,
                trade_update: TradeUpdate::new(timestamp, Side::Buy, 4033.0, 0.002),
                order_id: 44,
                portfolio: Some("0x0756f14d38e449c86cb653afe9dd0b5a5d28b73b".to_owned()),
                maker_side: Side::Sell,
                taker_side: Side::Buy,
                price_raw: "4033000000000000000000".to_owned(),
                price: 4033.0,
                filled_size_raw: "2000".to_owned(),
                filled_size: 0.002,
                remaining_size_raw: Some("3000".to_owned()),
                remaining_size: Some(0.003),
            },
        );
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new(
                "drake",
                "ETHAUSDP",
                1,
                "session-1",
                timestamp_i64,
                timestamp_i64,
            ),
            live_updates_from_market_data_updates(vec![update]),
        );

        assert_eq!(
            envelope["updates"][0]["type"],
            json!("DrakeMakerOrderMatched")
        );
        let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        let packet = parsed.packet.unwrap();
        assert_eq!(packet.len(), 1);
        let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Drake(update)) =
            &packet.updates()[0].payload
        else {
            panic!("expected typed Drake trade-order update");
        };
        assert_eq!(update.order_id, 44);
        assert_eq!(update.maker_side, Side::Sell);
        assert_eq!(update.taker_side, Side::Buy);
        assert_eq!(update.remaining_size, Some(0.003));
    }
}

#[cfg(test)]
#[path = "live_priority_tests.rs"]
mod priority_tests;
