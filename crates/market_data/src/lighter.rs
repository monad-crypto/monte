use crate::avro_files::{finalize_avro_file, live_segment_end_for, live_segment_start_for};
use crate::background_avro_writer::{BackgroundAvroWriter, BackgroundAvroWriterBackend};
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate,
    new_publisher_session_id,
};
use algo_mm_core::Side;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Schema, Writer, types::Value};
use chrono::{Datelike, TimeZone, Utc};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::{
    collections::HashMap,
    env,
    fs::{self, File, OpenOptions},
    io::BufWriter,
    path::{Path, PathBuf},
};
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Error as WsError, Message},
};

const LIGHTER_DATA_DIR_NAME: &str = "lighter";
const DEFAULT_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream?readonly=true";

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/lighter_market_event.avsc"))
            .context("failed to parse Lighter Avro schema")?,
    ));
    App::from_config(config, schema)?.run().await
}

struct App {
    ws_url: String,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets_by_index: HashMap<i64, MarketRuntime>,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let capture_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = capture_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("lighter-market-data-writer");
        let publisher_session_id = new_publisher_session_id("lighter");
        let markets_by_index = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.market_index,
                    MarketRuntime {
                        config: market.clone(),
                        publisher: publisher.clone(),
                        publisher_session_id: publisher_session_id.clone(),
                        writer: RotatingAvroWriter::new_background(
                            schema,
                            config.avro_codec.codec(),
                            config.data_dir.clone(),
                            market,
                            capture_start_ns,
                            config.segment_duration,
                        )?,
                        sequence_number: 0,
                        book_initialized: false,
                    },
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        if markets_by_index.is_empty() {
            bail!("Lighter config must contain at least one market");
        }
        Ok(Self {
            ws_url: config.ws_url,
            run_seconds: config.run_seconds,
            schema,
            markets_by_index,
            min_event_timestamp_ns,
            publisher,
            publisher_session_id,
        })
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let close_result = self.close_writers();
        result.and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let (mut ws, _) = connect_async(&self.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))?;

        for market_index in self.markets_by_index.keys() {
            ws.send(Message::Text(
                json!({
                    "type": "subscribe",
                    "channel": format!("order_book/{market_index}"),
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to subscribe Lighter order_book/{market_index}"))?;
            ws.send(Message::Text(
                json!({
                    "type": "subscribe",
                    "channel": format!("trade/{market_index}"),
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to subscribe Lighter trade/{market_index}"))?;
        }

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut heartbeat = interval(Duration::from_secs(30));
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut config_refresh = spawn_config_watcher(
            &["LIGHTER_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
            || async { Config::from_env() },
        )?;
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                refresh = recv_refresh(&mut config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(&mut ws, new_config).await?;
                    } else {
                        config_refresh = None;
                    }
                }
                _ = async {
                    if let Some(stop_at) = stop_at {
                        sleep_until(stop_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => break,
                _ = heartbeat.tick() => {
                    ws.send(Message::Ping(Vec::new().into()))
                        .await
                        .context("failed to send Lighter ping")?;
                }
                message = ws.next() => {
                    let Some(message) = message else {
                        bail!("Lighter websocket closed");
                    };
                    match message.context("Lighter websocket error")? {
                        Message::Text(text) => self.handle_text(&text)?,
                        Message::Binary(bytes) => {
                            let text = std::str::from_utf8(&bytes)
                                .context("Lighter websocket binary message is not UTF-8")?;
                            self.handle_text(text)?;
                        }
                        Message::Ping(payload) => {
                            ws.send(Message::Pong(payload)).await.context("failed to send Lighter pong")?;
                        }
                        Message::Close(_) => break,
                        Message::Pong(_) | Message::Frame(_) => {}
                    }
                }
            }
        }

        Ok(())
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.ws_url {
            eprintln!(
                "Lighter websocket URL changed; restart required to apply connection settings"
            );
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| !self.markets_by_index.contains_key(&market.market_index))
            .cloned()
            .collect::<Vec<_>>();
        for market in new_markets {
            self.subscribe_market(ws, &market).await?;
            self.add_market(&new_config, market.clone())?;
            eprintln!(
                "hot-added Lighter market {} index {}",
                market.symbol, market.market_index
            );
        }
        Ok(())
    }

    async fn subscribe_market<S>(&self, ws: &mut S, market: &MarketConfig) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let market_index = market.market_index;
        ws.send(Message::Text(
            json!({
                "type": "subscribe",
                "channel": format!("order_book/{market_index}"),
            })
            .to_string()
            .into(),
        ))
        .await
        .with_context(|| format!("failed to subscribe Lighter order_book/{market_index}"))?;
        ws.send(Message::Text(
            json!({
                "type": "subscribe",
                "channel": format!("trade/{market_index}"),
            })
            .to_string()
            .into(),
        ))
        .await
        .with_context(|| format!("failed to subscribe Lighter trade/{market_index}"))?;
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let capture_start_ns = now_timestamp_ns()?;
        self.markets_by_index.insert(
            market.market_index,
            MarketRuntime {
                config: market.clone(),
                publisher: self.publisher.clone(),
                publisher_session_id: self.publisher_session_id.clone(),
                writer: RotatingAvroWriter::new_background(
                    self.schema,
                    config.avro_codec.codec(),
                    config.data_dir.clone(),
                    &market,
                    capture_start_ns,
                    config.segment_duration,
                )?,
                sequence_number: 0,
                book_initialized: false,
            },
        );
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets_by_index.values_mut() {
            market.writer.close_expired(now_ns)?;
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        for market in self.markets_by_index.values_mut() {
            market.writer.close()?;
        }
        Ok(())
    }

    fn handle_text(&mut self, text: &str) -> Result<()> {
        let message: JsonValue =
            serde_json::from_str(text).with_context(|| format!("bad Lighter message {text}"))?;
        let Some(channel) = message.get("channel").and_then(JsonValue::as_str) else {
            return Ok(());
        };
        if channel.starts_with("order_book:") {
            self.handle_order_book(message)
        } else if channel.starts_with("trade:") {
            self.handle_trades(message)
        } else {
            Ok(())
        }
    }

    fn handle_order_book(&mut self, message: JsonValue) -> Result<()> {
        let message: WsOrderBookMessage = serde_json::from_value(message)
            .context("failed to decode Lighter order_book message")?;
        let market_index = parse_channel_market_index(&message.channel, "order_book")?;
        let received_timestamp_ns = now_timestamp_ns()?;
        let Some(market) = self.markets_by_index.get_mut(&market_index) else {
            return Ok(());
        };
        let timestamp_ns = message
            .order_book
            .last_updated_at
            .or(message.last_updated_at)
            .map(timestamp_us_to_ns)
            .transpose()?
            .or(message.timestamp.map(timestamp_ms_to_ns).transpose()?)
            .unwrap_or(received_timestamp_ns);
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        let source_sequence = message.order_book.nonce;
        let offset = message.order_book.offset.or(message.offset);
        let begin_nonce = message.order_book.begin_nonce;
        let is_snapshot = should_treat_order_book_as_snapshot(
            market.book_initialized,
            message.message_type.as_deref(),
        );
        let payload = if is_snapshot {
            LighterPayload::Snapshot {
                bids: levels_from_ws(message.order_book.bids, "order_book bid")?,
                asks: levels_from_ws(message.order_book.asks, "order_book ask")?,
            }
        } else {
            LighterPayload::L2Update {
                changes: level_changes_from_ws(message.order_book.bids, message.order_book.asks)?,
            }
        };
        market.book_initialized = true;

        market.append_event(LighterEvent {
            timestamp_ns,
            received_timestamp_ns,
            market_type: market.config.market_type,
            symbol: market.config.symbol.clone(),
            market_index,
            source_sequence,
            offset,
            begin_nonce,
            payload,
        })
    }

    fn handle_trades(&mut self, message: JsonValue) -> Result<()> {
        let message: WsTradeMessage =
            serde_json::from_value(message).context("failed to decode Lighter trade message")?;
        let market_index = parse_channel_market_index(&message.channel, "trade")?;
        let received_timestamp_ns = now_timestamp_ns()?;
        let Some(market) = self.markets_by_index.get_mut(&market_index) else {
            return Ok(());
        };
        for trade in message.trades.into_iter().chain(message.liquidation_trades) {
            let timestamp_ns = trade
                .transaction_time
                .map(timestamp_us_to_ns)
                .transpose()?
                .unwrap_or(timestamp_ms_to_ns(trade.timestamp)?);
            if timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            market.append_event(LighterEvent {
                timestamp_ns,
                received_timestamp_ns,
                market_type: market.config.market_type,
                symbol: market.config.symbol.clone(),
                market_index,
                source_sequence: Some(trade.trade_id),
                offset: None,
                begin_nonce: None,
                payload: LighterPayload::Trade {
                    side: side_from_maker_ask(trade.is_maker_ask),
                    price: parse_decimal_f64(&trade.price, "trade price")?,
                    size: parse_decimal_f64(&trade.size, "trade size")?,
                    trade_id: trade
                        .trade_id_str
                        .unwrap_or_else(|| trade.trade_id.to_string()),
                    trade_type: trade.trade_type,
                    tx_hash: trade.tx_hash,
                    is_maker_ask: trade.is_maker_ask,
                },
            })?;
        }
        Ok(())
    }
}

struct MarketRuntime {
    config: MarketConfig,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    writer: BackgroundAvroWriter,
    sequence_number: i64,
    book_initialized: bool,
}

impl MarketRuntime {
    fn append_event(&mut self, event: LighterEvent) -> Result<()> {
        let sequence_number = self.sequence_number;
        self.sequence_number += 1;
        let timestamp_ns = event.timestamp_ns;
        let live_event = event.clone();
        let value = event.to_avro(sequence_number);
        self.writer.append(timestamp_ns, value)?;
        self.publish_live_event(live_event, sequence_number);
        Ok(())
    }

    fn publish_live_event(&self, event: LighterEvent, sequence_number: i64) {
        let meta = LiveEnvelopeMeta::new(
            "LIGHTER",
            event.market_type.instrument_symbol(&event.symbol),
            sequence_number,
            &self.publisher_session_id,
            event.timestamp_ns,
            event.received_timestamp_ns,
        )
        .with_market_type(event.market_type.as_str())
        .with_source_sequence(event.source_sequence);
        let updates = match event.payload {
            LighterPayload::Snapshot { bids, asks } => vec![LiveMarketDataUpdate::BookSnapshot {
                bids: bids
                    .into_iter()
                    .map(|level| LiveBookLevel::new(level.price, level.size))
                    .collect(),
                asks: asks
                    .into_iter()
                    .map(|level| LiveBookLevel::new(level.price, level.size))
                    .collect(),
            }],
            LighterPayload::L2Update { changes } => changes
                .into_iter()
                .map(|change| LiveMarketDataUpdate::BookDelta {
                    side: change.side.into(),
                    price: change.price,
                    qty_before: None,
                    qty_after: change.size,
                    level: None,
                })
                .collect(),
            LighterPayload::Trade {
                side,
                price,
                size,
                trade_id,
                ..
            } => vec![LiveMarketDataUpdate::Trade {
                side: side.into(),
                price,
                quantity: size,
                trade_id: Some(trade_id),
            }],
        };
        self.publisher.publish_envelope(meta, updates);
    }
}

#[derive(Clone)]
struct Config {
    ws_url: String,
    data_dir: PathBuf,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    initial_lookback: Duration,
    avro_codec: AvroCodecChoice,
    markets: Vec<MarketConfig>,
}

impl Config {
    fn from_env() -> Result<Self> {
        let config_file = LighterMarketDataConfigFile::load_from_env()?;
        let ws_url = env_var_any(&["LIGHTER_WS_URL", "WS_URL"])
            .or(config_file.websocket_url.clone())
            .unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let data_dir = market_data_root.join(LIGHTER_DATA_DIR_NAME);
        let run_seconds = env::var("RUN_SECONDS")
            .or_else(|_| env::var("CAPTURE_SECONDS"))
            .ok()
            .map(|value| {
                let secs: u64 = value.parse().context("invalid RUN_SECONDS")?;
                Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
            })
            .transpose()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = env::var("AVRO_CODEC")
            .ok()
            .map(|value| AvroCodecChoice::parse(&value))
            .transpose()?
            .unwrap_or(AvroCodecChoice::Zstandard);
        let initial_lookback = env::var("INITIAL_LOOKBACK_SECONDS")
            .ok()
            .map(|value| {
                let secs: u64 = value.parse().context("invalid INITIAL_LOOKBACK_SECONDS")?;
                Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
            })
            .transpose()?
            .unwrap_or_else(|| Duration::from_secs(5));
        let markets = parse_markets(config_file)?;
        if markets.is_empty() {
            bail!("Lighter config must contain at least one market");
        }
        Ok(Self {
            ws_url,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            markets,
        })
    }
}

#[derive(Clone, Deserialize)]
struct LighterMarketDataConfigFile {
    #[serde(default)]
    websocket_url: Option<String>,
    #[serde(default)]
    markets: Vec<LighterMarketDataConfigMarket>,
}

impl LighterMarketDataConfigFile {
    fn load_from_env() -> Result<Self> {
        let Some(path) =
            env_var_any(&["LIGHTER_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"]).map(PathBuf::from)
        else {
            return Ok(Self {
                websocket_url: None,
                markets: default_markets(),
            });
        };
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
    }
}

#[derive(Clone, Deserialize)]
struct LighterMarketDataConfigMarket {
    #[serde(default)]
    market_type: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
    #[serde(default)]
    market_index: Option<i64>,
}

#[derive(Clone)]
struct MarketConfig {
    market_type: LighterMarketType,
    symbol: String,
    market_index: i64,
}

fn parse_markets(config: LighterMarketDataConfigFile) -> Result<Vec<MarketConfig>> {
    config
        .markets
        .into_iter()
        .map(|market| {
            let market_type = market
                .market_type
                .as_deref()
                .map(LighterMarketType::parse)
                .transpose()?
                .unwrap_or(LighterMarketType::Perp);
            let symbol = normalize_symbol(&market.symbol.unwrap_or_else(|| "MON".to_string()));
            let market_index = market
                .market_index
                .ok_or_else(|| anyhow!("Lighter market {symbol} missing market_index"))?;
            Ok(MarketConfig {
                market_type,
                symbol,
                market_index,
            })
        })
        .collect()
}

fn default_markets() -> Vec<LighterMarketDataConfigMarket> {
    vec![
        LighterMarketDataConfigMarket {
            market_type: Some("perp".to_string()),
            symbol: Some("MON".to_string()),
            market_index: Some(91),
        },
        LighterMarketDataConfigMarket {
            market_type: Some("perp".to_string()),
            symbol: Some("BTC".to_string()),
            market_index: Some(1),
        },
        LighterMarketDataConfigMarket {
            market_type: Some("perp".to_string()),
            symbol: Some("ETH".to_string()),
            market_index: Some(0),
        },
        LighterMarketDataConfigMarket {
            market_type: Some("perp".to_string()),
            symbol: Some("SOL".to_string()),
            market_index: Some(2),
        },
    ]
}

fn parse_segment_duration_env() -> Result<Option<Duration>> {
    env::var("SEGMENT_SECONDS")
        .or_else(|_| env::var("SEGMENT_INTERVAL_SECONDS"))
        .ok()
        .map(|value| {
            let secs: u64 = value.parse().context("invalid SEGMENT_SECONDS")?;
            if secs == 0 {
                bail!("SEGMENT_SECONDS must be greater than zero");
            }
            Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
        })
        .transpose()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum LighterMarketType {
    Perp,
    Spot,
}

impl LighterMarketType {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "perp" | "perps" | "perpetual" | "perpetuals" => Ok(Self::Perp),
            "spot" => Ok(Self::Spot),
            other => bail!("unsupported Lighter market_type {other}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Perp => "perp",
            Self::Spot => "spot",
        }
    }

    fn instrument_symbol(self, symbol: &str) -> String {
        match self {
            Self::Perp => format!("{symbol}USDCP"),
            Self::Spot => symbol.to_string(),
        }
    }
}

#[derive(Clone)]
struct LighterEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    market_type: LighterMarketType,
    symbol: String,
    market_index: i64,
    source_sequence: Option<i64>,
    offset: Option<i64>,
    begin_nonce: Option<i64>,
    payload: LighterPayload,
}

impl LighterEvent {
    fn to_avro(self, sequence_number: i64) -> Value {
        let event_type = match &self.payload {
            LighterPayload::Snapshot { .. } => Value::Enum(1, "Snapshot".to_string()),
            LighterPayload::L2Update { .. } => Value::Enum(2, "L2Update".to_string()),
            LighterPayload::Trade { .. } => Value::Enum(3, "Trade".to_string()),
        };
        let payload = match self.payload {
            LighterPayload::Snapshot { bids, asks } => Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("bids".to_string(), Value::Array(level_values(bids))),
                    ("asks".to_string(), Value::Array(level_values(asks))),
                ])),
            ),
            LighterPayload::L2Update { changes } => Value::Union(
                1,
                Box::new(Value::Record(vec![(
                    "changes".to_string(),
                    Value::Array(level_change_values(changes)),
                )])),
            ),
            LighterPayload::Trade {
                side,
                price,
                size,
                trade_id,
                trade_type,
                tx_hash,
                is_maker_ask,
            } => Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("side".to_string(), side_avro_enum(side)),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
                    ("tradeId".to_string(), Value::String(trade_id)),
                    ("tradeType".to_string(), Value::String(trade_type)),
                    ("txHash".to_string(), Value::String(tx_hash)),
                    ("isMakerAsk".to_string(), Value::Boolean(is_maker_ask)),
                ])),
            ),
        };
        Value::Record(vec![
            ("eventType".to_string(), event_type),
            ("sequenceNumber".to_string(), Value::Long(sequence_number)),
            (
                "sourceSequence".to_string(),
                optional_long_value(self.source_sequence),
            ),
            ("offset".to_string(), optional_long_value(self.offset)),
            (
                "beginNonce".to_string(),
                optional_long_value(self.begin_nonce),
            ),
            ("timestampNs".to_string(), Value::Long(self.timestamp_ns)),
            (
                "receivedTimestampNs".to_string(),
                Value::Long(self.received_timestamp_ns),
            ),
            (
                "marketType".to_string(),
                Value::String(self.market_type.as_str().to_string()),
            ),
            ("symbol".to_string(), Value::String(self.symbol)),
            ("marketIndex".to_string(), Value::Long(self.market_index)),
            ("payload".to_string(), payload),
        ])
    }
}

#[derive(Clone)]
enum LighterPayload {
    Snapshot {
        bids: Vec<LighterLevel>,
        asks: Vec<LighterLevel>,
    },
    L2Update {
        changes: Vec<LighterLevelChange>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
        trade_id: String,
        trade_type: String,
        tx_hash: String,
        is_maker_ask: bool,
    },
}

#[derive(Clone, Debug)]
struct LighterLevel {
    price: f64,
    size: f64,
}

#[derive(Clone, Debug)]
struct LighterLevelChange {
    side: Side,
    price: f64,
    size: f64,
}

#[derive(Deserialize)]
struct WsOrderBookMessage {
    channel: String,
    #[serde(default)]
    last_updated_at: Option<i64>,
    #[serde(default)]
    offset: Option<i64>,
    order_book: WsOrderBook,
    #[serde(default)]
    timestamp: Option<i64>,
    #[serde(rename = "type", default)]
    message_type: Option<String>,
}

#[derive(Deserialize)]
struct WsOrderBook {
    #[serde(default)]
    asks: Vec<WsLevel>,
    #[serde(default)]
    bids: Vec<WsLevel>,
    #[serde(default)]
    offset: Option<i64>,
    #[serde(default)]
    nonce: Option<i64>,
    #[serde(default)]
    begin_nonce: Option<i64>,
    #[serde(default)]
    last_updated_at: Option<i64>,
}

#[derive(Deserialize)]
struct WsLevel {
    price: String,
    size: String,
}

#[derive(Deserialize)]
struct WsTradeMessage {
    channel: String,
    #[serde(default)]
    trades: Vec<WsTrade>,
    #[serde(default)]
    liquidation_trades: Vec<WsTrade>,
}

#[derive(Deserialize)]
struct WsTrade {
    trade_id: i64,
    #[serde(default)]
    trade_id_str: Option<String>,
    tx_hash: String,
    #[serde(rename = "type")]
    trade_type: String,
    size: String,
    price: String,
    is_maker_ask: bool,
    timestamp: i64,
    #[serde(default)]
    transaction_time: Option<i64>,
}

struct RotatingAvroWriter {
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: MarketConfig,
    capture_start_ns: i64,
    segment_duration_ns: Option<i64>,
    current: Option<OpenAvroFile>,
}

struct OpenAvroFile {
    segment_start_ns: i64,
    segment_end_ns: i64,
    path: PathBuf,
    writer: Writer<'static, BufWriter<File>>,
}

impl RotatingAvroWriter {
    fn new(
        schema: &'static Schema,
        codec: Codec,
        data_dir: PathBuf,
        market: &MarketConfig,
        capture_start_ns: i64,
        segment_duration: Option<Duration>,
    ) -> Self {
        let segment_duration_ns =
            segment_duration.map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64);
        Self {
            schema,
            codec,
            data_dir,
            market: market.clone(),
            capture_start_ns,
            segment_duration_ns,
            current: None,
        }
    }

    fn new_background(
        schema: &'static Schema,
        codec: Codec,
        data_dir: PathBuf,
        market: &MarketConfig,
        capture_start_ns: i64,
        segment_duration: Option<Duration>,
    ) -> Result<BackgroundAvroWriter> {
        BackgroundAvroWriter::spawn(
            "Lighter Avro writer",
            "lighter-avro-writer",
            Self::new(
                schema,
                codec,
                data_dir,
                market,
                capture_start_ns,
                segment_duration,
            ),
        )
    }

    fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()> {
        let segment_start_ns = self.segment_start_for(timestamp_ns);
        self.ensure_open(segment_start_ns)?;
        self.current
            .as_mut()
            .expect("writer opened")
            .writer
            .append(value)
            .context("failed to append Lighter Avro row")?;
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        self.close_current()
    }

    fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        if self
            .current
            .as_ref()
            .map(|current| now_ns >= current.segment_end_ns)
            .unwrap_or(false)
        {
            self.close_current()?;
        }
        Ok(())
    }

    fn ensure_open(&mut self, segment_start_ns: i64) -> Result<()> {
        if self
            .current
            .as_ref()
            .map(|current| current.segment_start_ns == segment_start_ns)
            .unwrap_or(false)
        {
            return Ok(());
        }
        self.close_current()?;
        self.current = Some(self.open_file(segment_start_ns)?);
        Ok(())
    }

    fn close_current(&mut self) -> Result<()> {
        let Some(mut current) = self.current.take() else {
            return Ok(());
        };
        current
            .writer
            .flush()
            .context("failed to flush Lighter Avro writer")?;
        drop(current.writer);
        finalize_avro_file(&current.path, current.segment_start_ns, &["timestampNs"])?;
        Ok(())
    }

    fn open_file(&self, segment_start_ns: i64) -> Result<OpenAvroFile> {
        let segment_end_ns = live_segment_end_for(segment_start_ns, self.segment_duration_ns);
        let path = self.file_path(segment_start_ns);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
            .with_context(|| format!("failed to create {}", path.display()))?;
        let mut writer = Writer::builder()
            .schema(self.schema)
            .writer(BufWriter::new(file))
            .codec(self.codec)
            .marker(rand::random())
            .build();
        writer
            .add_user_metadata("dataset_kind".to_string(), "events")
            .context("failed to add Lighter Avro metadata dataset_kind")?;
        writer
            .add_user_metadata("exchange".to_string(), "lighter")
            .context("failed to add Lighter Avro metadata exchange")?;
        writer
            .add_user_metadata("market_type".to_string(), self.market.market_type.as_str())
            .context("failed to add Lighter Avro metadata market_type")?;
        writer
            .add_user_metadata("symbol".to_string(), self.market.symbol.clone())
            .context("failed to add Lighter Avro metadata symbol")?;
        writer
            .add_user_metadata(
                "market_index".to_string(),
                self.market.market_index.to_string(),
            )
            .context("failed to add Lighter Avro metadata market_index")?;
        writer
            .add_user_metadata(
                "instrument".to_string(),
                format!(
                    "LIGHTER.{}",
                    self.market
                        .market_type
                        .instrument_symbol(&self.market.symbol)
                ),
            )
            .context("failed to add Lighter Avro metadata instrument")?;
        writer
            .add_user_metadata("schema_version".to_string(), "v1")
            .context("failed to add Lighter Avro metadata schema_version")?;
        writer
            .add_user_metadata("window_start_ns".to_string(), segment_start_ns.to_string())
            .context("failed to add Lighter Avro metadata window_start_ns")?;
        writer
            .add_user_metadata("window_end_ns".to_string(), segment_end_ns.to_string())
            .context("failed to add Lighter Avro metadata window_end_ns")?;
        Ok(OpenAvroFile {
            segment_start_ns,
            segment_end_ns,
            path,
            writer,
        })
    }

    fn file_path(&self, segment_start_ns: i64) -> PathBuf {
        market_window_dir(
            &self
                .data_dir
                .join(self.market.market_type.as_str())
                .join("events"),
            &self.market.symbol,
            segment_start_ns,
        )
        .join(format!("{segment_start_ns}.avro"))
    }

    fn segment_start_for(&self, timestamp_ns: i64) -> i64 {
        if let Some(current) = &self.current
            && timestamp_ns < current.segment_end_ns
        {
            return current.segment_start_ns;
        }
        live_segment_start_for(
            timestamp_ns,
            self.capture_start_ns,
            self.segment_duration_ns,
        )
    }
}

impl BackgroundAvroWriterBackend for RotatingAvroWriter {
    fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()> {
        RotatingAvroWriter::append(self, timestamp_ns, value)
    }

    fn close(&mut self) -> Result<()> {
        RotatingAvroWriter::close(self)
    }

    fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        RotatingAvroWriter::close_expired(self, now_ns)
    }
}

#[derive(Clone, Copy)]
enum AvroCodecChoice {
    Null,
    Deflate,
    Zstandard,
}

impl AvroCodecChoice {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "null" => Ok(Self::Null),
            "deflate" => Ok(Self::Deflate),
            "zstandard" | "zstd" => Ok(Self::Zstandard),
            other => bail!("unsupported AVRO_CODEC {other}"),
        }
    }

    fn codec(self) -> Codec {
        match self {
            Self::Null => Codec::Null,
            Self::Deflate => Codec::Deflate,
            Self::Zstandard => Codec::Zstandard(Default::default()),
        }
    }
}

fn levels_from_ws(values: Vec<WsLevel>, field: &str) -> Result<Vec<LighterLevel>> {
    values
        .into_iter()
        .map(|level| {
            Ok(LighterLevel {
                price: parse_decimal_f64(&level.price, field)?,
                size: parse_decimal_f64(&level.size, field)?,
            })
        })
        .collect()
}

fn level_changes_from_ws(
    bids: Vec<WsLevel>,
    asks: Vec<WsLevel>,
) -> Result<Vec<LighterLevelChange>> {
    let mut changes = Vec::with_capacity(bids.len() + asks.len());
    for level in bids {
        changes.push(LighterLevelChange {
            side: Side::Buy,
            price: parse_decimal_f64(&level.price, "order_book bid price")?,
            size: parse_decimal_f64(&level.size, "order_book bid size")?,
        });
    }
    for level in asks {
        changes.push(LighterLevelChange {
            side: Side::Sell,
            price: parse_decimal_f64(&level.price, "order_book ask price")?,
            size: parse_decimal_f64(&level.size, "order_book ask size")?,
        });
    }
    Ok(changes)
}

fn level_values(levels: Vec<LighterLevel>) -> Vec<Value> {
    levels
        .into_iter()
        .map(|level| {
            Value::Record(vec![
                ("price".to_string(), Value::Double(level.price)),
                ("size".to_string(), Value::Double(level.size)),
            ])
        })
        .collect()
}

fn level_change_values(changes: Vec<LighterLevelChange>) -> Vec<Value> {
    changes
        .into_iter()
        .map(|change| {
            Value::Record(vec![
                ("side".to_string(), side_avro_enum(change.side)),
                ("price".to_string(), Value::Double(change.price)),
                ("size".to_string(), Value::Double(change.size)),
            ])
        })
        .collect()
}

fn optional_long_value(value: Option<i64>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(Value::Long(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn side_avro_enum(side: Side) -> Value {
    match side {
        Side::Buy => Value::Enum(1, "Buy".to_string()),
        Side::Sell => Value::Enum(2, "Sell".to_string()),
    }
}

fn side_from_maker_ask(is_maker_ask: bool) -> Side {
    if is_maker_ask { Side::Buy } else { Side::Sell }
}

fn should_treat_order_book_as_snapshot(book_initialized: bool, message_type: Option<&str>) -> bool {
    !book_initialized || message_type != Some("update/order_book")
}

fn parse_channel_market_index(channel: &str, prefix: &str) -> Result<i64> {
    let expected_prefix = format!("{prefix}:");
    let value = channel.strip_prefix(&expected_prefix).ok_or_else(|| {
        anyhow!("Lighter channel {channel} does not start with {expected_prefix}")
    })?;
    value
        .parse::<i64>()
        .with_context(|| format!("invalid Lighter channel market index: {channel}"))
}

fn parse_decimal_f64(value: &str, field: &str) -> Result<f64> {
    let parsed = value
        .parse::<f64>()
        .with_context(|| format!("invalid Lighter {field}: {value}"))?;
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        bail!("invalid non-finite Lighter {field}: {value}");
    }
}

fn timestamp_ms_to_ns(value: i64) -> Result<i64> {
    value
        .checked_mul(1_000_000)
        .ok_or_else(|| anyhow!("Lighter millisecond timestamp overflows nanoseconds: {value}"))
}

fn timestamp_us_to_ns(value: i64) -> Result<i64> {
    value
        .checked_mul(1_000)
        .ok_or_else(|| anyhow!("Lighter microsecond timestamp overflows nanoseconds: {value}"))
}

fn now_timestamp_ns() -> Result<i64> {
    Utc::now()
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("current timestamp out of range"))
}

fn market_window_dir(base_dir: &Path, symbol: &str, timestamp_ns: i64) -> PathBuf {
    let dt = Utc.timestamp_nanos(timestamp_ns);
    base_dir
        .join(symbol)
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
}

fn normalize_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

fn env_var_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| env::var(key).ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_order_book_message_is_snapshot_even_when_labeled_update() {
        assert!(should_treat_order_book_as_snapshot(
            false,
            Some("update/order_book")
        ));
    }

    #[test]
    fn initialized_order_book_update_is_delta() {
        assert!(!should_treat_order_book_as_snapshot(
            true,
            Some("update/order_book")
        ));
    }

    #[test]
    fn non_update_order_book_message_is_snapshot() {
        assert!(should_treat_order_book_as_snapshot(
            true,
            Some("subscribed/order_book")
        ));
        assert!(should_treat_order_book_as_snapshot(true, None));
    }
}
