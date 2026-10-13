use crate::avro_files::{finalize_avro_file, live_segment_end_for, live_segment_start_for};
use crate::background_avro_writer::{BackgroundAvroWriter, BackgroundAvroWriterBackend};
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate, LiveSide,
    new_publisher_session_id,
};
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
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Error as WsError, Message},
};

const HYPERLIQUID_DATA_DIR_NAME: &str = "hyperliquid";
const DEFAULT_WS_URL: &str = "wss://api.hyperliquid.xyz/ws";

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/hyperliquid_market_event.avsc"))
            .context("failed to parse Hyperliquid Avro schema")?,
    ));
    App::new(config, schema)?.run().await
}

struct App {
    config: Config,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl App {
    fn new(config: Config, schema: &'static Schema) -> Result<Self> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let capture_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = capture_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("hyperliquid-market-data-writer");
        let publisher_session_id = new_publisher_session_id("hyperliquid");
        let markets = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.coin.clone(),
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
                    },
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        Ok(Self {
            config,
            schema,
            markets,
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
        let (mut ws, _) = connect_async(&self.config.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.config.ws_url))?;

        for market in self.markets.values() {
            for channel in ["l2Book", "bbo", "trades"] {
                ws.send(Message::Text(
                    json!({
                        "method": "subscribe",
                        "subscription": {
                            "type": channel,
                            "coin": market.config.coin,
                        }
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .with_context(|| format!("failed to subscribe {channel} {}", market.config.coin))?;
            }
        }

        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut rotate_tick = tokio::time::interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut config_refresh = spawn_config_watcher(
            &["HYPERLIQUID_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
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
                message = ws.next() => {
                    let Some(message) = message else {
                        bail!("Hyperliquid websocket closed");
                    };
                    match message.context("Hyperliquid websocket error")? {
                        Message::Text(text) => self.handle_text(&text)?,
                        Message::Binary(bytes) => {
                            let text = std::str::from_utf8(&bytes)
                                .context("Hyperliquid websocket binary message is not UTF-8")?;
                            self.handle_text(text)?;
                        }
                        Message::Ping(payload) => {
                            ws.send(Message::Pong(payload)).await.context("failed to send pong")?;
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
        if new_config.ws_url != self.config.ws_url {
            eprintln!(
                "Hyperliquid websocket URL changed; restart required to apply connection settings"
            );
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| !self.markets.contains_key(&market.coin))
            .cloned()
            .collect::<Vec<_>>();
        for market in new_markets {
            self.subscribe_market(ws, &market).await?;
            self.add_market(&new_config, market.clone())?;
            eprintln!("hot-added Hyperliquid market {}", market.coin);
        }
        self.config = new_config;
        Ok(())
    }

    async fn subscribe_market<S>(&self, ws: &mut S, market: &MarketConfig) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        for channel in ["l2Book", "bbo", "trades"] {
            ws.send(Message::Text(
                json!({
                    "method": "subscribe",
                    "subscription": {
                        "type": channel,
                        "coin": market.coin,
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to subscribe {channel} {}", market.coin))?;
        }
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let capture_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.coin.clone(),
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
            },
        );
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close_expired(now_ns)?;
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close()?;
        }
        Ok(())
    }

    fn handle_text(&mut self, text: &str) -> Result<()> {
        let envelope: WsEnvelope = serde_json::from_str(text)
            .with_context(|| format!("bad Hyperliquid message {text}"))?;
        match envelope.channel.as_str() {
            "subscriptionResponse" => Ok(()),
            "l2Book" => self.handle_l2_book(envelope.data),
            "bbo" => self.handle_bbo(envelope.data),
            "trades" => self.handle_trades(envelope.data),
            _ => Ok(()),
        }
    }

    fn handle_l2_book(&mut self, data: JsonValue) -> Result<()> {
        let data: WsL2Book =
            serde_json::from_value(data).context("failed to decode Hyperliquid l2Book")?;
        let received_timestamp_ns = now_timestamp_ns()?;
        let Some(market) = self.markets.get_mut(&normalize_coin(&data.coin)) else {
            return Ok(());
        };
        let timestamp_ns = timestamp_ms_to_ns(data.time)?;
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        let event = HyperliquidEvent {
            timestamp_ns,
            received_timestamp_ns,
            payload: HyperliquidPayload::L2Book {
                bids: data
                    .levels
                    .first()
                    .ok_or_else(|| anyhow!("l2Book missing bid levels"))?
                    .iter()
                    .map(HyperliquidLevel::from_ws)
                    .collect::<Result<Vec<_>>>()?,
                asks: data
                    .levels
                    .get(1)
                    .ok_or_else(|| anyhow!("l2Book missing ask levels"))?
                    .iter()
                    .map(HyperliquidLevel::from_ws)
                    .collect::<Result<Vec<_>>>()?,
            },
        };
        market.append_event(event)
    }

    fn handle_bbo(&mut self, data: JsonValue) -> Result<()> {
        let data: WsBbo =
            serde_json::from_value(data).context("failed to decode Hyperliquid bbo")?;
        let received_timestamp_ns = now_timestamp_ns()?;
        let Some(market) = self.markets.get_mut(&normalize_coin(&data.coin)) else {
            return Ok(());
        };
        let timestamp_ns = timestamp_ms_to_ns(data.time)?;
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        let event = HyperliquidEvent {
            timestamp_ns,
            received_timestamp_ns,
            payload: HyperliquidPayload::Bbo {
                bid: data
                    .bbo
                    .first()
                    .cloned()
                    .flatten()
                    .map(|level| HyperliquidLevel::from_ws(&level))
                    .transpose()?,
                ask: data
                    .bbo
                    .get(1)
                    .cloned()
                    .flatten()
                    .map(|level| HyperliquidLevel::from_ws(&level))
                    .transpose()?,
            },
        };
        market.append_event(event)
    }

    fn handle_trades(&mut self, data: JsonValue) -> Result<()> {
        let trades: Vec<WsTrade> =
            serde_json::from_value(data).context("failed to decode Hyperliquid trades")?;
        let received_timestamp_ns = now_timestamp_ns()?;
        for trade in trades {
            let Some(market) = self.markets.get_mut(&normalize_coin(&trade.coin)) else {
                continue;
            };
            let timestamp_ns = timestamp_ms_to_ns(trade.time)?;
            if timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            let event = HyperliquidEvent {
                timestamp_ns,
                received_timestamp_ns,
                payload: HyperliquidPayload::Trade {
                    side: Side::from_hyperliquid_code(&trade.side)?,
                    price: parse_decimal_f64(&trade.price, "trade px")?,
                    size: parse_decimal_f64(&trade.size, "trade sz")?,
                    hash: trade.hash,
                    trade_id: json_scalar_to_string(&trade.trade_id),
                    users: trade.users,
                },
            };
            market.append_event(event)?;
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
}

impl MarketRuntime {
    fn append_event(&mut self, event: HyperliquidEvent) -> Result<()> {
        let sequence_number = self.sequence_number;
        self.sequence_number += 1;
        let timestamp_ns = event.timestamp_ns;
        let live_event = event.clone();
        let value = event.to_avro(sequence_number);
        self.writer.append(timestamp_ns, value)?;
        self.publish_live_event(live_event, sequence_number);
        Ok(())
    }

    fn publish_live_event(&self, event: HyperliquidEvent, sequence_number: i64) {
        let meta = LiveEnvelopeMeta::new(
            "HYPERLIQUID",
            self.config.symbol.clone(),
            sequence_number,
            &self.publisher_session_id,
            event.timestamp_ns,
            event.received_timestamp_ns,
        )
        .with_market_type("perp");
        let updates = match event.payload {
            HyperliquidPayload::L2Book { bids, asks } => vec![LiveMarketDataUpdate::BookSnapshot {
                bids: bids
                    .into_iter()
                    .map(|level| LiveBookLevel::new(level.price, level.size))
                    .collect(),
                asks: asks
                    .into_iter()
                    .map(|level| LiveBookLevel::new(level.price, level.size))
                    .collect(),
            }],
            HyperliquidPayload::Bbo { .. } => vec![LiveMarketDataUpdate::Status {
                message: "bbo".to_string(),
            }],
            HyperliquidPayload::Trade {
                side,
                price,
                size,
                trade_id,
                ..
            } => vec![LiveMarketDataUpdate::Trade {
                side: side.live_side(),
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
        let config_file = HyperliquidMarketDataConfigFile::load_from_env()?;
        let ws_url = env_var_any(&["HYPERLIQUID_WS_URL", "WS_URL"])
            .or(config_file.websocket_url.clone())
            .unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let data_dir = market_data_root.join(HYPERLIQUID_DATA_DIR_NAME);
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
            bail!("Hyperliquid config must contain at least one market");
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
struct HyperliquidMarketDataConfigFile {
    #[serde(default)]
    websocket_url: Option<String>,
    #[serde(default)]
    markets: Vec<HyperliquidMarketDataConfigMarket>,
}

impl HyperliquidMarketDataConfigFile {
    fn load_from_env() -> Result<Self> {
        let Some(path) = env_var_any(&["HYPERLIQUID_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"])
            .map(PathBuf::from)
        else {
            return Ok(Self {
                websocket_url: None,
                markets: vec![
                    HyperliquidMarketDataConfigMarket {
                        coin: Some("MON".to_string()),
                        symbol: Some("MONUSDCP".to_string()),
                    },
                    HyperliquidMarketDataConfigMarket {
                        coin: Some("BTC".to_string()),
                        symbol: Some("BTCUSDCP".to_string()),
                    },
                    HyperliquidMarketDataConfigMarket {
                        coin: Some("ETH".to_string()),
                        symbol: Some("ETHUSDCP".to_string()),
                    },
                    HyperliquidMarketDataConfigMarket {
                        coin: Some("SOL".to_string()),
                        symbol: Some("SOLUSDCP".to_string()),
                    },
                    HyperliquidMarketDataConfigMarket {
                        coin: Some("@107".to_string()),
                        symbol: Some("HYPEUSDC".to_string()),
                    },
                    HyperliquidMarketDataConfigMarket {
                        coin: Some("HYPE".to_string()),
                        symbol: Some("HYPEUSDCP".to_string()),
                    },
                ],
            });
        };
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
    }
}

#[derive(Clone, Deserialize)]
struct HyperliquidMarketDataConfigMarket {
    coin: Option<String>,
    symbol: Option<String>,
}

#[derive(Clone)]
struct MarketConfig {
    coin: String,
    symbol: String,
}

fn parse_markets(config: HyperliquidMarketDataConfigFile) -> Result<Vec<MarketConfig>> {
    Ok(config
        .markets
        .into_iter()
        .filter_map(|market| {
            let coin = market.coin?;
            let symbol = market.symbol.unwrap_or_else(|| coin.clone());
            Some(MarketConfig {
                coin: normalize_coin(&coin),
                symbol: normalize_symbol(&symbol),
            })
        })
        .collect())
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

#[derive(Clone)]
struct HyperliquidEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    payload: HyperliquidPayload,
}

impl HyperliquidEvent {
    fn to_avro(self, sequence_number: i64) -> Value {
        let event_type = match &self.payload {
            HyperliquidPayload::L2Book { .. } => Value::Enum(1, "L2Book".to_string()),
            HyperliquidPayload::Bbo { .. } => Value::Enum(2, "Bbo".to_string()),
            HyperliquidPayload::Trade { .. } => Value::Enum(3, "Trade".to_string()),
        };
        let payload = match self.payload {
            HyperliquidPayload::L2Book { bids, asks } => Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("bids".to_string(), Value::Array(level_values(bids))),
                    ("asks".to_string(), Value::Array(level_values(asks))),
                ])),
            ),
            HyperliquidPayload::Bbo { bid, ask } => Value::Union(
                1,
                Box::new(Value::Record(vec![
                    ("bid".to_string(), optional_level_value(bid)),
                    ("ask".to_string(), optional_level_value(ask)),
                ])),
            ),
            HyperliquidPayload::Trade {
                side,
                price,
                size,
                hash,
                trade_id,
                users,
            } => Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("side".to_string(), side.avro_enum()),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
                    ("hash".to_string(), Value::String(hash)),
                    ("tradeId".to_string(), Value::String(trade_id)),
                    (
                        "users".to_string(),
                        Value::Array(users.into_iter().map(Value::String).collect()),
                    ),
                ])),
            ),
        };
        Value::Record(vec![
            ("eventType".to_string(), event_type),
            ("sequenceNumber".to_string(), Value::Long(sequence_number)),
            ("timestampNs".to_string(), Value::Long(self.timestamp_ns)),
            (
                "receivedTimestampNs".to_string(),
                Value::Long(self.received_timestamp_ns),
            ),
            ("payload".to_string(), payload),
        ])
    }
}

#[derive(Clone)]
enum HyperliquidPayload {
    L2Book {
        bids: Vec<HyperliquidLevel>,
        asks: Vec<HyperliquidLevel>,
    },
    Bbo {
        bid: Option<HyperliquidLevel>,
        ask: Option<HyperliquidLevel>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
        hash: String,
        trade_id: String,
        users: Vec<String>,
    },
}

#[derive(Clone, Debug)]
struct HyperliquidLevel {
    price: f64,
    size: f64,
    num_orders: i64,
}

impl HyperliquidLevel {
    fn from_ws(value: &WsLevel) -> Result<Self> {
        Ok(Self {
            price: parse_decimal_f64(&value.price, "level px")?,
            size: parse_decimal_f64(&value.size, "level sz")?,
            num_orders: value.num_orders,
        })
    }
}

#[derive(Clone, Copy)]
enum Side {
    Buy,
    Sell,
}

impl Side {
    fn from_hyperliquid_code(value: &str) -> Result<Self> {
        match value {
            "B" | "Buy" => Ok(Self::Buy),
            "A" | "Sell" => Ok(Self::Sell),
            other => bail!("unsupported Hyperliquid trade side {other}"),
        }
    }

    fn avro_enum(self) -> Value {
        match self {
            Self::Buy => Value::Enum(1, "Buy".to_string()),
            Self::Sell => Value::Enum(2, "Sell".to_string()),
        }
    }

    fn live_side(self) -> LiveSide {
        match self {
            Self::Buy => LiveSide::Buy,
            Self::Sell => LiveSide::Sell,
        }
    }
}

#[derive(Deserialize)]
struct WsEnvelope {
    channel: String,
    #[serde(default)]
    data: JsonValue,
}

#[derive(Deserialize)]
struct WsL2Book {
    coin: String,
    time: i64,
    levels: Vec<Vec<WsLevel>>,
}

#[derive(Clone, Deserialize)]
struct WsBbo {
    coin: String,
    time: i64,
    bbo: Vec<Option<WsLevel>>,
}

#[derive(Clone, Deserialize)]
struct WsLevel {
    #[serde(rename = "px")]
    price: String,
    #[serde(rename = "sz")]
    size: String,
    #[serde(rename = "n")]
    num_orders: i64,
}

#[derive(Deserialize)]
struct WsTrade {
    coin: String,
    side: String,
    #[serde(rename = "px")]
    price: String,
    #[serde(rename = "sz")]
    size: String,
    time: i64,
    hash: String,
    #[serde(rename = "tid")]
    trade_id: JsonValue,
    #[serde(default)]
    users: Vec<String>,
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
            "Hyperliquid Avro writer",
            "hyperliquid-avro-writer",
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
            .context("failed to append Hyperliquid Avro row")?;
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
            .context("failed to flush Hyperliquid Avro writer")?;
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
            .context("failed to add Hyperliquid Avro metadata dataset_kind")?;
        writer
            .add_user_metadata("exchange".to_string(), "hyperliquid")
            .context("failed to add Hyperliquid Avro metadata exchange")?;
        writer
            .add_user_metadata("coin".to_string(), self.market.coin.clone())
            .context("failed to add Hyperliquid Avro metadata coin")?;
        writer
            .add_user_metadata("market_symbol".to_string(), self.market.symbol.clone())
            .context("failed to add Hyperliquid Avro metadata market_symbol")?;
        writer
            .add_user_metadata("schema_version".to_string(), "v1")
            .context("failed to add Hyperliquid Avro metadata schema_version")?;
        writer
            .add_user_metadata("window_start_ns".to_string(), segment_start_ns.to_string())
            .context("failed to add Hyperliquid Avro metadata window_start_ns")?;
        writer
            .add_user_metadata("window_end_ns".to_string(), segment_end_ns.to_string())
            .context("failed to add Hyperliquid Avro metadata window_end_ns")?;
        Ok(OpenAvroFile {
            segment_start_ns,
            segment_end_ns,
            path,
            writer,
        })
    }

    fn file_path(&self, segment_start_ns: i64) -> PathBuf {
        market_window_dir(
            &self.data_dir.join("events"),
            &self.market.coin,
            segment_start_ns,
        )
        .join(format!("{segment_start_ns}.avro"))
    }

    fn segment_start_for(&self, timestamp_ns: i64) -> i64 {
        if let Some(current) = &self.current {
            if timestamp_ns < current.segment_end_ns {
                return current.segment_start_ns;
            }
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

fn level_values(levels: Vec<HyperliquidLevel>) -> Vec<Value> {
    levels
        .into_iter()
        .map(|level| {
            Value::Record(vec![
                ("price".to_string(), Value::Double(level.price)),
                ("size".to_string(), Value::Double(level.size)),
                ("numOrders".to_string(), Value::Long(level.num_orders)),
            ])
        })
        .collect()
}

fn optional_level_value(level: Option<HyperliquidLevel>) -> Value {
    match level {
        Some(level) => Value::Union(
            1,
            Box::new(Value::Record(vec![
                ("price".to_string(), Value::Double(level.price)),
                ("size".to_string(), Value::Double(level.size)),
                ("numOrders".to_string(), Value::Long(level.num_orders)),
            ])),
        ),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn parse_decimal_f64(value: &str, field: &str) -> Result<f64> {
    let parsed = value
        .parse::<f64>()
        .with_context(|| format!("invalid Hyperliquid {field}: {value}"))?;
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        bail!("invalid non-finite Hyperliquid {field}: {value}");
    }
}

fn timestamp_ms_to_ns(value: i64) -> Result<i64> {
    value
        .checked_mul(1_000_000)
        .ok_or_else(|| anyhow!("Hyperliquid timestamp overflows nanoseconds: {value}"))
}

fn json_scalar_to_string(value: &JsonValue) -> String {
    match value {
        JsonValue::String(value) => value.clone(),
        JsonValue::Number(value) => value.to_string(),
        JsonValue::Bool(value) => value.to_string(),
        JsonValue::Null | JsonValue::Array(_) | JsonValue::Object(_) => value.to_string(),
    }
}

fn now_timestamp_ns() -> Result<i64> {
    Utc::now()
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("current timestamp out of range"))
}

fn market_window_dir(base_dir: &Path, coin: &str, timestamp_ns: i64) -> PathBuf {
    let dt = Utc.timestamp_nanos(timestamp_ns);
    base_dir
        .join(coin)
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
}

/// Normalise a Hyperliquid coin string.
///
/// For builder-deployed perp (BDP) markets the coin is `"<dex>:<asset>"`. The
/// dex namespace is case-sensitive on Hyperliquid (`xyz` ≠ `XYZ`) so we must
/// preserve it verbatim; only the asset portion gets uppercased.
fn normalize_coin(value: &str) -> String {
    let trimmed = value.trim();
    match trimmed.split_once(':') {
        Some((dex, asset)) => format!("{dex}:{}", asset.to_ascii_uppercase()),
        None => trimmed.to_ascii_uppercase(),
    }
}

fn normalize_symbol(value: &str) -> String {
    value.replace('/', "").to_ascii_uppercase()
}

fn env_var_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| env::var(key).ok())
}
