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
use futures_util::{Sink, SinkExt, StreamExt, future::try_join_all};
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

const OKX_DATA_DIR_NAME: &str = "okx";
const DEFAULT_WS_URL: &str = "wss://ws.okx.com:8443/ws/v5/public";
const DEFAULT_BOOK_CHANNEL: &str = "books";

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/okx_market_event.avsc"))
            .context("failed to parse OKX Avro schema")?,
    ));
    let apps = CategoryApp::from_config(config, schema)?;
    try_join_all(apps.into_iter().map(CategoryApp::run)).await?;
    Ok(())
}

struct CategoryApp {
    category: OkxCategory,
    ws_url: String,
    book_channel: String,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl CategoryApp {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let capture_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = capture_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("okx-market-data-writer");
        let publisher_session_id = new_publisher_session_id("okx");
        let mut apps = Vec::new();
        for category in [OkxCategory::Spot, OkxCategory::Swap] {
            let markets = config
                .markets
                .iter()
                .filter(|market| market.category == category)
                .map(|market| {
                    Ok((
                        market.inst_id.clone(),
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
            if markets.is_empty() {
                continue;
            }
            apps.push(Self {
                category,
                ws_url: config.ws_url.clone(),
                book_channel: config.book_channel.clone(),
                run_seconds: config.run_seconds,
                schema,
                markets,
                min_event_timestamp_ns,
                publisher: publisher.clone(),
                publisher_session_id: publisher_session_id.clone(),
            });
        }
        if apps.is_empty() {
            bail!("OKX config must contain at least one spot or swap market");
        }
        Ok(apps)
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

        let args = self
            .markets
            .values()
            .flat_map(|market| {
                [
                    json!({"channel": self.book_channel, "instId": market.config.inst_id}),
                    json!({"channel": "trades", "instId": market.config.inst_id}),
                ]
            })
            .collect::<Vec<_>>();
        ws.send(Message::Text(
            json!({
                "op": "subscribe",
                "args": args,
            })
            .to_string()
            .into(),
        ))
        .await
        .with_context(|| format!("failed to subscribe OKX {}", self.category.as_str()))?;

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut heartbeat = interval(Duration::from_secs(20));
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut config_refresh = spawn_config_watcher(
            &["OKX_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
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
                    ws.send(Message::Text("ping".to_string().into()))
                        .await
                        .context("failed to send OKX ping")?;
                }
                message = ws.next() => {
                    let Some(message) = message else {
                        bail!("OKX websocket closed for {}", self.category.as_str());
                    };
                    match message.context("OKX websocket error")? {
                        Message::Text(text) => self.handle_text(&text)?,
                        Message::Binary(bytes) => {
                            let text = std::str::from_utf8(&bytes)
                                .context("OKX websocket binary message is not UTF-8")?;
                            self.handle_text(text)?;
                        }
                        Message::Ping(payload) => {
                            ws.send(Message::Pong(payload)).await.context("failed to send OKX pong")?;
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
            eprintln!("OKX websocket URL changed; restart required to apply connection settings");
            return Ok(());
        }
        if new_config.book_channel != self.book_channel {
            eprintln!("OKX book channel changed; restart required to apply subscription settings");
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| {
                market.category == self.category && !self.markets.contains_key(&market.inst_id)
            })
            .cloned()
            .collect::<Vec<_>>();
        for market in new_markets {
            self.subscribe_market(ws, &market).await?;
            self.add_market(&new_config, market.clone())?;
            eprintln!(
                "hot-added OKX {} market {}",
                self.category.as_str(),
                market.inst_id
            );
        }
        Ok(())
    }

    async fn subscribe_market<S>(&self, ws: &mut S, market: &MarketConfig) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        ws.send(Message::Text(
            json!({
                "op": "subscribe",
                "args": [
                    {"channel": self.book_channel, "instId": market.inst_id},
                    {"channel": "trades", "instId": market.inst_id},
                ],
            })
            .to_string()
            .into(),
        ))
        .await
        .with_context(|| format!("failed to subscribe OKX {}", market.inst_id))?;
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let capture_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.inst_id.clone(),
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
        if text == "pong" {
            return Ok(());
        }
        let message: JsonValue =
            serde_json::from_str(text).with_context(|| format!("bad OKX message {text}"))?;
        if let Some(event) = message.get("event").and_then(JsonValue::as_str) {
            if event == "error" {
                bail!("OKX websocket command failed: {text}");
            }
            return Ok(());
        }
        let Some(channel) = message
            .get("arg")
            .and_then(|arg| arg.get("channel"))
            .and_then(JsonValue::as_str)
        else {
            return Ok(());
        };
        if is_book_channel(channel) {
            self.handle_books(message)
        } else {
            match channel {
                "trades" => self.handle_trades(message),
                _ => Ok(()),
            }
        }
    }

    fn handle_books(&mut self, message: JsonValue) -> Result<()> {
        let message: WsBooksMessage =
            serde_json::from_value(message).context("failed to decode OKX books message")?;
        let received_timestamp_ns = now_timestamp_ns()?;
        for book in message.data {
            let inst_id = normalize_inst_id(&message.arg.inst_id);
            let Some(market) = self.markets.get_mut(&inst_id) else {
                continue;
            };
            let timestamp_ns = timestamp_ms_str_to_ns(&book.timestamp_ms)?;
            if timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            market.append_event(OkxEvent {
                timestamp_ns,
                received_timestamp_ns,
                category: self.category,
                inst_id,
                symbol: market.config.symbol.clone(),
                source_sequence: json_i64(book.sequence_id.as_ref()),
                payload: payload_from_ws_book(book, message.action.as_deref())?,
            })?;
        }
        Ok(())
    }

    fn handle_trades(&mut self, message: JsonValue) -> Result<()> {
        let message: WsTradesMessage =
            serde_json::from_value(message).context("failed to decode OKX trades message")?;
        let received_timestamp_ns = now_timestamp_ns()?;
        for trade in message.data {
            let inst_id = normalize_inst_id(&trade.inst_id);
            let Some(market) = self.markets.get_mut(&inst_id) else {
                continue;
            };
            let timestamp_ns = timestamp_ms_str_to_ns(&trade.timestamp_ms)?;
            if timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            market.append_event(OkxEvent {
                timestamp_ns,
                received_timestamp_ns,
                category: self.category,
                inst_id,
                symbol: market.config.symbol.clone(),
                source_sequence: None,
                payload: OkxPayload::Trade {
                    side: side_from_okx_code(&trade.side)?,
                    price: parse_decimal_f64(&trade.price, "trade price")?,
                    size: parse_decimal_f64(&trade.size, "trade size")?,
                    trade_id: trade.trade_id,
                    count: trade.count.as_deref().map(parse_i64_str).transpose()?,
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
}

impl MarketRuntime {
    fn append_event(&mut self, event: OkxEvent) -> Result<()> {
        let sequence_number = self.sequence_number;
        self.sequence_number += 1;
        let timestamp_ns = event.timestamp_ns;
        let live_event = event.clone();
        let value = event.to_avro(sequence_number);
        self.writer.append(timestamp_ns, value)?;
        self.publish_live_event(live_event, sequence_number);
        Ok(())
    }

    fn publish_live_event(&self, event: OkxEvent, sequence_number: i64) {
        let meta = LiveEnvelopeMeta::new(
            "OKX",
            event.category.instrument_symbol(&event.symbol),
            sequence_number,
            &self.publisher_session_id,
            event.timestamp_ns,
            event.received_timestamp_ns,
        )
        .with_market_type(event.category.as_str())
        .with_source_sequence(event.source_sequence);
        let updates = match event.payload {
            OkxPayload::Snapshot { bids, asks } => vec![LiveMarketDataUpdate::BookSnapshot {
                bids: bids
                    .into_iter()
                    .map(|level| LiveBookLevel::new(level.price, level.size))
                    .collect(),
                asks: asks
                    .into_iter()
                    .map(|level| LiveBookLevel::new(level.price, level.size))
                    .collect(),
            }],
            OkxPayload::L2Update { changes } => changes
                .into_iter()
                .map(|change| LiveMarketDataUpdate::BookDelta {
                    side: change.side.into(),
                    price: change.price,
                    qty_before: None,
                    qty_after: change.size,
                    level: None,
                })
                .collect(),
            OkxPayload::Trade {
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
    book_channel: String,
    markets: Vec<MarketConfig>,
}

impl Config {
    fn from_env() -> Result<Self> {
        let config_file = OkxMarketDataConfigFile::load_from_env()?;
        let ws_url = env_var_any(&["OKX_WS_URL", "WS_URL"])
            .or(config_file.websocket_url.clone())
            .unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let data_dir = market_data_root.join(OKX_DATA_DIR_NAME);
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
        let book_channel = env_var_any(&["OKX_BOOK_CHANNEL", "BOOK_CHANNEL"])
            .or(config_file.book_channel.clone())
            .map(|value| parse_book_channel(&value))
            .transpose()?
            .unwrap_or_else(|| DEFAULT_BOOK_CHANNEL.to_string());
        let markets = parse_markets(config_file)?;
        if markets.is_empty() {
            bail!("OKX config must contain at least one market");
        }
        Ok(Self {
            ws_url,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            book_channel,
            markets,
        })
    }
}

#[derive(Clone, Deserialize)]
struct OkxMarketDataConfigFile {
    #[serde(default)]
    websocket_url: Option<String>,
    #[serde(default, alias = "bookChannel")]
    book_channel: Option<String>,
    #[serde(default)]
    markets: Vec<OkxMarketDataConfigMarket>,
}

impl OkxMarketDataConfigFile {
    fn load_from_env() -> Result<Self> {
        let Some(path) =
            env_var_any(&["OKX_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"]).map(PathBuf::from)
        else {
            return Ok(Self {
                websocket_url: None,
                book_channel: None,
                markets: default_markets(),
            });
        };
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
    }
}

#[derive(Clone, Deserialize)]
struct OkxMarketDataConfigMarket {
    #[serde(default)]
    category: Option<String>,
    #[serde(default, alias = "instId")]
    inst_id: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone)]
struct MarketConfig {
    category: OkxCategory,
    inst_id: String,
    symbol: String,
}

fn parse_markets(config: OkxMarketDataConfigFile) -> Result<Vec<MarketConfig>> {
    config
        .markets
        .into_iter()
        .map(|market| {
            let category = market
                .category
                .as_deref()
                .map(OkxCategory::parse)
                .transpose()?
                .unwrap_or(OkxCategory::Swap);
            let inst_id = market.inst_id;
            let symbol = market
                .symbol
                .or_else(|| inst_id.as_deref().map(normalize_symbol))
                .unwrap_or_else(|| "MONUSDT".to_string());
            let inst_id = inst_id.unwrap_or_else(|| category.inst_id_from_symbol(&symbol));
            Ok(MarketConfig {
                category,
                inst_id: normalize_inst_id(&inst_id),
                symbol: normalize_symbol(&symbol),
            })
        })
        .collect()
}

fn default_markets() -> Vec<OkxMarketDataConfigMarket> {
    vec![
        OkxMarketDataConfigMarket {
            category: Some("spot".to_string()),
            inst_id: Some("MON-USDT".to_string()),
            symbol: None,
        },
        OkxMarketDataConfigMarket {
            category: Some("spot".to_string()),
            inst_id: Some("BTC-USDT".to_string()),
            symbol: None,
        },
        OkxMarketDataConfigMarket {
            category: Some("spot".to_string()),
            inst_id: Some("ETH-USDT".to_string()),
            symbol: None,
        },
        OkxMarketDataConfigMarket {
            category: Some("spot".to_string()),
            inst_id: Some("SOL-USDT".to_string()),
            symbol: None,
        },
        OkxMarketDataConfigMarket {
            category: Some("spot".to_string()),
            inst_id: Some("HYPE-USDT".to_string()),
            symbol: None,
        },
        OkxMarketDataConfigMarket {
            category: Some("swap".to_string()),
            inst_id: Some("MON-USDT-SWAP".to_string()),
            symbol: None,
        },
        OkxMarketDataConfigMarket {
            category: Some("swap".to_string()),
            inst_id: Some("BTC-USDT-SWAP".to_string()),
            symbol: None,
        },
        OkxMarketDataConfigMarket {
            category: Some("swap".to_string()),
            inst_id: Some("ETH-USDT-SWAP".to_string()),
            symbol: None,
        },
        OkxMarketDataConfigMarket {
            category: Some("swap".to_string()),
            inst_id: Some("SOL-USDT-SWAP".to_string()),
            symbol: None,
        },
        OkxMarketDataConfigMarket {
            category: Some("swap".to_string()),
            inst_id: Some("HYPE-USDT-SWAP".to_string()),
            symbol: None,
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

fn parse_book_channel(value: &str) -> Result<String> {
    let channel = value.trim();
    if is_book_channel(channel) {
        Ok(channel.to_string())
    } else {
        bail!("unsupported OKX book channel {value}");
    }
}

fn is_book_channel(channel: &str) -> bool {
    matches!(
        channel,
        "books" | "books5" | "bbo-tbt" | "books50-l2-tbt" | "books-l2-tbt"
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum OkxCategory {
    Spot,
    Swap,
}

impl OkxCategory {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "swap" | "linear" | "perp" | "perps" | "perpetual" | "perpetuals" => Ok(Self::Swap),
            other => bail!("unsupported OKX category {other}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Swap => "swap",
        }
    }

    fn instrument_symbol(self, symbol: &str) -> String {
        match self {
            Self::Spot => symbol.to_string(),
            Self::Swap => format!("{symbol}P"),
        }
    }

    fn inst_id_from_symbol(self, symbol: &str) -> String {
        let normalized = normalize_symbol(symbol);
        let inst_id = if normalized.ends_with("USDT") {
            format!("{}-USDT", normalized.trim_end_matches("USDT"))
        } else if normalized.ends_with("USD") {
            format!("{}-USD", normalized.trim_end_matches("USD"))
        } else {
            normalized
        };
        match self {
            Self::Spot => inst_id,
            Self::Swap => format!("{inst_id}-SWAP"),
        }
    }
}

#[derive(Clone)]
struct OkxEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    category: OkxCategory,
    inst_id: String,
    symbol: String,
    source_sequence: Option<i64>,
    payload: OkxPayload,
}

impl OkxEvent {
    fn to_avro(self, sequence_number: i64) -> Value {
        let event_type = match &self.payload {
            OkxPayload::Snapshot { .. } => Value::Enum(1, "Snapshot".to_string()),
            OkxPayload::L2Update { .. } => Value::Enum(2, "L2Update".to_string()),
            OkxPayload::Trade { .. } => Value::Enum(3, "Trade".to_string()),
        };
        let payload = match self.payload {
            OkxPayload::Snapshot { bids, asks } => Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("bids".to_string(), Value::Array(level_values(bids))),
                    ("asks".to_string(), Value::Array(level_values(asks))),
                ])),
            ),
            OkxPayload::L2Update { changes } => Value::Union(
                1,
                Box::new(Value::Record(vec![(
                    "changes".to_string(),
                    Value::Array(level_change_values(changes)),
                )])),
            ),
            OkxPayload::Trade {
                side,
                price,
                size,
                trade_id,
                count,
            } => Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("side".to_string(), side_avro_enum(side)),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
                    ("tradeId".to_string(), Value::String(trade_id)),
                    ("count".to_string(), optional_long_value(count)),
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
            ("timestampNs".to_string(), Value::Long(self.timestamp_ns)),
            (
                "receivedTimestampNs".to_string(),
                Value::Long(self.received_timestamp_ns),
            ),
            (
                "category".to_string(),
                Value::String(self.category.as_str().to_string()),
            ),
            ("instId".to_string(), Value::String(self.inst_id)),
            ("symbol".to_string(), Value::String(self.symbol)),
            ("payload".to_string(), payload),
        ])
    }
}

#[derive(Clone)]
enum OkxPayload {
    Snapshot {
        bids: Vec<OkxLevel>,
        asks: Vec<OkxLevel>,
    },
    L2Update {
        changes: Vec<OkxLevelChange>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
        trade_id: String,
        count: Option<i64>,
    },
}

#[derive(Clone, Debug)]
struct OkxLevel {
    price: f64,
    size: f64,
}

#[derive(Clone, Debug)]
struct OkxLevelChange {
    side: Side,
    price: f64,
    size: f64,
}

#[derive(Deserialize)]
struct WsArg {
    #[allow(dead_code)]
    channel: String,
    #[serde(rename = "instId")]
    inst_id: String,
}

#[derive(Deserialize)]
struct WsBooksMessage {
    arg: WsArg,
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    data: Vec<WsBook>,
}

#[derive(Deserialize)]
struct WsBook {
    #[serde(rename = "ts")]
    timestamp_ms: String,
    #[serde(rename = "seqId", default)]
    sequence_id: Option<JsonValue>,
    #[serde(default)]
    bids: Vec<Vec<String>>,
    #[serde(default)]
    asks: Vec<Vec<String>>,
}

#[derive(Deserialize)]
struct WsTradesMessage {
    #[allow(dead_code)]
    arg: WsArg,
    #[serde(default)]
    data: Vec<WsTrade>,
}

#[derive(Deserialize)]
struct WsTrade {
    #[serde(rename = "instId")]
    inst_id: String,
    #[serde(rename = "tradeId")]
    trade_id: String,
    #[serde(rename = "px")]
    price: String,
    #[serde(rename = "sz")]
    size: String,
    side: String,
    #[serde(rename = "ts")]
    timestamp_ms: String,
    #[serde(default)]
    count: Option<String>,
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
            "OKX Avro writer",
            "okx-avro-writer",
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
            .context("failed to append OKX Avro row")?;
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
            .context("failed to flush OKX Avro writer")?;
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
            .context("failed to add OKX Avro metadata dataset_kind")?;
        writer
            .add_user_metadata("exchange".to_string(), "okx")
            .context("failed to add OKX Avro metadata exchange")?;
        writer
            .add_user_metadata("category".to_string(), self.market.category.as_str())
            .context("failed to add OKX Avro metadata category")?;
        writer
            .add_user_metadata("inst_id".to_string(), self.market.inst_id.clone())
            .context("failed to add OKX Avro metadata inst_id")?;
        writer
            .add_user_metadata("symbol".to_string(), self.market.symbol.clone())
            .context("failed to add OKX Avro metadata symbol")?;
        writer
            .add_user_metadata(
                "instrument".to_string(),
                format!(
                    "OKX.{}",
                    self.market.category.instrument_symbol(&self.market.symbol)
                ),
            )
            .context("failed to add OKX Avro metadata instrument")?;
        writer
            .add_user_metadata("schema_version".to_string(), "v1")
            .context("failed to add OKX Avro metadata schema_version")?;
        writer
            .add_user_metadata("window_start_ns".to_string(), segment_start_ns.to_string())
            .context("failed to add OKX Avro metadata window_start_ns")?;
        writer
            .add_user_metadata("window_end_ns".to_string(), segment_end_ns.to_string())
            .context("failed to add OKX Avro metadata window_end_ns")?;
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
                .join(self.market.category.as_str())
                .join("events"),
            &self.market.inst_id,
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

fn levels_from_ws(values: Vec<Vec<String>>, field: &str) -> Result<Vec<OkxLevel>> {
    values
        .into_iter()
        .map(|level| {
            let price = level
                .first()
                .ok_or_else(|| anyhow!("OKX {field} missing price"))?;
            let size = level
                .get(1)
                .ok_or_else(|| anyhow!("OKX {field} missing size"))?;
            Ok(OkxLevel {
                price: parse_decimal_f64(price, field)?,
                size: parse_decimal_f64(size, field)?,
            })
        })
        .collect()
}

fn payload_from_ws_book(book: WsBook, action: Option<&str>) -> Result<OkxPayload> {
    match action.unwrap_or("snapshot") {
        "snapshot" => Ok(OkxPayload::Snapshot {
            bids: levels_from_ws(book.bids, "book bid")?,
            asks: levels_from_ws(book.asks, "book ask")?,
        }),
        "update" => Ok(OkxPayload::L2Update {
            changes: level_changes_from_ws(book.bids, book.asks)?,
        }),
        other => bail!("unsupported OKX book action {other}"),
    }
}

fn level_changes_from_ws(
    bids: Vec<Vec<String>>,
    asks: Vec<Vec<String>>,
) -> Result<Vec<OkxLevelChange>> {
    let mut changes = Vec::with_capacity(bids.len() + asks.len());
    for level in levels_from_ws(bids, "book bid")? {
        changes.push(OkxLevelChange {
            side: Side::Buy,
            price: level.price,
            size: level.size,
        });
    }
    for level in levels_from_ws(asks, "book ask")? {
        changes.push(OkxLevelChange {
            side: Side::Sell,
            price: level.price,
            size: level.size,
        });
    }
    Ok(changes)
}

fn level_values(levels: Vec<OkxLevel>) -> Vec<Value> {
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

fn level_change_values(changes: Vec<OkxLevelChange>) -> Vec<Value> {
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

fn side_from_okx_code(value: &str) -> Result<Side> {
    match value {
        "buy" | "Buy" => Ok(Side::Buy),
        "sell" | "Sell" => Ok(Side::Sell),
        other => bail!("unsupported OKX side {other}"),
    }
}

fn parse_decimal_f64(value: &str, field: &str) -> Result<f64> {
    let parsed = value
        .parse::<f64>()
        .with_context(|| format!("invalid OKX {field}: {value}"))?;
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        bail!("invalid non-finite OKX {field}: {value}");
    }
}

fn parse_i64_str(value: &str) -> Result<i64> {
    value
        .parse::<i64>()
        .with_context(|| format!("invalid OKX integer: {value}"))
}

fn json_i64(value: Option<&JsonValue>) -> Option<i64> {
    match value {
        Some(JsonValue::Number(number)) => number.as_i64(),
        Some(JsonValue::String(value)) => value.parse::<i64>().ok(),
        _ => None,
    }
}

fn timestamp_ms_str_to_ns(value: &str) -> Result<i64> {
    parse_i64_str(value)?
        .checked_mul(1_000_000)
        .ok_or_else(|| anyhow!("OKX timestamp overflows nanoseconds: {value}"))
}

fn now_timestamp_ns() -> Result<i64> {
    Utc::now()
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("current timestamp out of range"))
}

fn market_window_dir(base_dir: &Path, inst_id: &str, timestamp_ns: i64) -> PathBuf {
    let dt = Utc.timestamp_nanos(timestamp_ns);
    base_dir
        .join(inst_id)
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
}

fn normalize_inst_id(value: &str) -> String {
    value.trim().replace('_', "-").to_ascii_uppercase()
}

fn normalize_symbol(value: &str) -> String {
    value
        .trim()
        .to_ascii_uppercase()
        .trim_end_matches("-SWAP")
        .replace(['/', '-', '_'], "")
}

fn env_var_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| env::var(key).ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ws_book(bids: Vec<Vec<&str>>, asks: Vec<Vec<&str>>) -> WsBook {
        WsBook {
            timestamp_ms: "1782694863000".to_string(),
            sequence_id: Some(json!(12345)),
            bids: bids
                .into_iter()
                .map(|level| level.into_iter().map(str::to_string).collect())
                .collect(),
            asks: asks
                .into_iter()
                .map(|level| level.into_iter().map(str::to_string).collect())
                .collect(),
        }
    }

    #[test]
    fn default_okx_book_channel_is_full_depth_books() {
        assert_eq!(DEFAULT_BOOK_CHANNEL, "books");
        assert_eq!(parse_book_channel(DEFAULT_BOOK_CHANNEL).unwrap(), "books");
    }

    #[test]
    fn okx_book_channel_validation_accepts_supported_depth_channels() {
        for channel in [
            "books",
            "books5",
            "bbo-tbt",
            "books50-l2-tbt",
            "books-l2-tbt",
        ] {
            assert_eq!(parse_book_channel(channel).unwrap(), channel);
            assert!(is_book_channel(channel));
        }
        assert!(parse_book_channel("trades").is_err());
    }

    #[test]
    fn okx_snapshot_book_action_parses_full_book_snapshot() {
        let payload = payload_from_ws_book(
            ws_book(vec![vec!["100.0", "2.5"]], vec![vec!["101.0", "3.5"]]),
            Some("snapshot"),
        )
        .unwrap();

        match payload {
            OkxPayload::Snapshot { bids, asks } => {
                assert_eq!(bids.len(), 1);
                assert_eq!(asks.len(), 1);
                assert_eq!(bids[0].price, 100.0);
                assert_eq!(bids[0].size, 2.5);
                assert_eq!(asks[0].price, 101.0);
                assert_eq!(asks[0].size, 3.5);
            }
            _ => panic!("expected snapshot payload"),
        }
    }

    #[test]
    fn okx_update_book_action_parses_absolute_level_changes() {
        let payload = payload_from_ws_book(
            ws_book(
                vec![vec!["100.0", "2.5"]],
                vec![vec!["101.0", "0"], vec!["102.0", "4.0"]],
            ),
            Some("update"),
        )
        .unwrap();

        match payload {
            OkxPayload::L2Update { changes } => {
                assert_eq!(changes.len(), 3);
                assert_eq!(changes[0].side, Side::Buy);
                assert_eq!(changes[0].price, 100.0);
                assert_eq!(changes[0].size, 2.5);
                assert_eq!(changes[1].side, Side::Sell);
                assert_eq!(changes[1].price, 101.0);
                assert_eq!(changes[1].size, 0.0);
                assert_eq!(changes[2].side, Side::Sell);
                assert_eq!(changes[2].price, 102.0);
                assert_eq!(changes[2].size, 4.0);
            }
            _ => panic!("expected l2 update payload"),
        }
    }

    #[test]
    fn okx_l2_update_serializes_to_l2_avro_branch() {
        let event = OkxEvent {
            timestamp_ns: 1782694863000000000,
            received_timestamp_ns: 1782694863001000000,
            category: OkxCategory::Swap,
            inst_id: "MON-USDT-SWAP".to_string(),
            symbol: "MONUSDT".to_string(),
            source_sequence: Some(12345),
            payload: OkxPayload::L2Update {
                changes: vec![OkxLevelChange {
                    side: Side::Sell,
                    price: 101.0,
                    size: 0.0,
                }],
            },
        };

        let value = event.to_avro(7);
        let Value::Record(fields) = value else {
            panic!("expected event record");
        };
        assert_eq!(
            fields
                .iter()
                .find(|(name, _)| name == "eventType")
                .unwrap()
                .1,
            Value::Enum(2, "L2Update".to_string())
        );
        let payload = fields.iter().find(|(name, _)| name == "payload").unwrap();
        match &payload.1 {
            Value::Union(index, inner) => {
                assert_eq!(*index, 1);
                let Value::Record(payload_fields) = inner.as_ref() else {
                    panic!("expected l2 payload record");
                };
                let changes = payload_fields
                    .iter()
                    .find(|(name, _)| name == "changes")
                    .unwrap();
                let Value::Array(changes) = &changes.1 else {
                    panic!("expected changes array");
                };
                assert_eq!(changes.len(), 1);
            }
            _ => panic!("expected l2 payload union"),
        }
    }
}
