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

const BYBIT_DATA_DIR_NAME: &str = "bybit";
const DEFAULT_SPOT_WS_URL: &str = "wss://stream.bybit.com/v5/public/spot";
const DEFAULT_LINEAR_WS_URL: &str = "wss://stream.bybit.com/v5/public/linear";
const DEFAULT_ORDERBOOK_DEPTH: u16 = 50;
const MAX_SUBSCRIBE_ARGS_PER_REQUEST: usize = 10;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/bybit_market_event.avsc"))
            .context("failed to parse Bybit Avro schema")?,
    ));
    let apps = CategoryApp::from_config(config, schema)?;
    try_join_all(apps.into_iter().map(CategoryApp::run)).await?;
    Ok(())
}

struct CategoryApp {
    category: BybitCategory,
    ws_url: String,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    min_event_timestamp_ns: i64,
    orderbook_depth: u16,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl CategoryApp {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let capture_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = capture_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("bybit-market-data-writer");
        let publisher_session_id = new_publisher_session_id("bybit");
        let mut apps = Vec::new();
        for category in [BybitCategory::Spot, BybitCategory::Linear] {
            let markets = config
                .markets
                .iter()
                .filter(|market| market.category == category)
                .map(|market| {
                    Ok((
                        market.symbol.clone(),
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
                ws_url: config.ws_url_for(category),
                run_seconds: config.run_seconds,
                schema,
                markets,
                min_event_timestamp_ns,
                orderbook_depth: config.orderbook_depth,
                publisher: publisher.clone(),
                publisher_session_id: publisher_session_id.clone(),
            });
        }
        if apps.is_empty() {
            bail!("Bybit config must contain at least one spot or linear market");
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

        let mut args = Vec::new();
        for market in self.markets.values() {
            args.push(format!(
                "orderbook.{}.{}",
                self.orderbook_depth, market.config.symbol
            ));
            args.push(format!("publicTrade.{}", market.config.symbol));
        }
        self.subscribe_args(&mut ws, &args, &format!("Bybit {}", self.category.as_str()))
            .await?;

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut heartbeat = interval(Duration::from_secs(20));
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut config_refresh = spawn_config_watcher(
            &["BYBIT_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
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
                    ws.send(Message::Text(json!({"op": "ping"}).to_string().into()))
                        .await
                        .context("failed to send Bybit ping")?;
                }
                message = ws.next() => {
                    let Some(message) = message else {
                        bail!("Bybit websocket closed for {}", self.category.as_str());
                    };
                    match message.context("Bybit websocket error")? {
                        Message::Text(text) => self.handle_text(&text)?,
                        Message::Binary(bytes) => {
                            let text = std::str::from_utf8(&bytes)
                                .context("Bybit websocket binary message is not UTF-8")?;
                            self.handle_text(text)?;
                        }
                        Message::Ping(payload) => {
                            ws.send(Message::Pong(payload)).await.context("failed to send Bybit pong")?;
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
        if new_config.ws_url_for(self.category) != self.ws_url
            || new_config.orderbook_depth != self.orderbook_depth
        {
            eprintln!(
                "Bybit websocket or orderbook settings changed; restart required to apply connection settings"
            );
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| {
                market.category == self.category && !self.markets.contains_key(&market.symbol)
            })
            .cloned()
            .collect::<Vec<_>>();
        for market in new_markets {
            self.subscribe_market(ws, &market).await?;
            self.add_market(&new_config, market.clone())?;
            eprintln!(
                "hot-added Bybit {} market {}",
                self.category.as_str(),
                market.symbol
            );
        }
        Ok(())
    }

    async fn subscribe_market<S>(&self, ws: &mut S, market: &MarketConfig) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let args = [
            format!("orderbook.{}.{}", self.orderbook_depth, market.symbol),
            format!("publicTrade.{}", market.symbol),
        ];
        self.subscribe_args(ws, &args, &format!("Bybit {}", market.symbol))
            .await?;
        Ok(())
    }

    async fn subscribe_args<S>(&self, ws: &mut S, args: &[String], description: &str) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        for chunk in subscription_arg_batches(args) {
            ws.send(Message::Text(
                json!({
                    "op": "subscribe",
                    "args": chunk,
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to subscribe {description}"))?;
        }
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let capture_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.symbol.clone(),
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
        let message: JsonValue =
            serde_json::from_str(text).with_context(|| format!("bad Bybit message {text}"))?;
        if let Some(success) = message.get("success").and_then(JsonValue::as_bool)
            && !success
        {
            bail!("Bybit websocket command failed: {text}");
        }
        if message.get("op").is_some() {
            return Ok(());
        }
        let Some(topic) = message.get("topic").and_then(JsonValue::as_str) else {
            return Ok(());
        };
        if topic.starts_with("orderbook.") {
            self.handle_orderbook(message)
        } else if topic.starts_with("publicTrade.") {
            self.handle_trades(message)
        } else {
            Ok(())
        }
    }

    fn handle_orderbook(&mut self, message: JsonValue) -> Result<()> {
        let message: WsOrderbookMessage =
            serde_json::from_value(message).context("failed to decode Bybit orderbook message")?;
        let symbol = normalize_symbol(&message.data.symbol);
        let received_timestamp_ns = now_timestamp_ns()?;
        let Some(market) = self.markets.get_mut(&symbol) else {
            return Ok(());
        };
        let timestamp_ns = timestamp_ms_to_ns(message.cts.unwrap_or(message.ts))?;
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        let event = match message.message_type.as_str() {
            "snapshot" => BybitEvent {
                timestamp_ns,
                received_timestamp_ns,
                category: self.category,
                symbol,
                source_sequence: message.data.seq,
                update_id: message.data.update_id,
                payload: BybitPayload::Snapshot {
                    bids: levels_from_ws(message.data.bids, "orderbook bid")?,
                    asks: levels_from_ws(message.data.asks, "orderbook ask")?,
                },
            },
            "delta" => BybitEvent {
                timestamp_ns,
                received_timestamp_ns,
                category: self.category,
                symbol,
                source_sequence: message.data.seq,
                update_id: message.data.update_id,
                payload: BybitPayload::L2Update {
                    changes: level_changes_from_ws(message.data.bids, message.data.asks)?,
                },
            },
            other => {
                bail!("unsupported Bybit orderbook type {other}");
            }
        };
        market.append_event(event)
    }

    fn handle_trades(&mut self, message: JsonValue) -> Result<()> {
        let message: WsTradeMessage =
            serde_json::from_value(message).context("failed to decode Bybit trade message")?;
        let received_timestamp_ns = now_timestamp_ns()?;
        for trade in message.data {
            let symbol = normalize_symbol(&trade.symbol);
            let Some(market) = self.markets.get_mut(&symbol) else {
                continue;
            };
            let timestamp_ns = timestamp_ms_to_ns(trade.timestamp_ms)?;
            if timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            market.append_event(BybitEvent {
                timestamp_ns,
                received_timestamp_ns,
                category: self.category,
                symbol,
                source_sequence: trade.seq,
                update_id: None,
                payload: BybitPayload::Trade {
                    side: side_from_bybit_code(&trade.side)?,
                    price: parse_decimal_f64(&trade.price, "trade price")?,
                    size: parse_decimal_f64(&trade.size, "trade size")?,
                    trade_id: json_scalar_to_string(&trade.trade_id),
                    tick_direction: trade.tick_direction,
                    block_trade: trade.block_trade,
                    rpi: trade.rpi,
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
    fn append_event(&mut self, event: BybitEvent) -> Result<()> {
        let sequence_number = self.sequence_number;
        self.sequence_number += 1;
        let timestamp_ns = event.timestamp_ns;
        let live_event = event.clone();
        let value = event.to_avro(sequence_number);
        self.writer.append(timestamp_ns, value)?;
        self.publish_live_event(live_event, sequence_number);
        Ok(())
    }

    fn publish_live_event(&self, event: BybitEvent, sequence_number: i64) {
        let meta = LiveEnvelopeMeta::new(
            "BYBIT",
            event.category.instrument_symbol(&event.symbol),
            sequence_number,
            &self.publisher_session_id,
            event.timestamp_ns,
            event.received_timestamp_ns,
        )
        .with_market_type(event.category.as_str())
        .with_source_sequence(event.source_sequence);
        let updates = match event.payload {
            BybitPayload::Snapshot { bids, asks } => vec![LiveMarketDataUpdate::BookSnapshot {
                bids: bids
                    .into_iter()
                    .map(|level| LiveBookLevel::new(level.price, level.size))
                    .collect(),
                asks: asks
                    .into_iter()
                    .map(|level| LiveBookLevel::new(level.price, level.size))
                    .collect(),
            }],
            BybitPayload::L2Update { changes } => changes
                .into_iter()
                .map(|change| LiveMarketDataUpdate::BookDelta {
                    side: change.side.into(),
                    price: change.price,
                    qty_before: None,
                    qty_after: change.size,
                    level: None,
                })
                .collect(),
            BybitPayload::Trade {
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
    spot_ws_url: String,
    linear_ws_url: String,
    data_dir: PathBuf,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    initial_lookback: Duration,
    avro_codec: AvroCodecChoice,
    orderbook_depth: u16,
    markets: Vec<MarketConfig>,
}

impl Config {
    fn from_env() -> Result<Self> {
        let config_file = BybitMarketDataConfigFile::load_from_env()?;
        let ws_url = env_var_any(&["BYBIT_WS_URL", "WS_URL"]).or(config_file.websocket_url.clone());
        let spot_ws_url = env_var_any(&["BYBIT_SPOT_WS_URL"])
            .or(config_file.spot_websocket_url.clone())
            .or_else(|| ws_url.clone())
            .unwrap_or_else(|| DEFAULT_SPOT_WS_URL.to_string());
        let linear_ws_url = env_var_any(&["BYBIT_LINEAR_WS_URL", "BYBIT_PERP_WS_URL"])
            .or(config_file.linear_websocket_url.clone())
            .or(ws_url)
            .unwrap_or_else(|| DEFAULT_LINEAR_WS_URL.to_string());
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let data_dir = market_data_root.join(BYBIT_DATA_DIR_NAME);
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
        let orderbook_depth = env::var("BYBIT_ORDERBOOK_DEPTH")
            .ok()
            .map(|value| {
                value
                    .parse::<u16>()
                    .context("invalid BYBIT_ORDERBOOK_DEPTH")
            })
            .transpose()?
            .or(config_file.orderbook_depth)
            .unwrap_or(DEFAULT_ORDERBOOK_DEPTH);
        let markets = parse_markets(config_file)?;
        if markets.is_empty() {
            bail!("Bybit config must contain at least one market");
        }
        Ok(Self {
            spot_ws_url,
            linear_ws_url,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            orderbook_depth,
            markets,
        })
    }

    fn ws_url_for(&self, category: BybitCategory) -> String {
        match category {
            BybitCategory::Spot => self.spot_ws_url.clone(),
            BybitCategory::Linear => self.linear_ws_url.clone(),
        }
    }
}

#[derive(Clone, Deserialize)]
struct BybitMarketDataConfigFile {
    #[serde(default)]
    websocket_url: Option<String>,
    #[serde(default)]
    spot_websocket_url: Option<String>,
    #[serde(default)]
    linear_websocket_url: Option<String>,
    #[serde(default)]
    orderbook_depth: Option<u16>,
    #[serde(default)]
    markets: Vec<BybitMarketDataConfigMarket>,
}

impl BybitMarketDataConfigFile {
    fn load_from_env() -> Result<Self> {
        let Some(path) =
            env_var_any(&["BYBIT_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"]).map(PathBuf::from)
        else {
            return Ok(Self {
                websocket_url: None,
                spot_websocket_url: None,
                linear_websocket_url: None,
                orderbook_depth: None,
                markets: default_markets(),
            });
        };
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
    }
}

#[derive(Clone, Deserialize)]
struct BybitMarketDataConfigMarket {
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone)]
struct MarketConfig {
    category: BybitCategory,
    symbol: String,
}

fn parse_markets(config: BybitMarketDataConfigFile) -> Result<Vec<MarketConfig>> {
    config
        .markets
        .into_iter()
        .map(|market| {
            let category = market
                .category
                .as_deref()
                .map(BybitCategory::parse)
                .transpose()?
                .unwrap_or(BybitCategory::Linear);
            let symbol = market.symbol.unwrap_or_else(|| "MONUSDT".to_string());
            Ok(MarketConfig {
                category,
                symbol: normalize_symbol(&symbol),
            })
        })
        .collect()
}

fn default_markets() -> Vec<BybitMarketDataConfigMarket> {
    vec![
        BybitMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("MONUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("BTCUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("ETHUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("SOLUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("HYPEUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("linear".to_string()),
            symbol: Some("MONUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("linear".to_string()),
            symbol: Some("BTCUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("linear".to_string()),
            symbol: Some("ETHUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("linear".to_string()),
            symbol: Some("SOLUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("linear".to_string()),
            symbol: Some("HYPEUSDT".to_string()),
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
enum BybitCategory {
    Spot,
    Linear,
}

impl BybitCategory {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "linear" | "perp" | "perps" | "perpetual" | "perpetuals" => Ok(Self::Linear),
            other => bail!("unsupported Bybit category {other}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Linear => "linear",
        }
    }

    fn instrument_symbol(self, symbol: &str) -> String {
        match self {
            Self::Spot => symbol.to_string(),
            Self::Linear => format!("{symbol}P"),
        }
    }
}

#[derive(Clone)]
struct BybitEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    category: BybitCategory,
    symbol: String,
    source_sequence: Option<i64>,
    update_id: Option<i64>,
    payload: BybitPayload,
}

impl BybitEvent {
    fn to_avro(self, sequence_number: i64) -> Value {
        let event_type = match &self.payload {
            BybitPayload::Snapshot { .. } => Value::Enum(1, "Snapshot".to_string()),
            BybitPayload::L2Update { .. } => Value::Enum(2, "L2Update".to_string()),
            BybitPayload::Trade { .. } => Value::Enum(3, "Trade".to_string()),
        };
        let payload = match self.payload {
            BybitPayload::Snapshot { bids, asks } => Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("bids".to_string(), Value::Array(level_values(bids))),
                    ("asks".to_string(), Value::Array(level_values(asks))),
                ])),
            ),
            BybitPayload::L2Update { changes } => Value::Union(
                1,
                Box::new(Value::Record(vec![(
                    "changes".to_string(),
                    Value::Array(level_change_values(changes)),
                )])),
            ),
            BybitPayload::Trade {
                side,
                price,
                size,
                trade_id,
                tick_direction,
                block_trade,
                rpi,
            } => Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("side".to_string(), side_avro_enum(side)),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
                    ("tradeId".to_string(), Value::String(trade_id)),
                    (
                        "tickDirection".to_string(),
                        optional_string_value(tick_direction),
                    ),
                    ("blockTrade".to_string(), optional_bool_value(block_trade)),
                    ("rpi".to_string(), optional_bool_value(rpi)),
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
            ("updateId".to_string(), optional_long_value(self.update_id)),
            ("timestampNs".to_string(), Value::Long(self.timestamp_ns)),
            (
                "receivedTimestampNs".to_string(),
                Value::Long(self.received_timestamp_ns),
            ),
            (
                "category".to_string(),
                Value::String(self.category.as_str().to_string()),
            ),
            ("symbol".to_string(), Value::String(self.symbol)),
            ("payload".to_string(), payload),
        ])
    }
}

#[derive(Clone)]
enum BybitPayload {
    Snapshot {
        bids: Vec<BybitLevel>,
        asks: Vec<BybitLevel>,
    },
    L2Update {
        changes: Vec<BybitLevelChange>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
        trade_id: String,
        tick_direction: Option<String>,
        block_trade: Option<bool>,
        rpi: Option<bool>,
    },
}

#[derive(Clone, Debug)]
struct BybitLevel {
    price: f64,
    size: f64,
}

#[derive(Clone, Debug)]
struct BybitLevelChange {
    side: Side,
    price: f64,
    size: f64,
}

#[derive(Deserialize)]
struct WsOrderbookMessage {
    #[serde(rename = "type")]
    message_type: String,
    ts: i64,
    #[serde(default)]
    cts: Option<i64>,
    data: WsOrderbookData,
}

#[derive(Deserialize)]
struct WsOrderbookData {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "b", default)]
    bids: Vec<[String; 2]>,
    #[serde(rename = "a", default)]
    asks: Vec<[String; 2]>,
    #[serde(rename = "u", default)]
    update_id: Option<i64>,
    #[serde(default)]
    seq: Option<i64>,
}

#[derive(Deserialize)]
struct WsTradeMessage {
    #[serde(default)]
    data: Vec<WsTrade>,
}

#[derive(Deserialize)]
struct WsTrade {
    #[serde(rename = "T")]
    timestamp_ms: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "v")]
    size: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "L", default)]
    tick_direction: Option<String>,
    #[serde(rename = "i")]
    trade_id: JsonValue,
    #[serde(rename = "BT", default)]
    block_trade: Option<bool>,
    #[serde(rename = "RPI", default)]
    rpi: Option<bool>,
    #[serde(default)]
    seq: Option<i64>,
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
            "Bybit Avro writer",
            "bybit-avro-writer",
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
            .context("failed to append Bybit Avro row")?;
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
            .context("failed to flush Bybit Avro writer")?;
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
            .context("failed to add Bybit Avro metadata dataset_kind")?;
        writer
            .add_user_metadata("exchange".to_string(), "bybit")
            .context("failed to add Bybit Avro metadata exchange")?;
        writer
            .add_user_metadata("category".to_string(), self.market.category.as_str())
            .context("failed to add Bybit Avro metadata category")?;
        writer
            .add_user_metadata("symbol".to_string(), self.market.symbol.clone())
            .context("failed to add Bybit Avro metadata symbol")?;
        writer
            .add_user_metadata(
                "instrument".to_string(),
                format!(
                    "BYBIT.{}",
                    self.market.category.instrument_symbol(&self.market.symbol)
                ),
            )
            .context("failed to add Bybit Avro metadata instrument")?;
        writer
            .add_user_metadata("schema_version".to_string(), "v1")
            .context("failed to add Bybit Avro metadata schema_version")?;
        writer
            .add_user_metadata("window_start_ns".to_string(), segment_start_ns.to_string())
            .context("failed to add Bybit Avro metadata window_start_ns")?;
        writer
            .add_user_metadata("window_end_ns".to_string(), segment_end_ns.to_string())
            .context("failed to add Bybit Avro metadata window_end_ns")?;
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
            &self.market.symbol,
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

fn levels_from_ws(values: Vec<[String; 2]>, field: &str) -> Result<Vec<BybitLevel>> {
    values
        .into_iter()
        .map(|[price, size]| {
            Ok(BybitLevel {
                price: parse_decimal_f64(&price, field)?,
                size: parse_decimal_f64(&size, field)?,
            })
        })
        .collect()
}

fn level_changes_from_ws(
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
) -> Result<Vec<BybitLevelChange>> {
    let mut changes = Vec::with_capacity(bids.len() + asks.len());
    for [price, size] in bids {
        changes.push(BybitLevelChange {
            side: Side::Buy,
            price: parse_decimal_f64(&price, "orderbook bid price")?,
            size: parse_decimal_f64(&size, "orderbook bid size")?,
        });
    }
    for [price, size] in asks {
        changes.push(BybitLevelChange {
            side: Side::Sell,
            price: parse_decimal_f64(&price, "orderbook ask price")?,
            size: parse_decimal_f64(&size, "orderbook ask size")?,
        });
    }
    Ok(changes)
}

fn level_values(levels: Vec<BybitLevel>) -> Vec<Value> {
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

fn level_change_values(changes: Vec<BybitLevelChange>) -> Vec<Value> {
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

fn optional_string_value(value: Option<String>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(Value::String(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn optional_bool_value(value: Option<bool>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(Value::Boolean(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn side_avro_enum(side: Side) -> Value {
    match side {
        Side::Buy => Value::Enum(1, "Buy".to_string()),
        Side::Sell => Value::Enum(2, "Sell".to_string()),
    }
}

fn side_from_bybit_code(value: &str) -> Result<Side> {
    match value.trim().to_ascii_lowercase().as_str() {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        other => bail!("unsupported Bybit side {other}"),
    }
}

fn parse_decimal_f64(value: &str, field: &str) -> Result<f64> {
    let parsed = value
        .parse::<f64>()
        .with_context(|| format!("invalid Bybit {field}: {value}"))?;
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        bail!("invalid non-finite Bybit {field}: {value}");
    }
}

fn timestamp_ms_to_ns(value: i64) -> Result<i64> {
    value
        .checked_mul(1_000_000)
        .ok_or_else(|| anyhow!("Bybit timestamp overflows nanoseconds: {value}"))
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

fn subscription_arg_batches(args: &[String]) -> impl Iterator<Item = &[String]> {
    args.chunks(MAX_SUBSCRIBE_ARGS_PER_REQUEST)
}

fn env_var_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| env::var(key).ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_args_are_batched_at_bybit_limit() {
        let args = (0..25)
            .map(|index| format!("topic.{index}"))
            .collect::<Vec<_>>();
        let batch_lengths = subscription_arg_batches(&args)
            .map(|batch| batch.len())
            .collect::<Vec<_>>();

        assert_eq!(batch_lengths, vec![10, 10, 5]);
    }
}
