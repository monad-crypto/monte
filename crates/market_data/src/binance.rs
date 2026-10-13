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
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Error as WsError, Message},
};

const BINANCE_DATA_DIR_NAME: &str = "binance";
const DEFAULT_SPOT_WS_URL: &str = "wss://stream.binance.com:9443";
const DEFAULT_USDM_WS_URL: &str = "wss://fstream.binance.com/public";
const DEFAULT_DEPTH_LEVELS: u16 = 20;
const DEFAULT_DEPTH_INTERVAL: &str = "100ms";

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/binance_market_event.avsc"))
            .context("failed to parse Binance Avro schema")?,
    ));
    let apps = CategoryApp::from_config(config, schema)?;
    try_join_all(apps.into_iter().map(CategoryApp::run)).await?;
    Ok(())
}

struct CategoryApp {
    category: BinanceCategory,
    ws_url: String,
    base_ws_url: String,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    depth_levels: u16,
    depth_interval: String,
    markets: HashMap<String, MarketRuntime>,
    min_event_timestamp_ns: i64,
    subscription_request_id: u64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl CategoryApp {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let capture_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = capture_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("binance-market-data-writer");
        let publisher_session_id = new_publisher_session_id("binance");
        let mut apps = Vec::new();
        for category in [BinanceCategory::Spot, BinanceCategory::Usdm] {
            let markets = config
                .markets
                .iter()
                .filter(|market| market.category == category)
                .map(|market| {
                    Ok((
                        market.symbol.clone(),
                        MarketRuntime {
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
            let ws_url = config.ws_url_for(category, markets.keys())?;
            apps.push(Self {
                category,
                ws_url,
                base_ws_url: config.base_ws_url(category).to_string(),
                run_seconds: config.run_seconds,
                schema,
                depth_levels: config.depth_levels,
                depth_interval: config.depth_interval.clone(),
                markets,
                min_event_timestamp_ns,
                subscription_request_id: 0,
                publisher: publisher.clone(),
                publisher_session_id: publisher_session_id.clone(),
            });
        }
        if apps.is_empty() {
            bail!("Binance config must contain at least one spot or perp market");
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

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut rotate_tick = tokio::time::interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut config_refresh = spawn_config_watcher(
            &["BINANCE_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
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
                        bail!("Binance websocket closed for {}", self.category.as_str());
                    };
                    match message.context("Binance websocket error")? {
                        Message::Text(text) => self.handle_text(&text)?,
                        Message::Binary(bytes) => {
                            let text = std::str::from_utf8(&bytes)
                                .context("Binance websocket binary message is not UTF-8")?;
                            self.handle_text(text)?;
                        }
                        Message::Ping(payload) => {
                            ws.send(Message::Pong(payload)).await.context("failed to send Binance pong")?;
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
        if new_config.base_ws_url(self.category) != self.base_ws_url
            || new_config.depth_levels != self.depth_levels
            || new_config.depth_interval != self.depth_interval
        {
            eprintln!(
                "Binance websocket or depth settings changed; restart required to apply connection settings"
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
                "hot-added Binance {} market {}",
                self.category.as_str(),
                market.symbol
            );
        }
        Ok(())
    }

    async fn subscribe_market<S>(&mut self, ws: &mut S, market: &MarketConfig) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        self.subscription_request_id += 1;
        ws.send(Message::Text(
            json!({
                "method": "SUBSCRIBE",
                "params": self.market_streams(&market.symbol),
                "id": self.subscription_request_id,
            })
            .to_string()
            .into(),
        ))
        .await
        .with_context(|| format!("failed to subscribe Binance {}", market.symbol))?;
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let capture_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.symbol.clone(),
            MarketRuntime {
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

    fn market_streams(&self, symbol: &str) -> Vec<String> {
        let symbol = symbol.to_ascii_lowercase();
        vec![
            format!(
                "{}@depth{}@{}",
                symbol, self.depth_levels, self.depth_interval
            ),
            format!("{symbol}@trade"),
        ]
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
        let envelope: WsCombinedEnvelope = serde_json::from_str(text)
            .with_context(|| format!("bad Binance websocket message {text}"))?;
        let stream = envelope.stream.to_ascii_lowercase();
        if stream.contains("@depth") {
            self.handle_depth(stream, envelope.data)
        } else if stream.contains("@trade") {
            self.handle_trade(envelope.data)
        } else {
            Ok(())
        }
    }

    fn handle_depth(&mut self, stream: String, data: JsonValue) -> Result<()> {
        let symbol = stream_symbol(&stream)?;
        let received_timestamp_ns = now_timestamp_ns()?;
        let data: WsDepth =
            serde_json::from_value(data).context("failed to decode Binance depth message")?;
        let timestamp_ns = data
            .transaction_time_ms
            .or(data.event_time_ms)
            .map(timestamp_ms_to_ns)
            .transpose()?
            .unwrap_or(received_timestamp_ns);
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        let Some(market) = self.markets.get_mut(&symbol) else {
            return Ok(());
        };
        market.append_event(BinanceEvent {
            timestamp_ns,
            received_timestamp_ns,
            category: self.category,
            symbol,
            source_sequence: data
                .last_update_id
                .or(data.final_update_id)
                .or(data.update_id),
            payload: BinancePayload::Snapshot {
                bids: levels_from_ws(data.bids, "depth bid")?,
                asks: levels_from_ws(data.asks, "depth ask")?,
            },
        })
    }

    fn handle_trade(&mut self, data: JsonValue) -> Result<()> {
        let trade: WsTrade =
            serde_json::from_value(data).context("failed to decode Binance trade message")?;
        let symbol = normalize_symbol(&trade.symbol);
        let Some(market) = self.markets.get_mut(&symbol) else {
            return Ok(());
        };
        let received_timestamp_ns = now_timestamp_ns()?;
        let timestamp_ns = timestamp_ms_to_ns(trade.trade_time_ms)?;
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        market.append_event(BinanceEvent {
            timestamp_ns,
            received_timestamp_ns,
            category: self.category,
            symbol,
            source_sequence: Some(trade.trade_id),
            payload: BinancePayload::Trade {
                side: side_from_buyer_is_maker(trade.buyer_is_maker),
                price: parse_decimal_f64(&trade.price, "trade price")?,
                size: parse_decimal_f64(&trade.quantity, "trade quantity")?,
                trade_id: trade.trade_id.to_string(),
                buyer_is_maker: trade.buyer_is_maker,
            },
        })
    }
}

struct MarketRuntime {
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    writer: BackgroundAvroWriter,
    sequence_number: i64,
}

impl MarketRuntime {
    fn append_event(&mut self, event: BinanceEvent) -> Result<()> {
        let sequence_number = self.sequence_number;
        self.sequence_number += 1;
        let timestamp_ns = event.timestamp_ns;
        let live_event = event.clone();
        let value = event.to_avro(sequence_number);
        self.writer.append(timestamp_ns, value)?;
        self.publish_live_event(live_event, sequence_number);
        Ok(())
    }

    fn publish_live_event(&self, event: BinanceEvent, sequence_number: i64) {
        let meta = LiveEnvelopeMeta::new(
            "BINANCE",
            event.category.instrument_symbol(&event.symbol),
            sequence_number,
            &self.publisher_session_id,
            event.timestamp_ns,
            event.received_timestamp_ns,
        )
        .with_market_type(event.category.as_str())
        .with_source_sequence(event.source_sequence);
        let updates = match event.payload {
            BinancePayload::Snapshot { bids, asks } => vec![LiveMarketDataUpdate::BookSnapshot {
                bids: bids
                    .into_iter()
                    .map(|level| LiveBookLevel::new(level.price, level.size))
                    .collect(),
                asks: asks
                    .into_iter()
                    .map(|level| LiveBookLevel::new(level.price, level.size))
                    .collect(),
            }],
            BinancePayload::Trade {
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
    usdm_ws_url: String,
    data_dir: PathBuf,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    initial_lookback: Duration,
    avro_codec: AvroCodecChoice,
    depth_levels: u16,
    depth_interval: String,
    markets: Vec<MarketConfig>,
}

impl Config {
    fn from_env() -> Result<Self> {
        let config_file = BinanceMarketDataConfigFile::load_from_env()?;
        let ws_url =
            env_var_any(&["BINANCE_WS_URL", "WS_URL"]).or(config_file.websocket_url.clone());
        let spot_ws_url = env_var_any(&["BINANCE_SPOT_WS_URL"])
            .or(config_file.spot_websocket_url.clone())
            .or_else(|| ws_url.clone())
            .unwrap_or_else(|| DEFAULT_SPOT_WS_URL.to_string());
        let usdm_ws_url = env_var_any(&["BINANCE_USDM_WS_URL", "BINANCE_PERP_WS_URL"])
            .or(config_file.usdm_websocket_url.clone())
            .or(ws_url)
            .unwrap_or_else(|| DEFAULT_USDM_WS_URL.to_string());
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let data_dir = market_data_root.join(BINANCE_DATA_DIR_NAME);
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
        let depth_levels = env::var("BINANCE_DEPTH_LEVELS")
            .ok()
            .map(|value| value.parse::<u16>().context("invalid BINANCE_DEPTH_LEVELS"))
            .transpose()?
            .or(config_file.depth_levels)
            .unwrap_or(DEFAULT_DEPTH_LEVELS);
        let depth_interval = env_var_any(&["BINANCE_DEPTH_INTERVAL"])
            .or(config_file.depth_interval.clone())
            .unwrap_or_else(|| DEFAULT_DEPTH_INTERVAL.to_string());
        let markets = parse_markets(config_file)?;
        if markets.is_empty() {
            bail!("Binance config must contain at least one market");
        }
        Ok(Self {
            spot_ws_url,
            usdm_ws_url,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            depth_levels,
            depth_interval,
            markets,
        })
    }

    fn ws_url_for<'a>(
        &self,
        category: BinanceCategory,
        symbols: impl IntoIterator<Item = &'a String>,
    ) -> Result<String> {
        let streams = symbols
            .into_iter()
            .flat_map(|symbol| {
                let symbol = symbol.to_ascii_lowercase();
                [
                    format!(
                        "{}@depth{}@{}",
                        symbol, self.depth_levels, self.depth_interval
                    ),
                    format!("{symbol}@trade"),
                ]
            })
            .collect::<Vec<_>>();
        if streams.is_empty() {
            bail!("cannot build Binance websocket URL without streams");
        }
        Ok(format!(
            "{}/stream?streams={}",
            self.base_ws_url(category).trim_end_matches('/'),
            streams.join("/")
        ))
    }

    fn base_ws_url(&self, category: BinanceCategory) -> &str {
        match category {
            BinanceCategory::Spot => &self.spot_ws_url,
            BinanceCategory::Usdm => &self.usdm_ws_url,
        }
    }
}

#[derive(Clone, Deserialize)]
struct BinanceMarketDataConfigFile {
    #[serde(default)]
    websocket_url: Option<String>,
    #[serde(default)]
    spot_websocket_url: Option<String>,
    #[serde(default, alias = "linear_websocket_url")]
    usdm_websocket_url: Option<String>,
    #[serde(default)]
    depth_levels: Option<u16>,
    #[serde(default)]
    depth_interval: Option<String>,
    #[serde(default)]
    markets: Vec<BinanceMarketDataConfigMarket>,
}

impl BinanceMarketDataConfigFile {
    fn load_from_env() -> Result<Self> {
        let Some(path) =
            env_var_any(&["BINANCE_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"]).map(PathBuf::from)
        else {
            return Ok(Self {
                websocket_url: None,
                spot_websocket_url: None,
                usdm_websocket_url: None,
                depth_levels: None,
                depth_interval: None,
                markets: default_markets(),
            });
        };
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
    }
}

#[derive(Clone, Deserialize)]
struct BinanceMarketDataConfigMarket {
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone)]
struct MarketConfig {
    category: BinanceCategory,
    symbol: String,
}

fn parse_markets(config: BinanceMarketDataConfigFile) -> Result<Vec<MarketConfig>> {
    config
        .markets
        .into_iter()
        .map(|market| {
            let category = market
                .category
                .as_deref()
                .map(BinanceCategory::parse)
                .transpose()?
                .unwrap_or(BinanceCategory::Usdm);
            let symbol = market.symbol.unwrap_or_else(|| "MONUSDT".to_string());
            Ok(MarketConfig {
                category,
                symbol: normalize_symbol(&symbol),
            })
        })
        .collect()
}

fn default_markets() -> Vec<BinanceMarketDataConfigMarket> {
    vec![
        BinanceMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("BTCUSDT".to_string()),
        },
        BinanceMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("ETHUSDT".to_string()),
        },
        BinanceMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("SOLUSDT".to_string()),
        },
        BinanceMarketDataConfigMarket {
            category: Some("perp".to_string()),
            symbol: Some("BTCUSDT".to_string()),
        },
        BinanceMarketDataConfigMarket {
            category: Some("perp".to_string()),
            symbol: Some("ETHUSDT".to_string()),
        },
        BinanceMarketDataConfigMarket {
            category: Some("perp".to_string()),
            symbol: Some("MONUSDT".to_string()),
        },
        BinanceMarketDataConfigMarket {
            category: Some("perp".to_string()),
            symbol: Some("SOLUSDT".to_string()),
        },
        BinanceMarketDataConfigMarket {
            category: Some("perp".to_string()),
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
enum BinanceCategory {
    Spot,
    Usdm,
}

impl BinanceCategory {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "usdm" | "usd-m" | "linear" | "perp" | "perps" | "perpetual" | "perpetuals" => {
                Ok(Self::Usdm)
            }
            other => bail!("unsupported Binance category {other}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Usdm => "usdm",
        }
    }

    fn instrument_symbol(self, symbol: &str) -> String {
        match self {
            Self::Spot => symbol.to_string(),
            Self::Usdm => format!("{symbol}P"),
        }
    }
}

#[derive(Clone)]
struct BinanceEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    category: BinanceCategory,
    symbol: String,
    source_sequence: Option<i64>,
    payload: BinancePayload,
}

impl BinanceEvent {
    fn to_avro(self, sequence_number: i64) -> Value {
        let event_type = match &self.payload {
            BinancePayload::Snapshot { .. } => Value::Enum(1, "Snapshot".to_string()),
            BinancePayload::Trade { .. } => Value::Enum(3, "Trade".to_string()),
        };
        let payload = match self.payload {
            BinancePayload::Snapshot { bids, asks } => Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("bids".to_string(), Value::Array(level_values(bids))),
                    ("asks".to_string(), Value::Array(level_values(asks))),
                ])),
            ),
            BinancePayload::Trade {
                side,
                price,
                size,
                trade_id,
                buyer_is_maker,
            } => Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("side".to_string(), side_avro_enum(side)),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
                    ("tradeId".to_string(), Value::String(trade_id)),
                    ("buyerIsMaker".to_string(), Value::Boolean(buyer_is_maker)),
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
            ("symbol".to_string(), Value::String(self.symbol)),
            ("payload".to_string(), payload),
        ])
    }
}

#[derive(Clone)]
enum BinancePayload {
    Snapshot {
        bids: Vec<BinanceLevel>,
        asks: Vec<BinanceLevel>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
        trade_id: String,
        buyer_is_maker: bool,
    },
}

#[derive(Clone, Debug)]
struct BinanceLevel {
    price: f64,
    size: f64,
}

#[derive(Deserialize)]
struct WsCombinedEnvelope {
    stream: String,
    data: JsonValue,
}

#[derive(Deserialize)]
struct WsDepth {
    #[serde(rename = "E", default)]
    event_time_ms: Option<i64>,
    #[serde(rename = "T", default)]
    transaction_time_ms: Option<i64>,
    #[serde(rename = "lastUpdateId", default)]
    last_update_id: Option<i64>,
    #[serde(rename = "u", default)]
    final_update_id: Option<i64>,
    #[serde(rename = "U", default)]
    update_id: Option<i64>,
    #[serde(rename = "bids", alias = "b", default)]
    bids: Vec<[String; 2]>,
    #[serde(rename = "asks", alias = "a", default)]
    asks: Vec<[String; 2]>,
}

#[derive(Deserialize)]
struct WsTrade {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "t")]
    trade_id: i64,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "q")]
    quantity: String,
    #[serde(rename = "T")]
    trade_time_ms: i64,
    #[serde(rename = "m")]
    buyer_is_maker: bool,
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
            "Binance Avro writer",
            "binance-avro-writer",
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
            .context("failed to append Binance Avro row")?;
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
            .context("failed to flush Binance Avro writer")?;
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
            .context("failed to add Binance Avro metadata dataset_kind")?;
        writer
            .add_user_metadata("exchange".to_string(), "binance")
            .context("failed to add Binance Avro metadata exchange")?;
        writer
            .add_user_metadata("category".to_string(), self.market.category.as_str())
            .context("failed to add Binance Avro metadata category")?;
        writer
            .add_user_metadata("symbol".to_string(), self.market.symbol.clone())
            .context("failed to add Binance Avro metadata symbol")?;
        writer
            .add_user_metadata(
                "instrument".to_string(),
                format!(
                    "BINANCE.{}",
                    self.market.category.instrument_symbol(&self.market.symbol)
                ),
            )
            .context("failed to add Binance Avro metadata instrument")?;
        writer
            .add_user_metadata("schema_version".to_string(), "v1")
            .context("failed to add Binance Avro metadata schema_version")?;
        writer
            .add_user_metadata("window_start_ns".to_string(), segment_start_ns.to_string())
            .context("failed to add Binance Avro metadata window_start_ns")?;
        writer
            .add_user_metadata("window_end_ns".to_string(), segment_end_ns.to_string())
            .context("failed to add Binance Avro metadata window_end_ns")?;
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

fn levels_from_ws(values: Vec<[String; 2]>, field: &str) -> Result<Vec<BinanceLevel>> {
    values
        .into_iter()
        .map(|[price, size]| {
            Ok(BinanceLevel {
                price: parse_decimal_f64(&price, field)?,
                size: parse_decimal_f64(&size, field)?,
            })
        })
        .collect()
}

fn level_values(levels: Vec<BinanceLevel>) -> Vec<Value> {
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

fn side_from_buyer_is_maker(buyer_is_maker: bool) -> Side {
    if buyer_is_maker {
        Side::Sell
    } else {
        Side::Buy
    }
}

fn stream_symbol(stream: &str) -> Result<String> {
    let symbol = stream
        .split_once('@')
        .map(|(symbol, _)| symbol)
        .ok_or_else(|| anyhow!("Binance stream missing symbol: {stream}"))?;
    Ok(normalize_symbol(symbol))
}

fn parse_decimal_f64(value: &str, field: &str) -> Result<f64> {
    let parsed = value
        .parse::<f64>()
        .with_context(|| format!("invalid Binance {field}: {value}"))?;
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        bail!("invalid non-finite Binance {field}: {value}");
    }
}

fn timestamp_ms_to_ns(value: i64) -> Result<i64> {
    value
        .checked_mul(1_000_000)
        .ok_or_else(|| anyhow!("Binance timestamp overflows nanoseconds: {value}"))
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
