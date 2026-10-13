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
use chrono::{DateTime, Datelike, TimeZone, Utc};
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

const COINBASE_DATA_DIR_NAME: &str = "coinbase";
const DEFAULT_WS_URL: &str = "wss://advanced-trade-ws.coinbase.com";

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/coinbase_market_event.avsc"))
            .context("failed to parse Coinbase Avro schema")?,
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
        let publisher = BestEffortNatsPublisher::from_env("coinbase-market-data-writer");
        let publisher_session_id = new_publisher_session_id("coinbase");
        let markets = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.product_id.clone(),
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

        let product_ids = self
            .config
            .markets
            .iter()
            .map(|market| market.product_id.clone())
            .collect::<Vec<_>>();
        for channel in ["level2", "market_trades"] {
            ws.send(Message::Text(
                json!({
                    "type": "subscribe",
                    "product_ids": product_ids,
                    "channel": channel,
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to subscribe Coinbase {channel}"))?;
        }
        ws.send(Message::Text(
            json!({
                "type": "subscribe",
                "channel": "heartbeats",
            })
            .to_string()
            .into(),
        ))
        .await
        .context("failed to subscribe Coinbase heartbeats")?;

        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut rotate_tick = tokio::time::interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut config_refresh = spawn_config_watcher(
            &["COINBASE_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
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
                        bail!("Coinbase websocket closed");
                    };
                    match message.context("Coinbase websocket error")? {
                        Message::Text(text) => self.handle_text(&text)?,
                        Message::Binary(bytes) => {
                            let text = std::str::from_utf8(&bytes)
                                .context("Coinbase websocket binary message is not UTF-8")?;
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
                "Coinbase websocket URL changed; restart required to apply connection settings"
            );
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| !self.markets.contains_key(&market.product_id))
            .cloned()
            .collect::<Vec<_>>();
        if !new_markets.is_empty() {
            self.subscribe_markets(ws, &new_markets).await?;
            for market in new_markets {
                self.add_market(&new_config, market.clone())?;
                eprintln!("hot-added Coinbase market {}", market.product_id);
            }
        }
        self.config = new_config;
        Ok(())
    }

    async fn subscribe_markets<S>(&self, ws: &mut S, markets: &[MarketConfig]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let product_ids = markets
            .iter()
            .map(|market| market.product_id.clone())
            .collect::<Vec<_>>();
        for channel in ["level2", "market_trades"] {
            ws.send(Message::Text(
                json!({
                    "type": "subscribe",
                    "product_ids": product_ids,
                    "channel": channel,
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to subscribe Coinbase {channel}"))?;
        }
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let capture_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.product_id.clone(),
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
            serde_json::from_str(text).with_context(|| format!("bad Coinbase message {text}"))?;
        if message.get("type").and_then(JsonValue::as_str) == Some("error") {
            bail!("Coinbase websocket error: {text}");
        }
        let envelope: WsEnvelope = serde_json::from_value(message)
            .with_context(|| format!("failed to decode Coinbase envelope {text}"))?;
        match envelope.channel.as_str() {
            "subscriptions" | "heartbeats" => Ok(()),
            "l2_data" | "level2" => self.handle_l2_events(envelope),
            "market_trades" => self.handle_market_trade_events(envelope),
            _ => Ok(()),
        }
    }

    fn handle_l2_events(&mut self, envelope: WsEnvelope) -> Result<()> {
        let received_timestamp_ns = now_timestamp_ns()?;
        let envelope_timestamp_ns = envelope
            .timestamp
            .as_deref()
            .map(parse_coinbase_time_ns)
            .transpose()?;
        for raw_event in envelope.events {
            let l2_event: WsL2Event = serde_json::from_value(raw_event)
                .context("failed to decode Coinbase level2 event")?;
            let product_id = normalize_product_id(&l2_event.product_id);
            let Some(market) = self.markets.get_mut(&product_id) else {
                continue;
            };
            match l2_event.event_type.as_str() {
                "snapshot" => {
                    let timestamp_ns = envelope_timestamp_ns.unwrap_or(received_timestamp_ns);
                    if timestamp_ns < self.min_event_timestamp_ns {
                        continue;
                    }
                    let (bids, asks) = coinbase_snapshot_levels(l2_event.updates)?;
                    market.append_event(CoinbaseEvent {
                        timestamp_ns,
                        received_timestamp_ns,
                        product_id,
                        source_sequence: envelope.sequence_num,
                        payload: CoinbasePayload::Snapshot { bids, asks },
                    })?;
                }
                "update" => {
                    let timestamp_ns = coinbase_l2_update_timestamp_ns(
                        &l2_event.updates,
                        envelope_timestamp_ns.unwrap_or(received_timestamp_ns),
                    )?;
                    if timestamp_ns < self.min_event_timestamp_ns {
                        continue;
                    }
                    market.append_event(CoinbaseEvent {
                        timestamp_ns,
                        received_timestamp_ns,
                        product_id,
                        source_sequence: envelope.sequence_num,
                        payload: CoinbasePayload::L2Update {
                            changes: l2_event
                                .updates
                                .into_iter()
                                .map(CoinbaseLevelChange::from_l2_update)
                                .collect::<Result<Vec<_>>>()?,
                        },
                    })?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn handle_market_trade_events(&mut self, envelope: WsEnvelope) -> Result<()> {
        let received_timestamp_ns = now_timestamp_ns()?;
        for raw_event in envelope.events {
            let trade_event: WsMarketTradesEvent = serde_json::from_value(raw_event)
                .context("failed to decode Coinbase market_trades event")?;
            if trade_event.event_type != "update" {
                continue;
            }
            for trade in trade_event.trades {
                let product_id = normalize_product_id(&trade.product_id);
                let Some(market) = self.markets.get_mut(&product_id) else {
                    continue;
                };
                let timestamp_ns = parse_coinbase_time_ns(&trade.time)?;
                if timestamp_ns < self.min_event_timestamp_ns {
                    continue;
                }
                market.append_event(CoinbaseEvent {
                    timestamp_ns,
                    received_timestamp_ns,
                    product_id,
                    source_sequence: envelope.sequence_num,
                    payload: CoinbasePayload::Trade {
                        // Coinbase market_trades.side is the maker/resting side.
                        // The historical replay layer inverts it when producing
                        // normalized TradeUpdate values.
                        side: side_from_coinbase_code(&trade.side)?,
                        price: parse_decimal_f64(&trade.price, "market trade price")?,
                        size: parse_decimal_f64(&trade.size, "market trade size")?,
                        trade_id: trade.trade_id,
                    },
                })?;
            }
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
    fn append_event(&mut self, event: CoinbaseEvent) -> Result<()> {
        let sequence_number = self.sequence_number;
        self.sequence_number += 1;
        let timestamp_ns = event.timestamp_ns;
        let live_event = event.clone();
        let value = event.to_avro(sequence_number);
        self.writer.append(timestamp_ns, value)?;
        self.publish_live_event(live_event, sequence_number);
        Ok(())
    }

    fn publish_live_event(&self, event: CoinbaseEvent, sequence_number: i64) {
        let meta = LiveEnvelopeMeta::new(
            "COINBASE",
            self.config.symbol.clone(),
            sequence_number,
            &self.publisher_session_id,
            event.timestamp_ns,
            event.received_timestamp_ns,
        )
        .with_market_type("spot")
        .with_source_sequence(event.source_sequence);
        let updates = match event.payload {
            CoinbasePayload::Snapshot { bids, asks } => {
                vec![LiveMarketDataUpdate::BookSnapshot {
                    bids: bids
                        .into_iter()
                        .map(|level| LiveBookLevel::new(level.price, level.size))
                        .collect(),
                    asks: asks
                        .into_iter()
                        .map(|level| LiveBookLevel::new(level.price, level.size))
                        .collect(),
                }]
            }
            CoinbasePayload::L2Update { changes } => changes
                .into_iter()
                .map(|change| LiveMarketDataUpdate::BookDelta {
                    side: change.side.into(),
                    price: change.price,
                    qty_before: None,
                    qty_after: change.size,
                    level: None,
                })
                .collect(),
            CoinbasePayload::Trade {
                side,
                price,
                size,
                trade_id,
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
        let config_file = CoinbaseMarketDataConfigFile::load_from_env()?;
        let ws_url = env_var_any(&["COINBASE_WS_URL", "WS_URL"])
            .or(config_file.websocket_url.clone())
            .unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let data_dir = market_data_root.join(COINBASE_DATA_DIR_NAME);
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
            bail!("Coinbase config must contain at least one market");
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
struct CoinbaseMarketDataConfigFile {
    #[serde(default)]
    websocket_url: Option<String>,
    #[serde(default)]
    markets: Vec<CoinbaseMarketDataConfigMarket>,
}

impl CoinbaseMarketDataConfigFile {
    fn load_from_env() -> Result<Self> {
        let Some(path) =
            env_var_any(&["COINBASE_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"]).map(PathBuf::from)
        else {
            return Ok(Self {
                websocket_url: None,
                markets: vec![
                    CoinbaseMarketDataConfigMarket {
                        product_id: Some("MON-USD".to_string()),
                        symbol: Some("MONUSD".to_string()),
                    },
                    CoinbaseMarketDataConfigMarket {
                        product_id: Some("BTC-USD".to_string()),
                        symbol: Some("BTCUSD".to_string()),
                    },
                    CoinbaseMarketDataConfigMarket {
                        product_id: Some("ETH-USD".to_string()),
                        symbol: Some("ETHUSD".to_string()),
                    },
                    CoinbaseMarketDataConfigMarket {
                        product_id: Some("SOL-USD".to_string()),
                        symbol: Some("SOLUSD".to_string()),
                    },
                    CoinbaseMarketDataConfigMarket {
                        product_id: Some("HYPE-USD".to_string()),
                        symbol: Some("HYPEUSD".to_string()),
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
struct CoinbaseMarketDataConfigMarket {
    #[serde(default, alias = "productId")]
    product_id: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone)]
struct MarketConfig {
    product_id: String,
    symbol: String,
}

fn parse_markets(config: CoinbaseMarketDataConfigFile) -> Result<Vec<MarketConfig>> {
    config
        .markets
        .into_iter()
        .filter_map(|market| {
            let product_id = market
                .product_id
                .clone()
                .or_else(|| market.symbol.as_deref().map(product_id_from_symbol))?;
            let symbol = market
                .symbol
                .unwrap_or_else(|| normalize_symbol(&product_id));
            Some(Ok(MarketConfig {
                product_id: normalize_product_id(&product_id),
                symbol: normalize_symbol(&symbol),
            }))
        })
        .collect()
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
struct CoinbaseEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    product_id: String,
    source_sequence: Option<i64>,
    payload: CoinbasePayload,
}

impl CoinbaseEvent {
    fn to_avro(self, sequence_number: i64) -> Value {
        let event_type = match &self.payload {
            CoinbasePayload::Snapshot { .. } => Value::Enum(1, "Snapshot".to_string()),
            CoinbasePayload::L2Update { .. } => Value::Enum(2, "L2Update".to_string()),
            CoinbasePayload::Trade { .. } => Value::Enum(3, "Trade".to_string()),
        };
        let payload = match self.payload {
            CoinbasePayload::Snapshot { bids, asks } => Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("bids".to_string(), Value::Array(level_values(bids))),
                    ("asks".to_string(), Value::Array(level_values(asks))),
                ])),
            ),
            CoinbasePayload::L2Update { changes } => Value::Union(
                1,
                Box::new(Value::Record(vec![(
                    "changes".to_string(),
                    Value::Array(level_change_values(changes)),
                )])),
            ),
            CoinbasePayload::Trade {
                side,
                price,
                size,
                trade_id,
            } => Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("side".to_string(), side_avro_enum(side)),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
                    ("tradeId".to_string(), Value::String(trade_id)),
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
            ("productId".to_string(), Value::String(self.product_id)),
            ("payload".to_string(), payload),
        ])
    }
}

#[derive(Clone)]
enum CoinbasePayload {
    Snapshot {
        bids: Vec<CoinbaseLevel>,
        asks: Vec<CoinbaseLevel>,
    },
    L2Update {
        changes: Vec<CoinbaseLevelChange>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
        trade_id: String,
    },
}

#[derive(Clone, Debug)]
struct CoinbaseLevel {
    price: f64,
    size: f64,
}

impl CoinbaseLevel {
    fn from_l2_update(value: WsL2LevelUpdate) -> Result<Self> {
        Ok(Self {
            price: parse_decimal_f64(&value.price_level, "level2 price_level")?,
            size: parse_decimal_f64(&value.new_quantity, "level2 new_quantity")?,
        })
    }
}

#[derive(Clone, Debug)]
struct CoinbaseLevelChange {
    side: Side,
    price: f64,
    size: f64,
}

impl CoinbaseLevelChange {
    fn from_l2_update(value: WsL2LevelUpdate) -> Result<Self> {
        Ok(Self {
            side: side_from_coinbase_l2_code(&value.side)?,
            price: parse_decimal_f64(&value.price_level, "level2 price_level")?,
            size: parse_decimal_f64(&value.new_quantity, "level2 new_quantity")?,
        })
    }
}

#[derive(Deserialize)]
struct WsEnvelope {
    channel: String,
    #[serde(default)]
    timestamp: Option<String>,
    #[serde(default)]
    sequence_num: Option<i64>,
    #[serde(default)]
    events: Vec<JsonValue>,
}

#[derive(Deserialize)]
struct WsL2Event {
    #[serde(rename = "type")]
    event_type: String,
    product_id: String,
    #[serde(default)]
    updates: Vec<WsL2LevelUpdate>,
}

#[derive(Clone, Deserialize)]
struct WsL2LevelUpdate {
    side: String,
    #[serde(default)]
    event_time: Option<String>,
    price_level: String,
    new_quantity: String,
}

#[derive(Deserialize)]
struct WsMarketTradesEvent {
    #[serde(rename = "type")]
    event_type: String,
    #[serde(default)]
    trades: Vec<WsMarketTrade>,
}

#[derive(Deserialize)]
struct WsMarketTrade {
    trade_id: String,
    product_id: String,
    price: String,
    size: String,
    side: String,
    time: String,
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
            "Coinbase Avro writer",
            "coinbase-avro-writer",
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
            .context("failed to append Coinbase Avro row")?;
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
            .context("failed to flush Coinbase Avro writer")?;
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
            .context("failed to add Coinbase Avro metadata dataset_kind")?;
        writer
            .add_user_metadata("exchange".to_string(), "coinbase")
            .context("failed to add Coinbase Avro metadata exchange")?;
        writer
            .add_user_metadata("product_id".to_string(), self.market.product_id.clone())
            .context("failed to add Coinbase Avro metadata product_id")?;
        writer
            .add_user_metadata("market_symbol".to_string(), self.market.symbol.clone())
            .context("failed to add Coinbase Avro metadata market_symbol")?;
        writer
            .add_user_metadata("schema_version".to_string(), "v1")
            .context("failed to add Coinbase Avro metadata schema_version")?;
        writer
            .add_user_metadata("window_start_ns".to_string(), segment_start_ns.to_string())
            .context("failed to add Coinbase Avro metadata window_start_ns")?;
        writer
            .add_user_metadata("window_end_ns".to_string(), segment_end_ns.to_string())
            .context("failed to add Coinbase Avro metadata window_end_ns")?;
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
            &self.market.product_id,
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

fn level_values(levels: Vec<CoinbaseLevel>) -> Vec<Value> {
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

fn level_change_values(changes: Vec<CoinbaseLevelChange>) -> Vec<Value> {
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

fn side_from_coinbase_code(value: &str) -> Result<Side> {
    match value.trim().to_ascii_lowercase().as_str() {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        other => bail!("unsupported Coinbase side {other}"),
    }
}

fn side_from_coinbase_l2_code(value: &str) -> Result<Side> {
    match value.trim().to_ascii_lowercase().as_str() {
        "bid" | "buy" => Ok(Side::Buy),
        "ask" | "offer" | "sell" => Ok(Side::Sell),
        other => bail!("unsupported Coinbase level2 side {other}"),
    }
}

fn coinbase_snapshot_levels(
    updates: Vec<WsL2LevelUpdate>,
) -> Result<(Vec<CoinbaseLevel>, Vec<CoinbaseLevel>)> {
    let mut bids = Vec::new();
    let mut asks = Vec::new();
    for update in updates {
        let side = side_from_coinbase_l2_code(&update.side)?;
        let level = CoinbaseLevel::from_l2_update(update)?;
        match side {
            Side::Buy => bids.push(level),
            Side::Sell => asks.push(level),
        }
    }
    Ok((bids, asks))
}

fn coinbase_l2_update_timestamp_ns(updates: &[WsL2LevelUpdate], fallback_ns: i64) -> Result<i64> {
    let mut timestamp_ns = fallback_ns;
    for update in updates {
        let Some(event_time) = update.event_time.as_deref() else {
            continue;
        };
        let update_timestamp_ns = parse_coinbase_time_ns(event_time)?;
        if update_timestamp_ns > timestamp_ns {
            timestamp_ns = update_timestamp_ns;
        }
    }
    Ok(timestamp_ns)
}

fn parse_decimal_f64(value: &str, field: &str) -> Result<f64> {
    let parsed = value
        .parse::<f64>()
        .with_context(|| format!("invalid Coinbase {field}: {value}"))?;
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        bail!("invalid non-finite Coinbase {field}: {value}");
    }
}

fn parse_coinbase_time_ns(value: &str) -> Result<i64> {
    DateTime::parse_from_rfc3339(value)
        .with_context(|| format!("invalid Coinbase timestamp {value}"))?
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("Coinbase timestamp out of range: {value}"))
}

fn now_timestamp_ns() -> Result<i64> {
    Utc::now()
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("current timestamp out of range"))
}

fn market_window_dir(base_dir: &Path, product_id: &str, timestamp_ns: i64) -> PathBuf {
    let dt = Utc.timestamp_nanos(timestamp_ns);
    base_dir
        .join(product_id)
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
}

fn normalize_product_id(value: &str) -> String {
    value.trim().replace('/', "-").to_ascii_uppercase()
}

fn normalize_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

fn product_id_from_symbol(value: &str) -> String {
    let normalized = value.trim().replace('/', "-").to_ascii_uppercase();
    if normalized.contains('-') {
        return normalized;
    }

    for quote in ["USDC", "USDT", "USD", "BTC", "ETH", "EUR", "GBP"] {
        if let Some(base) = normalized.strip_suffix(quote) {
            if !base.is_empty() {
                return format!("{base}-{quote}");
            }
        }
    }
    normalized
}

fn env_var_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| env::var(key).ok())
}
