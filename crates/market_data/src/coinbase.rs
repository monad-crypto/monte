use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate,
    new_publisher_session_id,
};
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, env_var_any, now_timestamp_ns, optional_long_value,
    parse_decimal_f64, parse_segment_duration_env, side_avro_enum,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use algo_mm_core::Side;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Schema, types::Value};
use chrono::DateTime;
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::{
    collections::HashMap,
    env,
    fs::{self},
    path::PathBuf,
};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Error as WsError, Message},
};

/// The venue as error messages name it.
const VENUE: &str = "Coinbase";
const COINBASE_DATA_DIR_NAME: &str = "coinbase";
const DEFAULT_WS_URL: &str = "wss://advanced-trade-ws.coinbase.com";

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    // One writer per venue tree; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    crate::archive_lock::claim(&config.data_dir)?;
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
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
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
                        writer: new_background(
                            schema,
                            config.avro_codec.codec(),
                            config.data_dir.clone(),
                            market,
                            recording_start_ns,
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
        let mut shutdown = ShutdownSignal::new()?;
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
                _ = shutdown.recv() => break,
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
        let recording_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.product_id.clone(),
            MarketRuntime {
                config: market.clone(),
                publisher: self.publisher.clone(),
                publisher_session_id: self.publisher_session_id.clone(),
                writer: new_background(
                    self.schema,
                    config.avro_codec.codec(),
                    config.data_dir.clone(),
                    &market,
                    recording_start_ns,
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
                        // Replay and the live stream invert it to the aggressor
                        // side.
                        side: side_from_coinbase_code(&trade.side)?,
                        price: parse_decimal_f64(VENUE, &trade.price, "market trade price")?,
                        size: parse_decimal_f64(VENUE, &trade.size, "market trade size")?,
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
        // Files segment on receive time, the clock a live strategy ran on.
        let timestamp_ns = event.received_timestamp_ns;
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
        self.publisher
            .publish_envelope(meta, live_updates(event.payload));
    }
}

fn live_updates(payload: CoinbasePayload) -> Vec<LiveMarketDataUpdate> {
    match payload {
        CoinbasePayload::Snapshot { bids, asks } => {
            vec![LiveMarketDataUpdate::BookSnapshot {
                recorder: false,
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
            // Live trades carry the aggressor side, as replay's do.
            side: aggressor_side_from_maker_side(side).into(),
            price,
            quantity: size,
            trade_id: Some(trade_id),
        }],
    }
}

/// Coinbase `market_trades.side` is the maker side; the aggressor is the
/// other one.
pub(crate) fn aggressor_side_from_maker_side(maker_side: Side) -> Side {
    match maker_side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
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
        crate::avro_files::require_segment_spool()?;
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
        let avro_codec = AvroCodecChoice::from_env()?;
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
            price: parse_decimal_f64(VENUE, &value.price_level, "level2 price_level")?,
            size: parse_decimal_f64(VENUE, &value.new_quantity, "level2 new_quantity")?,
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
            price: parse_decimal_f64(VENUE, &value.price_level, "level2 price_level")?,
            size: parse_decimal_f64(VENUE, &value.new_quantity, "level2 new_quantity")?,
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

/// One background rotating writer for a Coinbase market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "coinbase-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join("events"),
            market_dir: market.product_id.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "coinbase".to_string()),
                ("product_id".to_string(), market.product_id.clone()),
                ("market_symbol".to_string(), market.symbol.clone()),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Coinbase",
        },
    )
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

fn parse_coinbase_time_ns(value: &str) -> Result<i64> {
    DateTime::parse_from_rfc3339(value)
        .with_context(|| format!("invalid Coinbase timestamp {value}"))?
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("Coinbase timestamp out of range: {value}"))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reloading_config_does_not_reclaim_the_archive() {
        crate::test_env::assert_reload_keeps_the_archive(
            "coinbase",
            &["COINBASE_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
            || Config::from_env().map(|config| config.data_dir),
        );
    }

    #[test]
    fn live_trade_carries_the_aggressor_side() {
        // A sell-side maker was lifted: the aggressor bought.
        let updates = live_updates(CoinbasePayload::Trade {
            side: Side::Sell,
            price: 100.0,
            size: 2.0,
            trade_id: "1".to_string(),
        });
        assert_eq!(
            updates,
            vec![LiveMarketDataUpdate::Trade {
                side: crate::live_publish::LiveSide::Buy,
                price: 100.0,
                quantity: 2.0,
                trade_id: Some("1".to_string()),
            }]
        );
    }

    fn sample_events() -> Vec<CoinbaseEvent> {
        vec![
            CoinbaseEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                product_id: "MON-USD".to_string(),
                source_sequence: Some(42),
                payload: CoinbasePayload::Snapshot {
                    bids: vec![
                        CoinbaseLevel {
                            price: 100.0,
                            size: 2.0,
                        },
                        CoinbaseLevel {
                            price: 99.5,
                            size: 0.25,
                        },
                    ],
                    asks: vec![
                        CoinbaseLevel {
                            price: 100.0,
                            size: 2.0,
                        },
                        CoinbaseLevel {
                            price: 99.5,
                            size: 0.25,
                        },
                    ],
                },
            },
            CoinbaseEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                product_id: "MON-USD".to_string(),
                source_sequence: Some(42),
                payload: CoinbasePayload::L2Update {
                    changes: vec![
                        CoinbaseLevelChange {
                            side: Side::Buy,
                            price: 100.0,
                            size: 0.0,
                        },
                        CoinbaseLevelChange {
                            side: Side::Sell,
                            price: 101.0,
                            size: 3.5,
                        },
                    ],
                },
            },
            CoinbaseEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                product_id: "MON-USD".to_string(),
                source_sequence: Some(42),
                payload: CoinbasePayload::Trade {
                    side: Side::Sell,
                    price: 100.5,
                    size: 1.5,
                    trade_id: "t1".to_string(),
                },
            },
        ]
    }

    #[test]
    fn recorded_events_match_the_schema() {
        let schema =
            Schema::parse_str(include_str!("../schemas/coinbase_market_event.avsc")).unwrap();
        for (sequence_number, event) in sample_events().into_iter().enumerate() {
            let value = event.to_avro(sequence_number as i64);
            assert!(value.validate(&schema), "{value:?}");
        }
    }
}
