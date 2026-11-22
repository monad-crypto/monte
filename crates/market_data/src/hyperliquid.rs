use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBookLevel, LiveEnvelopeFields, LiveEnvelopeHeader,
    LiveMarketDataUpdate, LiveSide, new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, WsStr, env_var_any, json_scalar_to_string, now_timestamp_ns,
    parse_decimal_f64, parse_segment_duration_env, timestamp_ms_to_ns,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use algo_mm_venues::hyperliquid::{self, MarketDefinition};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json, value::RawValue};
use std::{collections::HashMap, env, path::PathBuf};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Error as WsError, Message},
};

/// The venue as error messages name it.
const VENUE: &str = "Hyperliquid";
const HYPERLIQUID_DATA_DIR_NAME: &str = "hyperliquid";
const DEFAULT_WS_URL: &str = "wss://api.hyperliquid.xyz/ws";

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    // One writer per venue tree; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    crate::archive_lock::claim(&config.data_dir)?;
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
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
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
                        live_header: LiveEnvelopeHeader::for_market(
                            "HYPERLIQUID",
                            &market.symbol,
                            Some("perp"),
                            &publisher_session_id,
                        ),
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
        // Editing the recorded instruments file adds its new coins.
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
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
                        bail!("Hyperliquid websocket closed");
                    };
                    let received_timestamp_ns = now_timestamp_ns()?;
                    match message.context("Hyperliquid websocket error")? {
                        Message::Text(text) => self.handle_text(&text, received_timestamp_ns)?,
                        Message::Binary(bytes) => {
                            let text = std::str::from_utf8(&bytes)
                                .context("Hyperliquid websocket binary message is not UTF-8")?;
                            self.handle_text(text, received_timestamp_ns)?;
                        }
                        Message::Ping(payload) => {
                            ws.send(Message::Pong(payload)).await.context("failed to send pong")?;
                        }
                        Message::Close(frame) => {
                            bail!("Hyperliquid websocket closed by the venue: {frame:?}")
                        }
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
        let recording_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.coin.clone(),
            MarketRuntime {
                config: market.clone(),
                publisher: self.publisher.clone(),
                live_header: LiveEnvelopeHeader::for_market(
                    "HYPERLIQUID",
                    &market.symbol,
                    Some("perp"),
                    &self.publisher_session_id,
                ),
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

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        let envelope: WsEnvelope = serde_json::from_str(text)
            .with_context(|| format!("bad Hyperliquid message {text}"))?;
        match envelope.channel.as_str() {
            "subscriptionResponse" => Ok(()),
            "l2Book" => self.handle_l2_book(envelope.data(), received_timestamp_ns),
            "bbo" => self.handle_bbo(envelope.data(), received_timestamp_ns),
            "trades" => self.handle_trades(envelope.data(), received_timestamp_ns),
            _ => Ok(()),
        }
    }

    fn handle_l2_book(&mut self, data: &str, received_timestamp_ns: i64) -> Result<()> {
        let data: WsL2Book =
            serde_json::from_str(data).context("failed to decode Hyperliquid l2Book")?;
        let Some(market) = self.markets.get_mut(data.coin.as_str()) else {
            return Ok(());
        };
        let timestamp_ns = timestamp_ms_to_ns(VENUE, data.time)?;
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

    fn handle_bbo(&mut self, data: &str, received_timestamp_ns: i64) -> Result<()> {
        let data: WsBbo = serde_json::from_str(data).context("failed to decode Hyperliquid bbo")?;
        let Some(market) = self.markets.get_mut(data.coin.as_str()) else {
            return Ok(());
        };
        let timestamp_ns = timestamp_ms_to_ns(VENUE, data.time)?;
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

    fn handle_trades(&mut self, data: &str, received_timestamp_ns: i64) -> Result<()> {
        let trades: Vec<WsTrade> =
            serde_json::from_str(data).context("failed to decode Hyperliquid trades")?;
        for trade in trades {
            let Some(market) = self.markets.get_mut(trade.coin.as_str()) else {
                continue;
            };
            let timestamp_ns = timestamp_ms_to_ns(VENUE, trade.time)?;
            if timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            let event = HyperliquidEvent {
                timestamp_ns,
                received_timestamp_ns,
                payload: HyperliquidPayload::Trade {
                    side: Side::from_hyperliquid_code(&trade.side)?,
                    price: parse_decimal_f64(VENUE, &trade.price, "trade px")?,
                    size: parse_decimal_f64(VENUE, &trade.size, "trade sz")?,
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
    live_header: LiveEnvelopeHeader,
    writer: BackgroundAvroWriter,
    sequence_number: i64,
}

impl MarketRuntime {
    fn append_event(&mut self, event: HyperliquidEvent) -> Result<()> {
        let sequence_number = self.sequence_number;
        self.sequence_number += 1;
        // Publish first: building and queueing the archive row takes about as
        // long as everything before it, and the live stream should not wait
        // on it.
        self.publish_live_event(event.clone(), sequence_number);
        // Files segment on receive time, the clock a live strategy ran on.
        let timestamp_ns = event.received_timestamp_ns;
        let value = event.to_avro(sequence_number);
        self.writer.append(timestamp_ns, value)
    }

    fn publish_live_event(&self, event: HyperliquidEvent, sequence_number: i64) {
        let fields = LiveEnvelopeFields::new(
            sequence_number,
            event.timestamp_ns,
            event.received_timestamp_ns,
        );
        let updates = match event.payload {
            HyperliquidPayload::L2Book { bids, asks } => vec![LiveMarketDataUpdate::BookSnapshot {
                bids: bids.into_iter().map(HyperliquidLevel::live).collect(),
                asks: asks.into_iter().map(HyperliquidLevel::live).collect(),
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
        self.publisher.publish(&self.live_header, fields, &updates);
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
    /// The recorder's settings, with the definition of every coin its recorded
    /// instruments file lists, looked up on the info API. The config watcher
    /// re-runs this whenever that file changes.
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let coins = recorded_coins()?;
        let ws_url = env_var_any(&["HYPERLIQUID_WS_URL", "WS_URL"])
            .unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let info_url = env_var_any(&["HYPERLIQUID_INFO_URL"])
            .unwrap_or_else(|| hyperliquid::DEFAULT_INFO_URL.to_string());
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
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = env::var("INITIAL_LOOKBACK_SECONDS")
            .ok()
            .map(|value| {
                let secs: u64 = value.parse().context("invalid INITIAL_LOOKBACK_SECONDS")?;
                Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
            })
            .transpose()?
            .unwrap_or_else(|| Duration::from_secs(5));
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .context("failed to build the Hyperliquid info client")?;
        let markets = hyperliquid::fetch_definitions(&http, &info_url, &coins)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded Hyperliquid coins")?
            .into_iter()
            .map(MarketConfig::new)
            .collect::<Result<Vec<_>>>()?;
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

/// One entry of the recorded instruments file: a coin as Hyperliquid spells
/// it, `MON`, `xyz:ANT`, or `@107`. The instrument ID comes from the naming
/// rule in `algo_mm_venues::hyperliquid`, never from the host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedCoin {
    coin: String,
}

fn recorded_coins() -> Result<Vec<String>> {
    let mut coins = Vec::new();
    for RecordedCoin { coin } in load_recorded::<RecordedCoin>()? {
        ensure!(
            !coin.is_empty() && coin.trim() == coin,
            "invalid Hyperliquid coin {coin:?}"
        );
        ensure!(
            !coins.contains(&coin),
            "Hyperliquid coin {coin} is listed twice"
        );
        coins.push(coin);
    }
    Ok(coins)
}

#[derive(Clone)]
struct MarketConfig {
    coin: String,
    symbol: String,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    definition_json: String,
}

impl MarketConfig {
    fn new(definition: MarketDefinition) -> Result<Self> {
        Ok(Self {
            coin: definition.coin.clone(),
            symbol: definition.symbol().to_owned(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode a Hyperliquid market definition")?,
        })
    }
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
    fn from_ws(value: &WsLevel<'_>) -> Result<Self> {
        Ok(Self {
            price: parse_decimal_f64(VENUE, &value.price, "level px")?,
            size: parse_decimal_f64(VENUE, &value.size, "level sz")?,
            num_orders: value.num_orders,
        })
    }

    fn live(self) -> LiveBookLevel {
        LiveBookLevel::new(self.price, self.size)
            .with_order_count(u32::try_from(self.num_orders).ok())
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
struct WsEnvelope<'a> {
    channel: String,
    /// Decoded once the channel says what it holds.
    #[serde(default, borrow)]
    data: Option<&'a RawValue>,
}

impl WsEnvelope<'_> {
    /// The data's text, `null` when absent.
    fn data(&self) -> &str {
        self.data.map_or("null", RawValue::get)
    }
}

#[derive(Deserialize)]
struct WsL2Book<'a> {
    coin: String,
    time: i64,
    #[serde(borrow)]
    levels: Vec<Vec<WsLevel<'a>>>,
}

#[derive(Clone, Deserialize)]
struct WsBbo<'a> {
    coin: String,
    time: i64,
    #[serde(borrow)]
    bbo: Vec<Option<WsLevel<'a>>>,
}

#[derive(Clone, Deserialize)]
struct WsLevel<'a> {
    #[serde(rename = "px", borrow)]
    price: WsStr<'a>,
    #[serde(rename = "sz", borrow)]
    size: WsStr<'a>,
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

/// One background rotating writer for a Hyperliquid market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "hyperliquid-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join("events"),
            market_dir: market.coin.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "hyperliquid".to_string()),
                ("coin".to_string(), market.coin.clone()),
                ("market_symbol".to_string(), market.symbol.clone()),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Hyperliquid",
        },
    )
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

#[cfg(test)]
#[path = "hyperliquid_tests.rs"]
mod tests;
