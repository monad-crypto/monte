use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, LiveMarketDataUpdate,
    live_updates_from_market_data_updates, new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, WsStr, env_var_any, initial_lookback_env,
    json_scalar_to_string, market_data_root_env, now_timestamp_ns, parse_decimal_f64,
    parse_segment_duration_env, rest_client, run_seconds_env, timestamp_ms_to_ns,
};
use crate::recorder_websocket::{ReadyFrames, connect_websocket};
use crate::replay::hyperliquid::{
    HyperliquidBookState, HyperliquidLevel as NormalizedLevel, HyperliquidRawEvent,
    HyperliquidRawEventKind,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use algo_mm_core::InstrumentId;
use algo_mm_venues::hyperliquid::{self, MarketDefinition};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json, value::RawValue};
use std::{collections::HashMap, path::PathBuf};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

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
                        instrument: market.instrument(),
                        book: HyperliquidBookState::default(),
                        live: LiveBatcher::new(
                            publisher.clone(),
                            LiveEnvelopeHeader::for_market(
                                "HYPERLIQUID",
                                &market.symbol,
                                Some("perp"),
                                &publisher_session_id,
                            ),
                        ),
                        writer: new_background(
                            schema,
                            config.avro_codec.codec(),
                            config.data_dir.clone(),
                            market,
                            recording_start_ns,
                            config.segment_duration,
                        )?,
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
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let (mut ws, receive_clock) = connect_websocket(&self.config.ws_url)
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
                    // Take every frame that is ready before publishing, so the
                    // frames of one socket read go out as one envelope per market.
                    let mut ready = ReadyFrames::new();
                    let mut frame = (message, receive_clock.last_read_ns());
                    loop {
                        let (message, received_timestamp_ns) = frame;
                        let Some(message) = message else {
                            bail!("Hyperliquid websocket closed");
                        };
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
                        let Some(next) = ready.next(&mut ws, &receive_clock) else {
                            break;
                        };
                        frame = (next.message, next.received_ns);
                    }
                }
            }
            // Publish what the frames, timers and snapshots just handled gathered.
            self.flush_live()?;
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
                instrument: market.instrument(),
                book: HyperliquidBookState::default(),
                live: LiveBatcher::new(
                    self.publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        "HYPERLIQUID",
                        &market.symbol,
                        Some("perp"),
                        &self.publisher_session_id,
                    ),
                ),
                writer: new_background(
                    self.schema,
                    config.avro_codec.codec(),
                    config.data_dir.clone(),
                    &market,
                    recording_start_ns,
                    config.segment_duration,
                )?,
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

    /// Publishes every market's gathered live envelope, then queues the
    /// archive rows held for it.
    fn flush_live(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.live.flush();
            market.writer.release()?;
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
        // Unlike trades, book snapshots are not dropped as older than the
        // lookback: a quiet market's initial l2Book may carry an older venue
        // timestamp, and dropping it leaves the book unseeded.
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
        // Unlike trades, bbo updates are not dropped as older than the
        // lookback: a consumer applies each update to the book the records
        // before it built.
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
    /// The instrument ID the live stream's updates name.
    instrument: InstrumentId,
    /// The book as replay builds it, so the live stream publishes every
    /// change a replayed book shows, `bbo` corrections included.
    book: HyperliquidBookState,
    /// The live envelope the events of the current socket read gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    fn append_event(&mut self, event: HyperliquidEvent) -> Result<()> {
        // Batch for the live stream first: it should not wait on the archive.
        let sequence_number = self.publish_live_event(&event);
        // Files segment on receive time, the clock a live strategy ran on.
        let timestamp_ns = event.received_timestamp_ns;
        // The writer thread builds the row: this thread reads the next
        // message once it returns.
        // Held until the envelope is published (`flush_live`): queueing
        // it wakes the writer thread, which the live stream must not wait on.
        self.writer
            .hold_with(timestamp_ns, move || event.to_avro(sequence_number));
        Ok(())
    }

    /// Adds `event`'s live updates to the envelope of its socket read and
    /// returns the envelope's sequence number, which its archive row records.
    /// A message that changes nothing, such as a `bbo` repeating the top,
    /// still joins it with no updates.
    fn publish_live_event(&mut self, event: &HyperliquidEvent) -> i64 {
        let updates = self.live_updates(event);
        self.live.add(
            event.timestamp_ns,
            event.received_timestamp_ns,
            None,
            updates,
        )
    }

    /// The updates replay builds from `event`, through the same normalizer
    /// and on the same clock (receive time), so a live book changes on every
    /// `bbo` a replayed one does.
    fn live_updates(&mut self, event: &HyperliquidEvent) -> Vec<LiveMarketDataUpdate> {
        let normalized = HyperliquidRawEvent {
            timestamp_ns: event.received_timestamp_ns,
            venue_timestamp_ns: crate::replay::venue_time(
                event.timestamp_ns,
                event.received_timestamp_ns,
            ),
            kind: event.payload.normalized_kind(),
        };
        match self
            .book
            .apply_to_updates(normalized, self.instrument.clone())
        {
            Ok(updates) => live_updates_from_market_data_updates(updates),
            Err(error) => {
                eprintln!("{error:#}");
                vec![LiveMarketDataUpdate::Status {
                    message: format!("{error:#}"),
                }]
            }
        }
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
        let market_data_root = market_data_root_env();
        let data_dir = market_data_root.join(HYPERLIQUID_DATA_DIR_NAME);
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = initial_lookback_env()?;
        let http = rest_client("the Hyperliquid info client")?;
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
    /// `HYPERLIQUID.<symbol>`, as the market's definition names it.
    instrument: String,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    definition_json: String,
}

impl MarketConfig {
    fn new(definition: MarketDefinition) -> Result<Self> {
        Ok(Self {
            coin: definition.coin.clone(),
            symbol: definition.symbol().to_owned(),
            instrument: definition.instrument.clone(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode a Hyperliquid market definition")?,
        })
    }

    fn instrument(&self) -> InstrumentId {
        InstrumentId::from(self.instrument.as_str())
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

impl HyperliquidPayload {
    /// The payload as replay reads it back from the archive.
    fn normalized_kind(&self) -> HyperliquidRawEventKind {
        match self {
            Self::L2Book { bids, asks } => HyperliquidRawEventKind::L2Book {
                bids: bids.iter().map(HyperliquidLevel::normalized).collect(),
                asks: asks.iter().map(HyperliquidLevel::normalized).collect(),
            },
            Self::Bbo { bid, ask } => HyperliquidRawEventKind::Bbo {
                bid: bid.as_ref().map(HyperliquidLevel::normalized),
                ask: ask.as_ref().map(HyperliquidLevel::normalized),
            },
            Self::Trade {
                side, price, size, ..
            } => HyperliquidRawEventKind::Trade {
                side: side.core(),
                price: *price,
                size: *size,
            },
        }
    }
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

    fn normalized(&self) -> NormalizedLevel {
        NormalizedLevel {
            price: self.price,
            size: self.size,
            num_orders: self.num_orders,
        }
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

    fn core(self) -> algo_mm_core::Side {
        match self {
            Self::Buy => algo_mm_core::Side::Buy,
            Self::Sell => algo_mm_core::Side::Sell,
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
