use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, LevelPayload, TradeExtra};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, WsLevel, env_var_any, initial_lookback_env,
    market_data_root_env, now_timestamp_ns, optional_long_value, parse_decimal_f64,
    parse_segment_duration_env, raw_field, raw_str, rest_client, run_seconds_env,
    timestamp_ms_to_ns,
};
use crate::recorder_websocket::{ReadyFrames, connect_websocket};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use algo_mm_core::Side;
use algo_mm_venues::okx;
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt, future::try_join_all};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json, value::RawValue};
use std::{collections::HashMap, path::PathBuf};
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// The venue as error messages name it.
const VENUE: &str = "OKX";
const OKX_DATA_DIR_NAME: &str = "okx";
const DEFAULT_WS_URL: &str = "wss://ws.okx.com:8443/ws/v5/public";
const DEFAULT_BOOK_CHANNEL: &str = "books";

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    // One writer per venue tree, or per category of it; a backfill uses its
    // own staging root. Claimed here rather than in `Config::from_env`, which
    // the config watcher re-runs: a second claim opens a second descriptor and
    // conflicts with our own lock.
    match config.category {
        Some(category) => crate::archive_lock::claim_category(&config.data_dir, category.as_str())?,
        None => crate::archive_lock::claim(&config.data_dir)?,
    }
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
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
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
                            live: LiveBatcher::new(
                                publisher.clone(),
                                LiveEnvelopeHeader::for_market(
                                    okx::VENUE,
                                    &market.instrument_symbol,
                                    Some(market.category.as_str()),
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
            bail!("the recorded instruments list no OKX market");
        }
        Ok(apps)
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let (mut ws, receive_clock) = connect_websocket(&self.ws_url)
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
        // Editing the recorded instruments file adds its new instruments.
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
                _ = heartbeat.tick() => {
                    ws.send(Message::Text("ping".to_string().into()))
                        .await
                        .context("failed to send OKX ping")?;
                }
                message = ws.next() => {
                    // Take every frame that is ready before publishing, so the
                    // frames of one socket read go out as one envelope per market.
                    let mut ready = ReadyFrames::new();
                    let mut frame = (message, receive_clock.last_read_ns());
                    loop {
                        let (message, received_timestamp_ns) = frame;
                        let Some(message) = message else {
                            bail!("OKX websocket closed for {}", self.category.as_str());
                        };
                        match message.context("OKX websocket error")? {
                            Message::Text(text) => self.handle_text(&text, received_timestamp_ns)?,
                            Message::Binary(bytes) => {
                                let text = std::str::from_utf8(&bytes)
                                    .context("OKX websocket binary message is not UTF-8")?;
                                self.handle_text(text, received_timestamp_ns)?;
                            }
                            Message::Ping(payload) => {
                                ws.send(Message::Pong(payload)).await.context("failed to send OKX pong")?;
                            }
                            Message::Close(frame) => bail!(
                                "OKX {} websocket closed by the venue: {frame:?}",
                                self.category.as_str()
                            ),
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
        let recording_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.inst_id.clone(),
            MarketRuntime {
                config: market.clone(),
                live: LiveBatcher::new(
                    self.publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        okx::VENUE,
                        &market.instrument_symbol,
                        Some(market.category.as_str()),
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
        if text == "pong" {
            return Ok(());
        }
        // Route on a few fields read without building the message, then
        // decode the message straight from its text.
        let route: WsRoute =
            serde_json::from_str(text).with_context(|| format!("bad OKX message {text}"))?;
        if let Some(event) = route.event.and_then(raw_str) {
            if event == "error" {
                bail!("OKX websocket command failed: {text}");
            }
            return Ok(());
        }
        let Some(channel) = route
            .arg
            .and_then(|arg| serde_json::from_str::<WsRouteArg>(arg.get()).ok())
            .and_then(|arg| arg.channel)
            .and_then(raw_str)
        else {
            return Ok(());
        };
        if is_book_channel(&channel) {
            self.handle_books(text, received_timestamp_ns)
        } else {
            match &*channel {
                "trades" => self.handle_trades(text, received_timestamp_ns),
                _ => Ok(()),
            }
        }
    }

    fn handle_books(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        let message: WsBooksMessage =
            serde_json::from_str(text).context("failed to decode OKX books message")?;
        for book in message.data {
            let inst_id = normalize_inst_id(&message.arg.inst_id);
            let Some(market) = self.markets.get_mut(&inst_id) else {
                continue;
            };
            let timestamp_ns = timestamp_ms_str_to_ns(&book.timestamp_ms)?;
            // Unlike trades, book snapshots and updates are not dropped as
            // older than the lookback: a consumer applies each update to the
            // book the records before it built.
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

    fn handle_trades(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        let message: WsTradesMessage =
            serde_json::from_str(text).context("failed to decode OKX trades message")?;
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
                    price: parse_decimal_f64(VENUE, &trade.price, "trade price")?,
                    size: parse_decimal_f64(VENUE, &trade.size, "trade size")?,
                    trade_id: trade.trade_id,
                    extra: OkxTradeExtra {
                        count: trade.count.as_deref().map(parse_i64_str).transpose()?,
                    },
                },
            })?;
        }
        Ok(())
    }
}

struct MarketRuntime {
    config: MarketConfig,
    /// The live envelope the events of the current socket read gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    fn append_event(&mut self, event: OkxEvent) -> Result<()> {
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

    /// Adds `event` to the live envelope of its socket read and returns the
    /// envelope's sequence number, which its archive row records.
    fn publish_live_event(&mut self, event: &OkxEvent) -> i64 {
        let updates = event.payload.live_updates(ArchivedTradeSide::Aggressor);
        self.live.add(
            event.timestamp_ns,
            event.received_timestamp_ns,
            event.source_sequence,
            updates,
        )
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
    /// The one category this process records (`OKX_CATEGORY`), or every
    /// category when unset. Production runs one process per category, so a
    /// connection lost in one cannot hide behind the other keeping the process
    /// alive.
    category: Option<OkxCategory>,
    markets: Vec<MarketConfig>,
}

impl Config {
    /// The recorder's settings, with the definition of every instrument its
    /// recorded instruments file lists, looked up on the instruments API. The
    /// config watcher re-runs this whenever that file changes.
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let category = env_var_any(&["OKX_CATEGORY"])
            .map(|value| OkxCategory::parse(&value))
            .transpose()?;
        let recorded = recorded_markets(category)?;
        let ws_url =
            env_var_any(&["OKX_WS_URL", "WS_URL"]).unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let rest_url =
            env_var_any(&["OKX_REST_URL"]).unwrap_or_else(|| okx::DEFAULT_REST_URL.to_string());
        let market_data_root = market_data_root_env();
        let data_dir = market_data_root.join(OKX_DATA_DIR_NAME);
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = initial_lookback_env()?;
        let book_channel = env_var_any(&["OKX_BOOK_CHANNEL", "BOOK_CHANNEL"])
            .map(|value| parse_book_channel(&value))
            .transpose()?
            .unwrap_or_else(|| DEFAULT_BOOK_CHANNEL.to_string());
        let http = rest_client("the OKX REST client")?;
        let definitions = okx::fetch_definitions(&http, &rest_url, &recorded)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded OKX instruments")?;
        check_contract_values(
            crate::instrument_metadata::InstrumentMetadataCatalog::configured()?,
            &definitions,
        )?;
        let markets = definitions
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
            book_channel,
            category,
            markets,
        })
    }
}

/// Refuse a swap whose contract value `instrument-metadata.json` lacks or
/// contradicts. Replay and live consumers scale a swap's sizes by that entry
/// alone, so recording one without it would publish sizes no consumer can
/// read, or reads wrongly.
fn check_contract_values(
    catalog: &crate::instrument_metadata::InstrumentMetadataCatalog,
    definitions: &[okx::MarketDefinition],
) -> Result<()> {
    for definition in definitions {
        if definition.contract_value.is_some() {
            let contract_value = definition
                .quantity_multiplier()
                .map_err(|error| anyhow!(error))?;
            catalog.check_contract_multiplier(&definition.instrument, contract_value)?;
        }
    }
    Ok(())
}

/// The entries of the recorded instruments file: OKX instrument IDs, each
/// once, all of `category` when this process records only one.
fn recorded_markets(category: Option<OkxCategory>) -> Result<Vec<okx::MarketId>> {
    let mut markets: Vec<okx::MarketId> = Vec::new();
    for market in load_recorded::<okx::MarketId>()? {
        let inst_id = &market.inst_id;
        ensure!(
            !inst_id.is_empty() && inst_id.trim() == inst_id,
            "invalid OKX instrument ID {inst_id:?}"
        );
        ensure!(
            !markets.contains(&market),
            "OKX instrument {inst_id} is listed twice"
        );
        let kind = OkxCategory::of(okx::MarketKind::of(inst_id));
        if let Some(category) = category {
            ensure!(
                kind == category,
                "OKX_CATEGORY={} records no {} instrument {inst_id}; list it in the {} unit's \
                 recorded instruments",
                category.as_str(),
                kind.as_str(),
                kind.as_str()
            );
        }
        markets.push(market);
    }
    Ok(markets)
}

#[derive(Clone)]
struct MarketConfig {
    category: OkxCategory,
    inst_id: String,
    /// Base and quote, as the archived `symbol` field holds them: `MONUSDT`
    /// for `MON-USDT-SWAP`.
    symbol: String,
    /// The part of the instrument ID after the dot: `MONUSDTP`.
    instrument_symbol: String,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    definition_json: String,
}

impl MarketConfig {
    fn new(definition: okx::MarketDefinition) -> Result<Self> {
        Ok(Self {
            category: OkxCategory::of(definition.kind),
            inst_id: definition.inst_id.clone(),
            symbol: format!("{}{}", definition.base, definition.quote),
            instrument_symbol: definition.instrument_symbol().to_owned(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode an OKX market definition")?,
        })
    }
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

    fn of(kind: okx::MarketKind) -> Self {
        match kind {
            okx::MarketKind::Spot => Self::Spot,
            okx::MarketKind::Perp => Self::Swap,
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
        let event_type = self.payload.event_type();
        let payload = self.payload.to_avro();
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

type OkxPayload = LevelPayload<OkxTradeExtra>;

#[derive(Clone)]
struct OkxTradeExtra {
    count: Option<i64>,
}

impl TradeExtra for OkxTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![("count".to_string(), optional_long_value(self.count))]
    }
}

#[derive(Deserialize)]
struct WsArg {
    #[allow(dead_code)]
    channel: String,
    #[serde(rename = "instId")]
    inst_id: String,
}

/// The fields a message is routed on, each `Some` when present.
#[derive(Deserialize)]
struct WsRoute<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    event: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    arg: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsRouteArg<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    channel: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsBooksMessage<'a> {
    arg: WsArg,
    #[serde(default)]
    action: Option<String>,
    #[serde(default, borrow)]
    data: Vec<WsBook<'a>>,
}

#[derive(Deserialize)]
struct WsBook<'a> {
    #[serde(rename = "ts")]
    timestamp_ms: String,
    #[serde(rename = "seqId", default)]
    sequence_id: Option<JsonValue>,
    #[serde(default, borrow)]
    bids: Vec<WsLevel<'a>>,
    #[serde(default, borrow)]
    asks: Vec<WsLevel<'a>>,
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

/// One background rotating writer for a OKX market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "okx-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join(market.category.as_str()).join("events"),
            market_dir: market.inst_id.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "okx".to_string()),
                ("category".to_string(), market.category.as_str().to_string()),
                ("inst_id".to_string(), market.inst_id.clone()),
                ("symbol".to_string(), market.symbol.clone()),
                (
                    "instrument".to_string(),
                    format!("{}.{}", okx::VENUE, market.instrument_symbol),
                ),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "OKX",
        },
    )
}

fn levels_from_ws(values: Vec<WsLevel<'_>>, field: &str) -> Result<Vec<Level>> {
    values
        .into_iter()
        .map(|level| {
            let price = level
                .price
                .ok_or_else(|| anyhow!("OKX {field} missing price"))?;
            let size = level
                .size
                .ok_or_else(|| anyhow!("OKX {field} missing size"))?;
            Ok(Level {
                price: parse_decimal_f64(VENUE, &price, field)?,
                size: parse_decimal_f64(VENUE, &size, field)?,
            })
        })
        .collect()
}

fn payload_from_ws_book(book: WsBook<'_>, action: Option<&str>) -> Result<OkxPayload> {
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
    bids: Vec<WsLevel<'_>>,
    asks: Vec<WsLevel<'_>>,
) -> Result<Vec<LevelChange>> {
    let mut changes = Vec::with_capacity(bids.len() + asks.len());
    for level in levels_from_ws(bids, "book bid")? {
        changes.push(LevelChange {
            side: Side::Buy,
            price: level.price,
            size: level.size,
        });
    }
    for level in levels_from_ws(asks, "book ask")? {
        changes.push(LevelChange {
            side: Side::Sell,
            price: level.price,
            size: level.size,
        });
    }
    Ok(changes)
}

fn side_from_okx_code(value: &str) -> Result<Side> {
    match value {
        "buy" | "Buy" => Ok(Side::Buy),
        "sell" | "Sell" => Ok(Side::Sell),
        other => bail!("unsupported OKX side {other}"),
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
    timestamp_ms_to_ns(VENUE, parse_i64_str(value)?)
}

fn normalize_inst_id(value: &str) -> String {
    value.trim().replace('_', "-").to_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recorder_common::WsStr;

    fn ws_book<'a>(bids: Vec<Vec<&'a str>>, asks: Vec<Vec<&'a str>>) -> WsBook<'a> {
        let level = |level: Vec<&'a str>| {
            let mut entries = level.into_iter().map(|entry| WsStr(entry.into()));
            WsLevel {
                price: entries.next(),
                size: entries.next(),
            }
        };
        WsBook {
            timestamp_ms: "1782694863000".to_string(),
            sequence_id: Some(json!(12345)),
            bids: bids.into_iter().map(level).collect(),
            asks: asks.into_iter().map(level).collect(),
        }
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
                changes: vec![LevelChange {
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

    fn sample_events() -> Vec<OkxEvent> {
        vec![
            OkxEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: OkxCategory::Swap,
                inst_id: "MON-USDT-SWAP".to_string(),
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                payload: OkxPayload::Snapshot {
                    bids: vec![
                        Level {
                            price: 100.0,
                            size: 2.0,
                        },
                        Level {
                            price: 99.5,
                            size: 0.25,
                        },
                    ],
                    asks: vec![
                        Level {
                            price: 100.0,
                            size: 2.0,
                        },
                        Level {
                            price: 99.5,
                            size: 0.25,
                        },
                    ],
                },
            },
            OkxEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: OkxCategory::Swap,
                inst_id: "MON-USDT-SWAP".to_string(),
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                payload: OkxPayload::L2Update {
                    changes: vec![
                        LevelChange {
                            side: Side::Buy,
                            price: 100.0,
                            size: 0.0,
                        },
                        LevelChange {
                            side: Side::Sell,
                            price: 101.0,
                            size: 3.5,
                        },
                    ],
                },
            },
            OkxEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: OkxCategory::Swap,
                inst_id: "MON-USDT-SWAP".to_string(),
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                payload: OkxPayload::Trade {
                    side: Side::Sell,
                    price: 100.5,
                    size: 1.5,
                    trade_id: "t1".to_string(),
                    extra: OkxTradeExtra { count: Some(3) },
                },
            },
        ]
    }

    #[test]
    fn recorded_events_match_the_schema() {
        let schema = Schema::parse_str(include_str!("../schemas/okx_market_event.avsc")).unwrap();
        for (sequence_number, event) in sample_events().into_iter().enumerate() {
            let value = event.to_avro(sequence_number as i64);
            assert!(value.validate(&schema), "{value:?}");
        }
    }
}

#[cfg(test)]
#[path = "okx_recorder_tests.rs"]
mod recorder_tests;

#[cfg(test)]
#[path = "okx_latency_bench.rs"]
mod latency_bench;
