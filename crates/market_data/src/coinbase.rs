use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, LevelPayload};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, WsStr, env_var_any, initial_lookback_env,
    market_data_root_env, now_timestamp_ns, optional_long_value, parse_decimal_f64,
    parse_segment_duration_env, raw_field, raw_str, rest_client, run_seconds_env,
};
use crate::recorder_websocket::{ReadyFrames, connect_websocket};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use algo_mm_core::Side;
use algo_mm_venues::coinbase::{self, MarketDefinition};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use chrono::DateTime;
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use serde::Deserialize;
#[cfg(test)]
use serde_json::Value as JsonValue;
use serde_json::{json, value::RawValue};
use std::{collections::HashMap, path::PathBuf};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// The venue as error messages name it.
const VENUE: &str = "Coinbase";
const COINBASE_DATA_DIR_NAME: &str = "coinbase";
const DEFAULT_WS_URL: &str = "wss://advanced-trade-ws.coinbase.com";
/// `market_trades.side` is the maker side; replay reads it the same way.
pub(crate) const TRADE_SIDE: ArchivedTradeSide = ArchivedTradeSide::Maker;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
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
                        live: LiveBatcher::new(
                            publisher.clone(),
                            LiveEnvelopeHeader::for_market(
                                "COINBASE",
                                &market.symbol,
                                Some("spot"),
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
        // Editing the recorded instruments file adds its new products.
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
                            bail!("Coinbase websocket closed");
                        };
                        match message.context("Coinbase websocket error")? {
                            Message::Text(text) => self.handle_text(&text, received_timestamp_ns)?,
                            Message::Binary(bytes) => {
                                let text = std::str::from_utf8(&bytes)
                                    .context("Coinbase websocket binary message is not UTF-8")?;
                                self.handle_text(text, received_timestamp_ns)?;
                            }
                            Message::Ping(payload) => {
                                ws.send(Message::Pong(payload)).await.context("failed to send pong")?;
                            }
                            Message::Close(frame) => {
                                bail!("Coinbase websocket closed by the venue: {frame:?}")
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
                live: LiveBatcher::new(
                    self.publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        "COINBASE",
                        &market.symbol,
                        Some("spot"),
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
        // Check for an error on a field read without building the message,
        // then decode the message straight from its text.
        let route: WsRoute =
            serde_json::from_str(text).with_context(|| format!("bad Coinbase message {text}"))?;
        if route.message_type.and_then(raw_str).as_deref() == Some("error") {
            bail!("Coinbase websocket error: {text}");
        }
        let envelope: WsEnvelope = serde_json::from_str(text)
            .with_context(|| format!("failed to decode Coinbase envelope {text}"))?;
        match envelope.channel.as_str() {
            "subscriptions" | "heartbeats" => Ok(()),
            "l2_data" | "level2" => self.handle_l2_events(envelope, received_timestamp_ns),
            "market_trades" => self.handle_market_trade_events(envelope, received_timestamp_ns),
            _ => Ok(()),
        }
    }

    fn handle_l2_events(
        &mut self,
        envelope: WsEnvelope<'_>,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let envelope_timestamp_ns = envelope
            .timestamp
            .as_deref()
            .map(parse_coinbase_time_ns)
            .transpose()?;
        for raw_event in envelope.events {
            let l2_event: WsL2Event = serde_json::from_str(raw_event.get())
                .context("failed to decode Coinbase level2 event")?;
            let product_id = normalize_product_id(&l2_event.product_id);
            let Some(market) = self.markets.get_mut(&product_id) else {
                continue;
            };
            // Unlike trades, book snapshots and updates are not dropped as
            // older than the lookback: a consumer applies each update to the
            // book the records before it built.
            match l2_event.event_type.as_str() {
                "snapshot" => {
                    let timestamp_ns = envelope_timestamp_ns.unwrap_or(received_timestamp_ns);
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
                    market.append_event(CoinbaseEvent {
                        timestamp_ns,
                        received_timestamp_ns,
                        product_id,
                        source_sequence: envelope.sequence_num,
                        payload: CoinbasePayload::L2Update {
                            changes: l2_event
                                .updates
                                .into_iter()
                                .map(level_change_from_l2_update)
                                .collect::<Result<Vec<_>>>()?,
                        },
                    })?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn handle_market_trade_events(
        &mut self,
        envelope: WsEnvelope<'_>,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        for raw_event in envelope.events {
            let trade_event: WsMarketTradesEvent = serde_json::from_str(raw_event.get())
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
                        extra: (),
                    },
                })?;
            }
        }
        Ok(())
    }
}

struct MarketRuntime {
    /// The live envelope the events of the current socket read gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    fn append_event(&mut self, event: CoinbaseEvent) -> Result<()> {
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
    fn publish_live_event(&mut self, event: &CoinbaseEvent) -> i64 {
        let updates = event.payload.live_updates(TRADE_SIDE);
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
    markets: Vec<MarketConfig>,
}

impl Config {
    /// The recorder's settings, with the definition of every product its
    /// recorded instruments file lists, looked up on the products API. The
    /// config watcher re-runs this whenever that file changes.
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let product_ids = recorded_product_ids()?;
        let ws_url = env_var_any(&["COINBASE_WS_URL", "WS_URL"])
            .unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let rest_url = env_var_any(&["COINBASE_REST_URL"])
            .unwrap_or_else(|| coinbase::DEFAULT_REST_URL.to_string());
        let market_data_root = market_data_root_env();
        let data_dir = market_data_root.join(COINBASE_DATA_DIR_NAME);
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = initial_lookback_env()?;
        let http = rest_client("the Coinbase REST client")?;
        let markets = coinbase::fetch_definitions(&http, &rest_url, &product_ids)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded Coinbase products")?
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

/// One entry of the recorded instruments file: a Coinbase product ID,
/// `MON-USD`. The instrument ID comes from the naming rule in
/// `algo_mm_venues::coinbase`, never from the host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedProduct {
    product_id: String,
}

fn recorded_product_ids() -> Result<Vec<String>> {
    let mut product_ids = Vec::new();
    for RecordedProduct { product_id } in load_recorded::<RecordedProduct>()? {
        ensure!(
            !product_id.is_empty() && product_id.trim() == product_id,
            "invalid Coinbase product ID {product_id:?}"
        );
        ensure!(
            !product_ids.contains(&product_id),
            "Coinbase product {product_id} is listed twice"
        );
        product_ids.push(product_id);
    }
    Ok(product_ids)
}

#[derive(Clone)]
struct MarketConfig {
    product_id: String,
    symbol: String,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    definition_json: String,
}

impl MarketConfig {
    fn new(definition: MarketDefinition) -> Result<Self> {
        Ok(Self {
            product_id: definition.product_id.clone(),
            symbol: definition.symbol().to_owned(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode a Coinbase market definition")?,
        })
    }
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
            ("productId".to_string(), Value::String(self.product_id)),
            ("payload".to_string(), payload),
        ])
    }
}

type CoinbasePayload = LevelPayload<()>;

fn level_from_l2_update(value: WsL2LevelUpdate<'_>) -> Result<Level> {
    Ok(Level {
        price: parse_decimal_f64(VENUE, &value.price_level, "level2 price_level")?,
        size: parse_decimal_f64(VENUE, &value.new_quantity, "level2 new_quantity")?,
    })
}

fn level_change_from_l2_update(value: WsL2LevelUpdate<'_>) -> Result<LevelChange> {
    Ok(LevelChange {
        side: side_from_coinbase_l2_code(&value.side)?,
        price: parse_decimal_f64(VENUE, &value.price_level, "level2 price_level")?,
        size: parse_decimal_f64(VENUE, &value.new_quantity, "level2 new_quantity")?,
    })
}

/// The field an error is recognized by, `Some` when present.
#[derive(Deserialize)]
struct WsRoute<'a> {
    #[serde(rename = "type", default, borrow, deserialize_with = "raw_field")]
    message_type: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsEnvelope<'a> {
    channel: String,
    #[serde(default)]
    timestamp: Option<String>,
    #[serde(default)]
    sequence_num: Option<i64>,
    #[serde(default, borrow)]
    events: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsL2Event<'a> {
    #[serde(rename = "type")]
    event_type: String,
    product_id: String,
    #[serde(default, borrow)]
    updates: Vec<WsL2LevelUpdate<'a>>,
}

#[derive(Clone, Deserialize)]
struct WsL2LevelUpdate<'a> {
    #[serde(borrow)]
    side: WsStr<'a>,
    #[serde(default, borrow)]
    event_time: Option<WsStr<'a>>,
    #[serde(borrow)]
    price_level: WsStr<'a>,
    #[serde(borrow)]
    new_quantity: WsStr<'a>,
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
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Coinbase",
        },
    )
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

fn coinbase_snapshot_levels(updates: Vec<WsL2LevelUpdate<'_>>) -> Result<(Vec<Level>, Vec<Level>)> {
    let mut bids = Vec::new();
    let mut asks = Vec::new();
    for update in updates {
        let side = side_from_coinbase_l2_code(&update.side)?;
        let level = level_from_l2_update(update)?;
        match side {
            Side::Buy => bids.push(level),
            Side::Sell => asks.push(level),
        }
    }
    Ok((bids, asks))
}

fn coinbase_l2_update_timestamp_ns(
    updates: &[WsL2LevelUpdate<'_>],
    fallback_ns: i64,
) -> Result<i64> {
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

#[cfg(test)]
#[path = "coinbase_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "coinbase_latency_bench.rs"]
mod latency_bench;
