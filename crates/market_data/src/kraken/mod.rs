//! The Kraken recorder: spot books and trades from Kraken's websocket v2.
//!
//! The book channel sends a snapshot on subscribe, then the levels that
//! changed, each message with a checksum of the top of the book. The recorder
//! keeps the book ([`book`]), and archives and publishes a book message only
//! once the book it makes matches Kraken's checksum. On a mismatch it drops
//! the message and resubscribes the pair for a new snapshot. It also writes an
//! image of the book every minute, which replay seeds from, and a removal for
//! every level the book drops for falling outside the subscribed depth.
//!
//! Trades are subscribed without Kraken's snapshot of recent trades, so a
//! reconnect does not archive trades a second time.

mod book;
mod config;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::{ArchivedTradeSide, LevelPayload, TradeExtra};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveEnvelopeFields, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorder_common::{
    AvroCodecChoice, IMAGE_TICK, ShutdownSignal, next_image_ns, now_timestamp_ns,
    optional_long_value,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use algo_mm_core::Side;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Schema, types::Value};
use book::{Book, Precision, ScaledLevel};
use chrono::DateTime;
use config::{Config, MarketConfig};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, value::RawValue};
use std::{collections::HashMap, path::PathBuf};
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Error as WsError, Message},
};

/// The venue as error messages name it.
const VENUE: &str = "Kraken";
/// Kraken sends a heartbeat every second a subscribed connection is
/// otherwise quiet, so this long without any message means the connection
/// is gone even though no Close came.
const SILENCE_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 15 });
const TRADE_SIDE: ArchivedTradeSide = ArchivedTradeSide::Aggressor;
/// Checksum mismatches with no verified update between them before the
/// recorder gives up and exits. One is a lost message the resubscribe
/// recovers from; three in a row is a bug, which should restart the
/// recorder where it shows, not leave it resubscribing quietly.
const MAX_CONSECUTIVE_MISMATCHES: u32 = 3;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    // One writer per venue tree; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/kraken_market_event.avsc"))
            .context("failed to parse Kraken Avro schema")?,
    ));
    let mut app = App::new(config, schema)?;
    let result = app.run_loop().await;
    let close_result = app.close_writers();
    result.and(close_result)
}

struct App {
    ws_url: String,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    book_depth: usize,
    avro_codec: AvroCodecChoice,
    data_dir: PathBuf,
    segment_duration: Option<Duration>,
    /// By Kraken pair, `USDC/USD`.
    markets: HashMap<String, MarketRuntime>,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    /// Pairs whose book failed its checksum, to resubscribe for a snapshot.
    resubscribe: Vec<String>,
}

impl App {
    fn new(config: Config, schema: &'static Schema) -> Result<Self> {
        let mut app = Self {
            ws_url: config.ws_url.clone(),
            run_seconds: config.run_seconds,
            schema,
            book_depth: config.book_depth,
            avro_codec: config.avro_codec,
            data_dir: config.data_dir.clone(),
            segment_duration: config.segment_duration,
            markets: HashMap::new(),
            publisher: BestEffortNatsPublisher::from_env("kraken-market-data-writer"),
            publisher_session_id: new_publisher_session_id("kraken"),
            resubscribe: Vec::new(),
        };
        for market in config.markets {
            app.add_market(market)?;
        }
        Ok(app)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let (mut ws, _) = connect_async(&self.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))?;
        let pairs = self.markets.keys().cloned().collect::<Vec<_>>();
        self.subscribe(&mut ws, &pairs).await?;

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut image_tick = interval(IMAGE_TICK);
        image_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Editing the recorded instruments file adds its new pairs.
        let mut config_refresh = spawn_config_watcher(
            &[crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV],
            Config::from_env,
        )?;
        let mut last_message = Instant::now();
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > SILENCE_LIMIT {
                        bail!(
                            "Kraken websocket sent nothing for {}s, not even a heartbeat",
                            SILENCE_LIMIT.as_secs()
                        );
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                _ = image_tick.tick() => {
                    self.write_due_images(now_timestamp_ns()?)?;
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
                        bail!("Kraken websocket closed");
                    };
                    last_message = Instant::now();
                    let received_timestamp_ns = now_timestamp_ns()?;
                    match message.context("Kraken websocket error")? {
                        Message::Text(text) => self.handle_text(&text, received_timestamp_ns)?,
                        Message::Binary(bytes) => {
                            let text = std::str::from_utf8(&bytes)
                                .context("Kraken websocket binary message is not UTF-8")?;
                            self.handle_text(text, received_timestamp_ns)?;
                        }
                        Message::Ping(payload) => {
                            ws.send(Message::Pong(payload)).await.context("failed to send Kraken pong")?;
                        }
                        Message::Close(frame) => {
                            bail!("Kraken websocket closed by the venue: {frame:?}")
                        }
                        Message::Pong(_) | Message::Frame(_) => {}
                    }
                    self.resubscribe_lost_books(&mut ws).await?;
                }
            }
        }

        Ok(())
    }

    async fn subscribe<S>(&self, ws: &mut S, pairs: &[String]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        self.send(ws, book_request("subscribe", pairs, self.book_depth))
            .await?;
        self.send(
            ws,
            json!({
                "method": "subscribe",
                "params": {"channel": "trade", "symbol": pairs, "snapshot": false},
            }),
        )
        .await
    }

    async fn send<S>(&self, ws: &mut S, request: serde_json::Value) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        ws.send(Message::Text(request.to_string().into()))
            .await
            .with_context(|| format!("failed to send Kraken request {request}"))
    }

    /// Resubscribe the books that failed their checksum. Kraken answers the
    /// subscribe with a new snapshot, which resets the book.
    async fn resubscribe_lost_books<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.resubscribe.is_empty() {
            return Ok(());
        }
        let pairs = std::mem::take(&mut self.resubscribe);
        self.send(ws, book_request("unsubscribe", &pairs, self.book_depth))
            .await?;
        self.send(ws, book_request("subscribe", &pairs, self.book_depth))
            .await
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.ws_url || new_config.book_depth != self.book_depth {
            eprintln!("Kraken websocket or depth settings changed; restart required to apply them");
            return Ok(());
        }
        let new_markets = new_config
            .markets
            .into_iter()
            .filter(|market| !self.markets.contains_key(&market.pair))
            .collect::<Vec<_>>();
        for market in new_markets {
            let pair = market.pair.clone();
            self.add_market(market)?;
            self.subscribe(ws, std::slice::from_ref(&pair)).await?;
            eprintln!("hot-added Kraken pair {pair}");
        }
        Ok(())
    }

    fn add_market(&mut self, market: MarketConfig) -> Result<()> {
        let writer = new_background(
            self.schema,
            self.avro_codec.codec(),
            self.data_dir.clone(),
            &market,
            now_timestamp_ns()?,
            self.segment_duration,
        )?;
        self.markets.insert(
            market.pair.clone(),
            MarketRuntime {
                live_header: LiveEnvelopeHeader::for_market(
                    "KRAKEN",
                    &market.symbol,
                    Some("spot"),
                    &self.publisher_session_id,
                ),
                book: Book::new(market.precision, self.book_depth),
                synced: false,
                consecutive_mismatches: 0,
                next_image_ns: None,
                config: market,
                publisher: self.publisher.clone(),
                writer,
                sequence_number: 0,
            },
        );
        Ok(())
    }

    /// Write the book of each market whose minute image is due.
    fn write_due_images(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            if !market.synced || market.next_image_ns.is_none_or(|due_ns| now_ns < due_ns) {
                continue;
            }
            market.next_image_ns = Some(next_image_ns(now_ns));
            let (bids, asks) = market.book.image();
            market.append_event(now_ns, now_ns, None, KrakenPayload::Snapshot { bids, asks })?;
        }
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
        let envelope: Envelope =
            serde_json::from_str(text).with_context(|| format!("bad Kraken message {text}"))?;
        if envelope.method.is_some() {
            if envelope.success == Some(false) {
                bail!("Kraken websocket request failed: {text}");
            }
            return Ok(());
        }
        match envelope.channel.as_deref() {
            Some("book") => {
                let message = BookMessage::from_envelope(envelope)?;
                self.handle_book(message, received_timestamp_ns)
            }
            Some("trade") => self.handle_trades(envelope, received_timestamp_ns),
            // heartbeat, status
            _ => Ok(()),
        }
    }

    fn handle_book(&mut self, message: BookMessage, received_timestamp_ns: i64) -> Result<()> {
        for data in message.data {
            let Some(market) = self.markets.get_mut(&data.symbol) else {
                continue;
            };
            if !message.snapshot && !market.synced {
                // Lost its checksum; waiting for the snapshot that resets it.
                continue;
            }
            let levels = data.levels(market.book.precision())?;
            let dropped = if message.snapshot {
                market.book.reset(&levels)
            } else {
                market.book.apply(&levels)
            };
            let checksum = market.book.checksum();
            if checksum != data.checksum {
                market.consecutive_mismatches += 1;
                if market.consecutive_mismatches >= MAX_CONSECUTIVE_MISMATCHES {
                    bail!(
                        "{VENUE} {} book failed its checksum {} times without a verified \
                         update between",
                        data.symbol,
                        market.consecutive_mismatches
                    );
                }
                eprintln!(
                    "{VENUE} {} book checksum {checksum} does not match Kraken's {}; \
                     dropping the book until a new snapshot",
                    data.symbol, data.checksum
                );
                market.synced = false;
                self.resubscribe.push(data.symbol);
                continue;
            }
            if !message.snapshot {
                market.consecutive_mismatches = 0;
            }
            let timestamp_ns = match data.timestamp.as_deref() {
                Some(timestamp) => parse_time_ns(timestamp)?,
                None => received_timestamp_ns,
            };
            let payload = if message.snapshot {
                market.synced = true;
                if market.next_image_ns.is_none() {
                    market.next_image_ns = Some(next_image_ns(received_timestamp_ns));
                }
                let (bids, asks) = market.book.image();
                KrakenPayload::Snapshot { bids, asks }
            } else {
                let changes = levels
                    .iter()
                    .chain(&dropped)
                    .map(|level| market.book.level_change(level))
                    .collect::<Vec<_>>();
                if changes.is_empty() {
                    continue;
                }
                KrakenPayload::L2Update { changes }
            };
            market.append_event(timestamp_ns, received_timestamp_ns, None, payload)?;
        }
        Ok(())
    }

    fn handle_trades(&mut self, envelope: Envelope, received_timestamp_ns: i64) -> Result<()> {
        if envelope.kind.as_deref() == Some("snapshot") {
            // Subscribed without one; recent trades are archived already.
            return Ok(());
        }
        let Some(data) = envelope.data else {
            return Ok(());
        };
        let trades: Vec<WsTrade> =
            serde_json::from_str(data.get()).context("failed to decode Kraken trades")?;
        for trade in trades {
            let Some(market) = self.markets.get_mut(&trade.symbol) else {
                continue;
            };
            let precision = market.book.precision();
            let price = precision.price_f64(precision.price(trade.price.get())?);
            let size = precision.qty_f64(precision.qty(trade.qty.get())?);
            let timestamp_ns = parse_time_ns(&trade.timestamp)?;
            market.append_event(
                timestamp_ns,
                received_timestamp_ns,
                Some(trade.trade_id),
                KrakenPayload::Trade {
                    side: side_from_kraken(&trade.side)?,
                    price,
                    size,
                    trade_id: trade.trade_id.to_string(),
                    extra: KrakenTradeExtra {
                        ord_type: trade.ord_type,
                    },
                },
            )?;
        }
        Ok(())
    }
}

struct MarketRuntime {
    config: MarketConfig,
    book: Book,
    /// Whether the book matched Kraken's checksum at its last message.
    synced: bool,
    /// Checksum mismatches since the last verified update. A snapshot does
    /// not reset it: one can verify while every update after it fails.
    consecutive_mismatches: u32,
    /// When the next minute image is due, once the book has a snapshot.
    next_image_ns: Option<i64>,
    publisher: BestEffortNatsPublisher,
    live_header: LiveEnvelopeHeader,
    writer: BackgroundAvroWriter,
    sequence_number: i64,
}

impl MarketRuntime {
    fn append_event(
        &mut self,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        payload: KrakenPayload,
    ) -> Result<()> {
        let sequence_number = self.sequence_number;
        self.sequence_number += 1;
        let event = KrakenEvent {
            timestamp_ns,
            received_timestamp_ns,
            source_sequence,
            pair: self.config.pair.clone(),
            symbol: self.config.symbol.clone(),
            payload,
        };
        let fields = LiveEnvelopeFields::new(
            sequence_number,
            event.timestamp_ns,
            event.received_timestamp_ns,
        )
        .with_source_sequence(event.source_sequence);
        let updates = event.payload.clone().live_updates(TRADE_SIDE);
        // Publish first: the live stream should not wait on the archive row.
        self.publisher.publish(&self.live_header, fields, &updates);
        // Files segment on receive time, the clock a live strategy ran on.
        self.writer
            .append(received_timestamp_ns, event.to_avro(sequence_number))
    }
}

type KrakenPayload = LevelPayload<KrakenTradeExtra>;

#[derive(Clone)]
struct KrakenTradeExtra {
    ord_type: Option<String>,
}

impl TradeExtra for KrakenTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![(
            "ordType".to_string(),
            match self.ord_type {
                Some(kind) => Value::Union(1, Box::new(Value::String(kind))),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        )]
    }
}

struct KrakenEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    source_sequence: Option<i64>,
    pair: String,
    symbol: String,
    payload: KrakenPayload,
}

impl KrakenEvent {
    fn to_avro(self, sequence_number: i64) -> Value {
        Value::Record(vec![
            ("eventType".to_string(), self.payload.event_type()),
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
            ("pair".to_string(), Value::String(self.pair)),
            ("symbol".to_string(), Value::String(self.symbol)),
            ("payload".to_string(), self.payload.to_avro()),
        ])
    }
}

/// The fields every Kraken v2 message is told apart by. `data` stays raw so
/// numbers keep the digits Kraken sent.
#[derive(Deserialize)]
struct Envelope {
    #[serde(default)]
    method: Option<String>,
    #[serde(default)]
    success: Option<bool>,
    #[serde(default)]
    channel: Option<String>,
    #[serde(default, rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    data: Option<Box<RawValue>>,
}

struct BookMessage {
    snapshot: bool,
    data: Vec<BookData>,
}

impl BookMessage {
    fn from_envelope(envelope: Envelope) -> Result<Self> {
        let snapshot = match envelope.kind.as_deref() {
            Some("snapshot") => true,
            Some("update") => false,
            other => bail!("unsupported Kraken book message type {other:?}"),
        };
        let data = match envelope.data {
            Some(data) => {
                serde_json::from_str(data.get()).context("failed to decode Kraken book")?
            }
            None => Vec::new(),
        };
        Ok(Self { snapshot, data })
    }
}

/// A book message, if `text` is one.
#[cfg(test)]
fn parse_book_message(text: &str) -> Result<Option<BookMessage>> {
    let envelope: Envelope = serde_json::from_str(text)?;
    if envelope.method.is_some() || envelope.channel.as_deref() != Some("book") {
        return Ok(None);
    }
    BookMessage::from_envelope(envelope).map(Some)
}

#[derive(Deserialize)]
struct BookData {
    symbol: String,
    #[serde(default)]
    bids: Vec<WsLevel>,
    #[serde(default)]
    asks: Vec<WsLevel>,
    checksum: u32,
    #[serde(default)]
    timestamp: Option<String>,
}

impl BookData {
    fn levels(&self, precision: Precision) -> Result<Vec<ScaledLevel>> {
        let side_levels = |side, levels: &[WsLevel]| {
            levels
                .iter()
                .map(move |level| {
                    ScaledLevel::parse(side, level.price.get(), level.qty.get(), precision)
                })
                .collect::<Result<Vec<_>>>()
        };
        let mut levels = side_levels(Side::Buy, &self.bids)?;
        levels.extend(side_levels(Side::Sell, &self.asks)?);
        Ok(levels)
    }
}

#[derive(Deserialize)]
struct WsLevel {
    price: Box<RawValue>,
    qty: Box<RawValue>,
}

#[derive(Deserialize)]
struct WsTrade {
    symbol: String,
    side: String,
    price: Box<RawValue>,
    qty: Box<RawValue>,
    #[serde(default)]
    ord_type: Option<String>,
    trade_id: i64,
    timestamp: String,
}

fn book_request(method: &str, pairs: &[String], depth: usize) -> serde_json::Value {
    let mut params = json!({"channel": "book", "symbol": pairs, "depth": depth});
    if method == "subscribe" {
        params["snapshot"] = json!(true);
    }
    json!({"method": method, "params": params})
}

/// One background rotating writer for a Kraken pair.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "kraken-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join("events"),
            market_dir: market.market_dir(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "kraken".to_string()),
                ("pair".to_string(), market.pair.clone()),
                ("symbol".to_string(), market.symbol.clone()),
                ("instrument".to_string(), market.instrument()),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Kraken",
        },
    )
}

fn side_from_kraken(value: &str) -> Result<Side> {
    match value {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        other => bail!("unsupported Kraken trade side {other}"),
    }
}

fn parse_time_ns(value: &str) -> Result<i64> {
    DateTime::parse_from_rfc3339(value)
        .with_context(|| format!("invalid Kraken timestamp {value}"))?
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("Kraken timestamp {value} is out of range"))
}

#[cfg(test)]
mod tests;
