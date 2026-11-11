use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::{ArchivedTradeSide, Level, LevelPayload, TradeExtra, is_book_trade_type};
use crate::live_publish::{BestEffortNatsPublisher, LiveEnvelopeMeta, new_publisher_session_id};
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, env_var_any, now_timestamp_ns, optional_long_value,
    optional_value, parse_decimal_f64, parse_segment_duration_env, timestamp_ms_to_ns,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use algo_mm_core::Side;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt, future::try_join_all};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::{
    collections::{HashMap, HashSet},
    env,
    fs::{self},
    path::PathBuf,
};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Error as WsError, Message},
};

/// The venue as error messages name it.
const VENUE: &str = "Binance";
/// Every field the spot and USD-M book streams send, archived or dropped.
const DEPTH_FIELDS: &[&str] = &[
    "e",
    "E",
    "T",
    "s",
    "ps",
    "U",
    "u",
    "pu",
    "b",
    "a",
    "bids",
    "asks",
    "lastUpdateId",
    "st",
];
/// Every field the spot and USD-M trade streams send, archived or dropped.
const TRADE_FIELDS: &[&str] = &["e", "E", "T", "s", "t", "p", "q", "m", "M", "X", "st"];
const BINANCE_DATA_DIR_NAME: &str = "binance";
const DEFAULT_SPOT_WS_URL: &str = "wss://stream.binance.com:9443";
const DEFAULT_USDM_WS_URL: &str = "wss://fstream.binance.com/public";
const DEFAULT_DEPTH_LEVELS: u16 = 20;
const DEFAULT_DEPTH_INTERVAL: &str = "100ms";

mod book_sync;
mod depth_snapshot;
mod diff_book;
mod local_book;

use diff_book::{DiffBook, SnapshotFetcher, SnapshotResult};

/// How the recorder follows a market's book.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BookStream {
    /// The diff-depth stream (`<symbol>@depth@100ms`) seeded by a REST
    /// snapshot: the whole book. See `diff_book`.
    Diff,
    /// The partial-depth stream (`<symbol>@depth20@100ms`): the top levels,
    /// each message a whole book.
    Partial,
}

impl BookStream {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "diff" => Ok(Self::Diff),
            "partial" => Ok(Self::Partial),
            other => bail!("unsupported Binance book stream {other}; expected diff or partial"),
        }
    }
}

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    // One writer per venue tree, or per category of it; a backfill uses its
    // own staging root. Claimed here rather than in `Config::from_env`, which
    // the config watcher re-runs: a second claim opens a second descriptor and
    // conflicts with our own lock.
    match config.category {
        Some(category) => crate::archive_lock::claim_category(&config.data_dir, category.as_str())?,
        None => crate::archive_lock::claim(&config.data_dir)?,
    }
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc"))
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
    book_stream: BookStream,
    depth_levels: u16,
    depth_interval: String,
    markets: HashMap<String, MarketRuntime>,
    /// The book each diff-depth market follows, by symbol; empty on the
    /// partial stream.
    diff_books: HashMap<String, DiffBook>,
    /// Fetches REST snapshots for diff-depth books.
    fetcher: SnapshotFetcher,
    /// Where fetched snapshots arrive; taken by the run loop.
    snapshot_results: Option<UnboundedReceiver<SnapshotResult>>,
    min_event_timestamp_ns: i64,
    subscription_request_id: u64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    /// Stream field names already reported by [`CategoryApp::warn_unknown_fields`].
    reported_unknown_fields: HashSet<String>,
}

impl CategoryApp {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("binance-market-data-writer");
        let publisher_session_id = new_publisher_session_id("binance");
        let mut apps = Vec::new();
        let http = depth_snapshot::http_client()?;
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
            if markets.is_empty() {
                continue;
            }
            let diff_books = markets
                .keys()
                .filter_map(|symbol| {
                    DiffBook::for_stream(config.book_stream, category)
                        .map(|book| (symbol.clone(), book))
                })
                .collect();
            let ws_url = config.ws_url_for(category, markets.keys())?;
            let (snapshot_sender, snapshot_results) = unbounded_channel();
            apps.push(Self {
                category,
                ws_url,
                base_ws_url: config.base_ws_url(category).to_string(),
                run_seconds: config.run_seconds,
                schema,
                book_stream: config.book_stream,
                depth_levels: config.depth_levels,
                depth_interval: config.depth_interval.clone(),
                markets,
                diff_books,
                fetcher: SnapshotFetcher::new(
                    http.clone(),
                    config.rest_url(category).to_string(),
                    category,
                    config.snapshot_limit,
                    snapshot_sender,
                ),
                snapshot_results: Some(snapshot_results),
                min_event_timestamp_ns,
                subscription_request_id: 0,
                reported_unknown_fields: HashSet::new(),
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
        let mut shutdown = ShutdownSignal::new()?;
        let (mut ws, _) = connect_async(&self.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))?;

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut rotate_tick = tokio::time::interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut book_tick = tokio::time::interval(diff_book::TICK);
        book_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut snapshot_results = self
            .snapshot_results
            .take()
            .context("Binance snapshot results already taken")?;
        let mut config_refresh = spawn_config_watcher(
            &["BINANCE_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
            || async { Config::from_env() },
        )?;
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                _ = book_tick.tick() => {
                    self.tick_diff_books(now_timestamp_ns()?, Instant::now())?;
                }
                Some(result) = snapshot_results.recv() => {
                    self.handle_depth_snapshot(result)?;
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
                        Message::Close(frame) => bail!(
                            "Binance {} websocket closed by the venue: {frame:?}",
                            self.category.as_str()
                        ),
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
            || new_config.book_stream != self.book_stream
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
        let recording_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.symbol.clone(),
            MarketRuntime {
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
        if let Some(book) = DiffBook::for_stream(self.book_stream, self.category) {
            self.diff_books.insert(market.symbol.clone(), book);
        }
        Ok(())
    }

    fn market_streams(&self, symbol: &str) -> Vec<String> {
        market_streams(
            self.book_stream,
            self.depth_levels,
            &self.depth_interval,
            symbol,
        )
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
            self.warn_unknown_fields("depth", &envelope.data, DEPTH_FIELDS);
            self.handle_depth(stream, envelope.data)
        } else if stream.contains("@trade") {
            self.warn_unknown_fields("trade", &envelope.data, TRADE_FIELDS);
            self.handle_trade(envelope.data)
        } else {
            Ok(())
        }
    }

    /// Report a field Binance has started sending that the recorder does not
    /// know, once per stream and name. Every field it does know is archived
    /// (`schemas/binance_market_event.avsc`) or listed as dropped in
    /// `docs/reference/binance-streams.md`, so a new one is worth a look.
    fn warn_unknown_fields(&mut self, stream: &str, data: &JsonValue, known: &[&str]) {
        for name in unknown_fields(data, known) {
            if self
                .reported_unknown_fields
                .insert(format!("{}/{stream}/{name}", self.category.as_str()))
            {
                eprintln!(
                    "Binance {} {stream} stream sent unknown field {name}",
                    self.category.as_str()
                );
            }
        }
    }

    fn handle_depth(&mut self, stream: String, data: JsonValue) -> Result<()> {
        let symbol = stream_symbol(&stream)?;
        let received_timestamp_ns = now_timestamp_ns()?;
        let data: WsDepth =
            serde_json::from_value(data).context("failed to decode Binance depth message")?;
        if self.book_stream == BookStream::Diff {
            return self.handle_depth_diff(symbol, data, received_timestamp_ns);
        }
        let timestamp_ns = data
            .transaction_time_ms
            .or(data.event_time_ms)
            .map(|value| timestamp_ms_to_ns(VENUE, value))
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
            event_timestamp_ns: data
                .event_time_ms
                .map(|value| timestamp_ms_to_ns(VENUE, value))
                .transpose()?,
            received_timestamp_ns,
            category: self.category,
            symbol,
            source_sequence: data
                .last_update_id
                .or(data.final_update_id)
                .or(data.update_id),
            first_update_id: data.update_id,
            previous_final_update_id: data.previous_final_update_id,
            st: data.st,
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
        let timestamp_ns = timestamp_ms_to_ns(VENUE, trade.trade_time_ms)?;
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        // Every trade is archived and numbered, including the ones that did
        // not print on the book: the filter lives where replay can apply it
        // too (`LevelPayload::live_updates`), so a recording outlives a
        // change to it.
        market.append_event(BinanceEvent {
            timestamp_ns,
            event_timestamp_ns: trade
                .event_time_ms
                .map(|value| timestamp_ms_to_ns(VENUE, value))
                .transpose()?,
            received_timestamp_ns,
            category: self.category,
            symbol,
            source_sequence: Some(trade.trade_id),
            first_update_id: None,
            previous_final_update_id: None,
            st: trade.st,
            payload: BinancePayload::Trade {
                side: side_from_buyer_is_maker(trade.buyer_is_maker),
                price: parse_decimal_f64(VENUE, &trade.price, "trade price")?,
                size: parse_decimal_f64(VENUE, &trade.quantity, "trade quantity")?,
                trade_id: trade.trade_id.to_string(),
                extra: BinanceTradeExtra {
                    buyer_is_maker: trade.buyer_is_maker,
                    trade_type: trade.trade_type,
                    ignore: trade.ignore,
                },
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
        // Files segment on receive time, the clock a live strategy ran on.
        let timestamp_ns = event.received_timestamp_ns;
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
        let updates = event.payload.live_updates(ArchivedTradeSide::Aggressor);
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
    book_stream: BookStream,
    depth_levels: u16,
    depth_interval: String,
    spot_rest_url: String,
    usdm_rest_url: String,
    snapshot_limit: u16,
    /// The one category this process records (`BINANCE_CATEGORY`), or every
    /// category when unset. Production runs one process per category, so a
    /// connection lost in one cannot hide behind the other keeping the process
    /// alive.
    category: Option<BinanceCategory>,
    markets: Vec<MarketConfig>,
}

impl Config {
    fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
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
        let avro_codec = AvroCodecChoice::from_env()?;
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
        let book_stream = env_var_any(&["BINANCE_BOOK_STREAM"])
            .or(config_file.book_stream.clone())
            .map(|value| BookStream::parse(&value))
            .transpose()?
            .unwrap_or(BookStream::Diff);
        let spot_rest_url = env_var_any(&["BINANCE_SPOT_REST_URL"])
            .or(config_file.spot_rest_url.clone())
            .unwrap_or_else(|| depth_snapshot::DEFAULT_SPOT_REST_URL.to_string());
        let usdm_rest_url = env_var_any(&["BINANCE_USDM_REST_URL"])
            .or(config_file.usdm_rest_url.clone())
            .unwrap_or_else(|| depth_snapshot::DEFAULT_USDM_REST_URL.to_string());
        let snapshot_limit = env::var("BINANCE_DEPTH_SNAPSHOT_LIMIT")
            .ok()
            .map(|value| {
                value
                    .parse::<u16>()
                    .context("invalid BINANCE_DEPTH_SNAPSHOT_LIMIT")
            })
            .transpose()?
            .or(config_file.depth_snapshot_limit)
            .unwrap_or(depth_snapshot::DEFAULT_SNAPSHOT_LIMIT);
        let category = env_var_any(&["BINANCE_CATEGORY"])
            .map(|value| BinanceCategory::parse(&value))
            .transpose()?;
        let markets = parse_markets(config_file)?
            .into_iter()
            .filter(|market| category.is_none_or(|category| market.category == category))
            .collect::<Vec<_>>();
        if markets.is_empty() {
            match category {
                Some(category) => bail!(
                    "Binance config must contain at least one {} market",
                    category.as_str()
                ),
                None => bail!("Binance config must contain at least one market"),
            }
        }
        Ok(Self {
            spot_ws_url,
            usdm_ws_url,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            book_stream,
            depth_levels,
            depth_interval,
            spot_rest_url,
            usdm_rest_url,
            snapshot_limit,
            category,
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
                market_streams(
                    self.book_stream,
                    self.depth_levels,
                    &self.depth_interval,
                    symbol,
                )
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

    fn rest_url(&self, category: BinanceCategory) -> &str {
        match category {
            BinanceCategory::Spot => &self.spot_rest_url,
            BinanceCategory::Usdm => &self.usdm_rest_url,
        }
    }
}

/// The streams one market subscribes to.
fn market_streams(
    book_stream: BookStream,
    depth_levels: u16,
    depth_interval: &str,
    symbol: &str,
) -> Vec<String> {
    let symbol = symbol.to_ascii_lowercase();
    let book = match book_stream {
        BookStream::Diff => format!("{symbol}@depth@{depth_interval}"),
        BookStream::Partial => format!("{symbol}@depth{depth_levels}@{depth_interval}"),
    };
    vec![book, format!("{symbol}@trade")]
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
    /// `diff` (the default) or `partial`.
    #[serde(default)]
    book_stream: Option<String>,
    #[serde(default)]
    spot_rest_url: Option<String>,
    #[serde(default)]
    usdm_rest_url: Option<String>,
    #[serde(default)]
    depth_snapshot_limit: Option<u16>,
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
                book_stream: None,
                spot_rest_url: None,
                usdm_rest_url: None,
                depth_snapshot_limit: None,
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
            category: Some("spot".to_string()),
            symbol: Some("USDCUSDT".to_string()),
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
    event_timestamp_ns: Option<i64>,
    received_timestamp_ns: i64,
    category: BinanceCategory,
    symbol: String,
    source_sequence: Option<i64>,
    first_update_id: Option<i64>,
    previous_final_update_id: Option<i64>,
    st: Option<i32>,
    payload: BinancePayload,
}

impl BinanceEvent {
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
            (
                "eventTimestampNs".to_string(),
                optional_long_value(self.event_timestamp_ns),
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
            (
                "firstUpdateId".to_string(),
                optional_long_value(self.first_update_id),
            ),
            (
                "previousFinalUpdateId".to_string(),
                optional_long_value(self.previous_final_update_id),
            ),
            ("st".to_string(), optional_value(self.st.map(Value::Int))),
            ("payload".to_string(), payload),
        ])
    }
}

type BinancePayload = LevelPayload<BinanceTradeExtra>;

#[derive(Clone)]
struct BinanceTradeExtra {
    buyer_is_maker: bool,
    /// USD-M `X`; `None` on spot, which sends no trade type.
    trade_type: Option<String>,
    /// Spot `M`; `None` on USD-M, which does not send it.
    ignore: Option<bool>,
}

impl TradeExtra for BinanceTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            (
                "buyerIsMaker".to_string(),
                Value::Boolean(self.buyer_is_maker),
            ),
            (
                "tradeType".to_string(),
                optional_value(self.trade_type.map(Value::String)),
            ),
            (
                "ignore".to_string(),
                optional_value(self.ignore.map(Value::Boolean)),
            ),
        ]
    }

    fn is_book_trade(&self) -> bool {
        is_book_trade_type(self.trade_type.as_deref())
    }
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
    #[serde(rename = "pu", default)]
    previous_final_update_id: Option<i64>,
    #[serde(rename = "st", default)]
    st: Option<i32>,
}

#[derive(Deserialize)]
struct WsTrade {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "E", default)]
    event_time_ms: Option<i64>,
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
    /// USD-M only: `MARKET` for an order-book trade. `NA` trades carry a zero
    /// price and size; insurance fund and ADL trades are not order-book trades
    /// either. See `docs/reference/binance-streams.md`.
    #[serde(rename = "X", default)]
    trade_type: Option<String>,
    /// Spot only: Binance documents it as "Ignore".
    #[serde(rename = "M", default)]
    ignore: Option<bool>,
    #[serde(rename = "st", default)]
    st: Option<i32>,
}

/// One background rotating writer for a Binance market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "binance-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join(market.category.as_str()).join("events"),
            market_dir: market.symbol.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "binance".to_string()),
                ("category".to_string(), market.category.as_str().to_string()),
                ("symbol".to_string(), market.symbol.clone()),
                (
                    "instrument".to_string(),
                    format!(
                        "BINANCE.{}",
                        market.category.instrument_symbol(&market.symbol)
                    ),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Binance",
        },
    )
}

fn levels_from_ws(values: Vec<[String; 2]>, field: &str) -> Result<Vec<Level>> {
    values
        .into_iter()
        .map(|[price, size]| {
            Ok(Level {
                price: parse_decimal_f64(VENUE, &price, field)?,
                size: parse_decimal_f64(VENUE, &size, field)?,
            })
        })
        .collect()
}

fn side_from_buyer_is_maker(buyer_is_maker: bool) -> Side {
    if buyer_is_maker {
        Side::Sell
    } else {
        Side::Buy
    }
}

/// The names in `data` that are not in `known`.
fn unknown_fields<'a>(data: &'a JsonValue, known: &[&str]) -> Vec<&'a str> {
    data.as_object()
        .into_iter()
        .flat_map(|fields| fields.keys())
        .map(String::as_str)
        .filter(|name| !known.contains(name))
        .collect()
}

fn stream_symbol(stream: &str) -> Result<String> {
    let symbol = stream
        .split_once('@')
        .map(|(symbol, _)| symbol)
        .ok_or_else(|| anyhow!("Binance stream missing symbol: {stream}"))?;
    Ok(normalize_symbol(symbol))
}

fn normalize_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::level_events::LevelChange;

    #[test]
    fn reloading_config_does_not_reclaim_the_archive() {
        crate::test_env::assert_reload_keeps_the_archive(
            "binance",
            &["BINANCE_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
            || Config::from_env().map(|config| config.data_dir),
        );
    }

    const SPOT_AND_PERP: &str = r#"{"markets": [
        {"category": "spot", "symbol": "BTCUSDT"},
        {"category": "perp", "symbol": "BTCUSDT"}
    ]}"#;

    /// Spot's connection closing must end the process, not just spot's loop:
    /// otherwise USD-M keeps the process alive, systemd never restarts it, and
    /// spot is not recorded until someone notices.
    #[test]
    fn a_close_frame_on_one_category_ends_the_recorder() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (spot, usdm) = runtime.block_on(async {
            (
                crate::test_env::venue_socket(1, 0).await,
                crate::test_env::venue_socket(0, 0).await,
            )
        });
        let (root, result) = crate::test_env::run_recorder(
            &runtime,
            "binance_close",
            "BINANCE_MARKET_DATA_CONFIG",
            SPOT_AND_PERP,
            &[
                ("BINANCE_SPOT_WS_URL", Some(&spot.url)),
                ("BINANCE_USDM_WS_URL", Some(&usdm.url)),
                ("BINANCE_WS_URL", None),
                ("BINANCE_BOOK_STREAM", Some("partial")),
                ("BINANCE_CATEGORY", None),
            ],
            run_from_env,
        );
        let error = result.expect_err("a closed connection is an error");
        assert!(
            error
                .to_string()
                .contains("Binance spot websocket closed by the venue"),
            "{error:#}"
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn a_category_recorder_connects_and_claims_only_its_category() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (spot, usdm) = runtime.block_on(async {
            (
                crate::test_env::venue_socket(1, 0).await,
                crate::test_env::venue_socket(0, 0).await,
            )
        });
        let (root, result) = crate::test_env::run_recorder(
            &runtime,
            "binance_category",
            "BINANCE_MARKET_DATA_CONFIG",
            SPOT_AND_PERP,
            &[
                ("BINANCE_SPOT_WS_URL", Some(&spot.url)),
                ("BINANCE_USDM_WS_URL", Some(&usdm.url)),
                ("BINANCE_WS_URL", None),
                ("BINANCE_BOOK_STREAM", Some("partial")),
                ("BINANCE_CATEGORY", Some("spot")),
            ],
            run_from_env,
        );
        result.expect_err("a closed connection is an error");
        let ordering = std::sync::atomic::Ordering::SeqCst;
        assert_eq!(spot.connections.load(ordering), 1);
        assert_eq!(
            usdm.connections.load(ordering),
            0,
            "perp is another process's"
        );
        let venue = root.join("market_data").join("binance");
        assert!(venue.join("spot").join(".writer.lock").exists());
        assert!(!venue.join("usdm").exists(), "nothing written for perp");
        let _ = fs::remove_dir_all(root);
    }

    fn sample_events() -> Vec<BinanceEvent> {
        vec![
            BinanceEvent {
                timestamp_ns: 1_000,
                event_timestamp_ns: Some(1_500),
                received_timestamp_ns: 2_000,
                category: BinanceCategory::Usdm,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                first_update_id: Some(40),
                previous_final_update_id: Some(39),
                st: Some(1),
                payload: BinancePayload::Snapshot {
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
            BinanceEvent {
                timestamp_ns: 1_000,
                event_timestamp_ns: Some(1_500),
                received_timestamp_ns: 2_000,
                category: BinanceCategory::Usdm,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                first_update_id: None,
                previous_final_update_id: None,
                st: Some(1),
                payload: BinancePayload::Trade {
                    side: Side::Sell,
                    price: 100.5,
                    size: 1.5,
                    trade_id: "t1".to_string(),
                    extra: BinanceTradeExtra {
                        buyer_is_maker: true,
                        trade_type: Some("MARKET".to_string()),
                        ignore: None,
                    },
                },
            },
            // A trade Binance did not print a price or size for.
            BinanceEvent {
                timestamp_ns: 1_000,
                event_timestamp_ns: Some(1_500),
                received_timestamp_ns: 2_000,
                category: BinanceCategory::Usdm,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(43),
                first_update_id: None,
                previous_final_update_id: None,
                st: Some(1),
                payload: BinancePayload::Trade {
                    side: Side::Buy,
                    price: 0.0,
                    size: 0.0,
                    trade_id: "t2".to_string(),
                    extra: BinanceTradeExtra {
                        buyer_is_maker: false,
                        trade_type: Some("NA".to_string()),
                        ignore: None,
                    },
                },
            },
            // A trade with a price and a size that still did not print on the
            // book, so only its trade type can tell.
            BinanceEvent {
                timestamp_ns: 1_000,
                event_timestamp_ns: Some(1_500),
                received_timestamp_ns: 2_000,
                category: BinanceCategory::Usdm,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(44),
                first_update_id: None,
                previous_final_update_id: None,
                st: Some(1),
                payload: BinancePayload::Trade {
                    side: Side::Buy,
                    price: 99.0,
                    size: 2.0,
                    trade_id: "t3".to_string(),
                    extra: BinanceTradeExtra {
                        buyer_is_maker: false,
                        trade_type: Some("INSURANCE_FUND".to_string()),
                        ignore: None,
                    },
                },
            },
            // Spot: no trade type, no `st`, and `M` in place of `X`.
            BinanceEvent {
                timestamp_ns: 1_000,
                event_timestamp_ns: Some(1_500),
                received_timestamp_ns: 2_000,
                category: BinanceCategory::Spot,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                first_update_id: None,
                previous_final_update_id: None,
                st: None,
                payload: BinancePayload::Trade {
                    side: Side::Buy,
                    price: 100.5,
                    size: 1.5,
                    trade_id: "t4".to_string(),
                    extra: BinanceTradeExtra {
                        buyer_is_maker: false,
                        trade_type: None,
                        ignore: Some(true),
                    },
                },
            },
        ]
    }

    fn ws_trade(json: &str) -> WsTrade {
        serde_json::from_str(json).unwrap()
    }

    fn trade_extra(trade: WsTrade) -> BinanceTradeExtra {
        BinanceTradeExtra {
            buyer_is_maker: trade.buyer_is_maker,
            trade_type: trade.trade_type,
            ignore: trade.ignore,
        }
    }

    #[test]
    fn only_market_trades_print_on_the_book() {
        let usdm = |kind: &str| {
            trade_extra(ws_trade(&format!(
                r#"{{"e":"trade","E":1,"T":1,"s":"ETHUSDT","t":7,"p":"0","q":"0","X":"{kind}","m":false,"st":1}}"#
            )))
        };
        assert!(usdm("MARKET").is_book_trade());
        assert!(!usdm("NA").is_book_trade());
        assert!(!usdm("INSURANCE_FUND").is_book_trade());
        assert!(!usdm("ADL").is_book_trade());
        // Spot trades carry no trade type, so they all print.
        let spot = trade_extra(ws_trade(
            r#"{"e":"trade","E":1,"s":"BTCUSDT","t":7,"p":"1","q":"1","T":1,"m":false,"M":true}"#,
        ));
        assert!(spot.is_book_trade());
        assert_eq!(spot.ignore, Some(true));
    }

    #[test]
    fn the_known_field_lists_cover_every_field_the_streams_send() {
        let message = |json: &str| serde_json::from_str::<JsonValue>(json).unwrap();
        for json in [
            r#"{"e":"trade","E":1,"T":1,"s":"ETHUSDT","t":7,"p":"1","q":"1","X":"MARKET","m":false,"st":1}"#,
            r#"{"e":"trade","E":1,"s":"BTCUSDT","t":7,"p":"1","q":"1","T":1,"m":false,"M":true}"#,
        ] {
            assert!(
                unknown_fields(&message(json), TRADE_FIELDS).is_empty(),
                "{json}"
            );
        }
        for json in [
            r#"{"e":"depthUpdate","E":1,"T":1,"s":"ETHUSDT","ps":"ETHUSDT","U":10,"u":12,"pu":9,"b":[],"a":[],"st":1}"#,
            r#"{"lastUpdateId":10,"bids":[],"asks":[]}"#,
        ] {
            assert!(
                unknown_fields(&message(json), DEPTH_FIELDS).is_empty(),
                "{json}"
            );
        }
        assert_eq!(
            unknown_fields(&message(r#"{"e":"trade","zz":1}"#), TRADE_FIELDS),
            vec!["zz"]
        );
    }

    #[test]
    fn usdm_streams_archive_the_fields_the_recorder_reads() {
        let trade = ws_trade(
            r#"{"e":"trade","E":2,"T":1,"s":"ETHUSDT","t":7,"p":"1","q":"1","X":"MARKET","m":false,"st":1}"#,
        );
        assert_eq!(trade.event_time_ms, Some(2));
        assert_eq!(trade.st, Some(1));
        let depth: WsDepth = serde_json::from_str(
            r#"{"e":"depthUpdate","E":2,"T":1,"s":"ETHUSDT","U":10,"u":12,"pu":9,"b":[],"a":[],"st":1}"#,
        )
        .unwrap();
        assert_eq!(depth.update_id, Some(10));
        assert_eq!(depth.previous_final_update_id, Some(9));
        assert_eq!(depth.st, Some(1));
    }

    #[test]
    fn an_archived_trade_replays_only_when_it_printed_on_the_book() {
        use algo_mm_core::InstrumentId;

        let schema =
            Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc")).unwrap();
        let dir = std::env::temp_dir().join(format!(
            "binance-archive-{}-{}",
            std::process::id(),
            now_timestamp_ns().unwrap()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("events.avro");
        let mut writer = apache_avro::Writer::with_codec(&schema, Vec::new(), Codec::Null);
        for (sequence_number, event) in sample_events().into_iter().enumerate() {
            writer
                .append(event.to_avro(sequence_number as i64))
                .unwrap();
        }
        fs::write(&path, writer.into_inner().unwrap()).unwrap();

        let updates = crate::replay::replay_binance_archive_file(
            &path,
            &InstrumentId::from("BINANCE.MONUSDTP"),
        )
        .unwrap();
        fs::remove_dir_all(&dir).unwrap();

        // The snapshot, the `MARKET` trade and the spot trade; the `NA` and
        // `INSURANCE_FUND` trades print nothing.
        assert_eq!(updates.len(), 3, "{updates:?}");
        assert!(updates[0].as_book_snapshot().is_some());
        let prices = updates[1..]
            .iter()
            .map(|update| update.as_trade_update().unwrap().price)
            .collect::<Vec<_>>();
        assert_eq!(prices, vec![100.5, 100.5]);
    }

    /// A USD-M MONUSDT event received at `received_timestamp_ns`.
    fn event_at(received_timestamp_ns: i64, payload: BinancePayload) -> BinanceEvent {
        BinanceEvent {
            timestamp_ns: received_timestamp_ns,
            event_timestamp_ns: None,
            received_timestamp_ns,
            category: BinanceCategory::Usdm,
            symbol: "MONUSDT".to_string(),
            source_sequence: None,
            first_update_id: None,
            previous_final_update_id: None,
            st: None,
            payload,
        }
    }

    /// Write `events` as the segment `start_ns..end_ns` of MONUSDT under `root`.
    fn write_segment(
        root: &std::path::Path,
        start_ns: i64,
        end_ns: i64,
        events: Vec<BinanceEvent>,
    ) {
        let schema =
            Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc")).unwrap();
        let dir = crate::avro_files::dated_partition_dir(
            &root.join("binance/usdm/events/MONUSDT"),
            start_ns,
        )
        .unwrap();
        fs::create_dir_all(&dir).unwrap();
        let mut writer = apache_avro::Writer::with_codec(&schema, Vec::new(), Codec::Null);
        for (sequence_number, event) in events.into_iter().enumerate() {
            writer
                .append(event.to_avro(sequence_number as i64))
                .unwrap();
        }
        fs::write(
            dir.join(format!("{start_ns}_{end_ns}.avro")),
            writer.into_inner().unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn replay_seeds_from_the_newest_snapshot_before_the_start() {
        use algo_mm_core::InstrumentId;
        use algo_mm_engine::MarketDataPacket;

        const SECOND: i64 = 1_000_000_000;
        // 2026-10-26 00:00 UTC, a segment boundary.
        let segment = 1_792_972_800 * SECOND;
        let next = segment + 900 * SECOND;
        let root = std::env::temp_dir().join(format!(
            "binance-seed-{}-{}",
            std::process::id(),
            now_timestamp_ns().unwrap()
        ));
        let book = |bid: f64| BinancePayload::Snapshot {
            bids: vec![Level {
                price: bid,
                size: 1.0,
            }],
            asks: vec![Level {
                price: bid + 1.0,
                size: 1.0,
            }],
        };
        let change = |price: f64| BinancePayload::L2Update {
            changes: vec![LevelChange {
                side: Side::Buy,
                price,
                size: 2.0,
            }],
        };
        write_segment(
            &root,
            segment,
            next,
            vec![
                event_at(segment + 10 * SECOND, book(100.0)),
                event_at(segment + 20 * SECOND, change(100.5)),
                event_at(segment + 890 * SECOND, book(200.0)),
                event_at(segment + 895 * SECOND, change(200.5)),
            ],
        );
        write_segment(
            &root,
            next,
            next + 900 * SECOND,
            vec![
                event_at(next + 5 * SECOND, change(201.0)),
                event_at(next + 20 * SECOND, change(202.0)),
            ],
        );
        // After an hour with no recording.
        let later = next + 4 * 900 * SECOND;
        write_segment(
            &root,
            later,
            later + 900 * SECOND,
            vec![event_at(later + 5 * SECOND, change(300.0))],
        );
        let instrument = InstrumentId::from("BINANCE.MONUSDTP");
        let load = |start_ns: i64, continuing: bool| {
            crate::replay::load_binance_test_packets(
                &root,
                &instrument,
                start_ns as u64,
                (later + 60 * SECOND) as u64,
                continuing,
            )
            .unwrap()
        };
        let times = |packets: Vec<MarketDataPacket>| {
            packets
                .iter()
                .map(|packet| (packet.timestamp() as i64 - segment) / SECOND)
                .collect::<Vec<_>>()
        };

        // Within a segment: from the snapshot at 10 s, not the start at 15 s.
        let packets = load(segment + 15 * SECOND, false);
        assert!(packets[0].updates()[0].as_book_snapshot().is_some());
        assert_eq!(times(packets)[..3], [10, 20, 890]);
        // Across segments: the start's segment holds no snapshot before it.
        let packets = load(next + 10 * SECOND, false);
        assert!(packets[0].updates()[0].as_book_snapshot().is_some());
        assert_eq!(times(packets)[..4], [890, 895, 905, 920]);
        // A later window of a continuous replay already holds the book.
        assert_eq!(times(load(next + 10 * SECOND, true))[..1], [920]);
        // A snapshot from before a gap in the recording does not seed.
        assert_eq!(
            times(load(later + 1, false)),
            vec![(later - segment) / SECOND + 5]
        );
        // Before any snapshot, replay starts where it was asked to.
        assert_eq!(times(load(segment + 5 * SECOND, false))[..2], [10, 20]);
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn recorded_events_match_the_schema() {
        let schema =
            Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc")).unwrap();
        for (sequence_number, event) in sample_events().into_iter().enumerate() {
            let value = event.to_avro(sequence_number as i64);
            assert!(value.validate(&schema), "{value:?}");
        }
    }
}
