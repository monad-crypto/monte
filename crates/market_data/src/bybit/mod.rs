//! The Bybit recorder: spot and linear books and trades.
//!
//! Each market's book is merged from several of Bybit's depths
//! ([`merged_book`]), and what reaches the archive and the live stream is
//! the merged book: written whole when it starts, after a depth deeper than
//! one restarts, and every minute, and as the level changes each message makes
//! to it in between. A message that changes nothing is not recorded.

mod merged_book;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::{ArchivedTradeSide, Level, LevelPayload, TradeExtra};
use crate::live_publish::{BestEffortNatsPublisher, LiveEnvelopeMeta, new_publisher_session_id};
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, env_var_any, json_scalar_to_string, now_timestamp_ns,
    optional_long_value, parse_decimal_f64, parse_segment_duration_env, timestamp_ms_to_ns,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use algo_mm_core::Side;
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt, future::try_join_all};
use merged_book::{BYBIT_DEPTHS, DepthMessage, MergedBook, MergedUpdate};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::{
    collections::HashMap,
    env,
    fs::{self},
    path::PathBuf,
};
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Error as WsError, Message},
};

/// The venue as error messages name it.
const VENUE: &str = "Bybit";
const BYBIT_DATA_DIR_NAME: &str = "bybit";
const DEFAULT_SPOT_WS_URL: &str = "wss://stream.bybit.com/v5/public/spot";
const DEFAULT_LINEAR_WS_URL: &str = "wss://stream.bybit.com/v5/public/linear";
/// How often minute images are checked.
const IMAGE_TICK: Duration = Duration::from_millis(100);
const IMAGE_INTERVAL_NS: i64 = 60 * 1_000_000_000;
const MAX_SUBSCRIBE_ARGS_PER_REQUEST: usize = 10;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    // One writer per venue tree; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/bybit_market_event.avsc"))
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
    orderbook_depths: Vec<u16>,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    /// Topics whose book lost a delta, to resubscribe for a venue snapshot.
    resubscribe: Vec<String>,
}

impl CategoryApp {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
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
                        MarketRuntime::new(
                            &config,
                            schema,
                            market.clone(),
                            publisher.clone(),
                            publisher_session_id.clone(),
                            recording_start_ns,
                        )?,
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
                orderbook_depths: config.orderbook_depths.clone(),
                publisher: publisher.clone(),
                publisher_session_id: publisher_session_id.clone(),
                resubscribe: Vec::new(),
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
        let mut shutdown = ShutdownSignal::new()?;
        let (mut ws, _) = connect_async(&self.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))?;

        let args = self
            .markets
            .values()
            .flat_map(|market| self.market_topics(&market.config.symbol))
            .collect::<Vec<_>>();
        self.send_op(
            &mut ws,
            "subscribe",
            &args,
            &format!("Bybit {}", self.category.as_str()),
        )
        .await?;

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut heartbeat = interval(Duration::from_secs(20));
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut image_tick = interval(IMAGE_TICK);
        image_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut config_refresh = spawn_config_watcher(
            &["BYBIT_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
            || async { Config::from_env() },
        )?;
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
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
                    self.resubscribe_lost_books(&mut ws).await?;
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
            || new_config.orderbook_depths != self.orderbook_depths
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
        let args = self.market_topics(&market.symbol);
        self.send_op(ws, "subscribe", &args, &format!("Bybit {}", market.symbol))
            .await?;
        Ok(())
    }

    /// A market's book topic at each depth, then its trades.
    fn market_topics(&self, symbol: &str) -> Vec<String> {
        self.orderbook_depths
            .iter()
            .map(|depth| format!("orderbook.{depth}.{symbol}"))
            .chain([format!("publicTrade.{symbol}")])
            .collect()
    }

    /// Resubscribe each book that lost a delta, which brings a new venue
    /// snapshot of it.
    async fn resubscribe_lost_books<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.resubscribe.is_empty() {
            return Ok(());
        }
        let topics = std::mem::take(&mut self.resubscribe);
        let description = format!("Bybit {} lost books", self.category.as_str());
        self.send_op(ws, "unsubscribe", &topics, &description)
            .await?;
        self.send_op(ws, "subscribe", &topics, &description).await
    }

    async fn send_op<S>(
        &self,
        ws: &mut S,
        op: &str,
        args: &[String],
        description: &str,
    ) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        for chunk in subscription_arg_batches(args) {
            ws.send(Message::Text(
                json!({
                    "op": op,
                    "args": chunk,
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to {op} {description}"))?;
        }
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let recording_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.symbol.clone(),
            MarketRuntime::new(
                config,
                self.schema,
                market,
                self.publisher.clone(),
                self.publisher_session_id.clone(),
                recording_start_ns,
            )?,
        );
        Ok(())
    }

    /// Write the merged book of each market whose minute image is due.
    fn write_due_images(&mut self, now_ns: i64) -> Result<()> {
        let category = self.category;
        for market in self.markets.values_mut() {
            if market.next_image_ns.is_none_or(|due_ns| now_ns < due_ns) {
                continue;
            }
            market.next_image_ns = Some(next_image_ns(now_ns));
            let Some((bids, asks)) = market.book.image() else {
                continue;
            };
            let event = BybitEvent {
                timestamp_ns: now_ns,
                received_timestamp_ns: now_ns,
                category,
                symbol: market.config.symbol.clone(),
                source_sequence: market.book.seq(),
                update_id: None,
                book_depth: None,
                payload: BybitPayload::Snapshot { bids, asks },
            };
            market.append_event(event)?;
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
        let timestamp_ns = timestamp_ms_to_ns(VENUE, message.cts.unwrap_or(message.ts))?;
        let depth = topic_depth(&message.topic)?;
        let snapshot = match message.message_type.as_str() {
            "snapshot" => true,
            "delta" => false,
            other => {
                bail!("unsupported Bybit orderbook type {other}");
            }
        };
        let source_sequence = message.data.seq;
        let update_id = message.data.update_id;
        // Unlike trades, nothing here is dropped as older than the lookback:
        // a consumer applies each change to the book the records before it
        // built.
        let applied = market.book.apply(DepthMessage {
            depth,
            snapshot,
            seq: source_sequence,
            update_id,
            bids: levels_from_ws(message.data.bids, "orderbook bid")?,
            asks: levels_from_ws(message.data.asks, "orderbook ask")?,
        })?;
        if applied.lost_delta {
            eprintln!(
                "{VENUE} {} {symbol} lost an orderbook.{depth} delta before u={}; \
                 dropping that depth until a new venue snapshot",
                self.category.as_str(),
                update_id.unwrap_or_default()
            );
            self.resubscribe.push(message.topic);
        }
        let payload = match applied.update {
            MergedUpdate::Snapshot { bids, asks } => {
                if market.next_image_ns.is_none() {
                    market.next_image_ns = Some(next_image_ns(received_timestamp_ns));
                }
                BybitPayload::Snapshot { bids, asks }
            }
            MergedUpdate::Changes(changes) if changes.is_empty() => return Ok(()),
            MergedUpdate::Changes(changes) => BybitPayload::L2Update { changes },
        };
        market.append_event(BybitEvent {
            timestamp_ns,
            received_timestamp_ns,
            category: self.category,
            symbol,
            source_sequence,
            update_id,
            book_depth: Some(depth),
            payload,
        })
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
            let timestamp_ns = timestamp_ms_to_ns(VENUE, trade.timestamp_ms)?;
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
                book_depth: None,
                payload: BybitPayload::Trade {
                    side: side_from_bybit_code(&trade.side)?,
                    price: parse_decimal_f64(VENUE, &trade.price, "trade price")?,
                    size: parse_decimal_f64(VENUE, &trade.size, "trade size")?,
                    trade_id: json_scalar_to_string(&trade.trade_id),
                    extra: BybitTradeExtra {
                        tick_direction: trade.tick_direction,
                        block_trade: trade.block_trade,
                        rpi: trade.rpi,
                    },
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
    book: MergedBook,
    /// When the next minute image is due, once the merged book has started.
    next_image_ns: Option<i64>,
}

impl MarketRuntime {
    fn new(
        config: &Config,
        schema: &'static Schema,
        market: MarketConfig,
        publisher: BestEffortNatsPublisher,
        publisher_session_id: String,
        recording_start_ns: i64,
    ) -> Result<Self> {
        Ok(Self {
            writer: new_background(
                schema,
                config.avro_codec.codec(),
                config.data_dir.clone(),
                &market,
                recording_start_ns,
                config.segment_duration,
            )?,
            config: market,
            publisher,
            publisher_session_id,
            sequence_number: 0,
            book: MergedBook::new(&config.orderbook_depths),
            next_image_ns: None,
        })
    }

    fn append_event(&mut self, event: BybitEvent) -> Result<()> {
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
        let updates = event.payload.live_updates(ArchivedTradeSide::Aggressor);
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
    /// The book depths merged, ascending.
    orderbook_depths: Vec<u16>,
    markets: Vec<MarketConfig>,
}

impl Config {
    fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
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
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = env::var("INITIAL_LOOKBACK_SECONDS")
            .ok()
            .map(|value| {
                let secs: u64 = value.parse().context("invalid INITIAL_LOOKBACK_SECONDS")?;
                Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
            })
            .transpose()?
            .unwrap_or_else(|| Duration::from_secs(5));
        let orderbook_depths = orderbook_depths(
            env::var("BYBIT_ORDERBOOK_DEPTHS").ok().as_deref(),
            config_file.orderbook_depths.as_deref(),
        )?;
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
            orderbook_depths,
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
    orderbook_depths: Option<Vec<u16>>,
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
                orderbook_depths: None,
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

/// The depths to merge: `BYBIT_ORDERBOOK_DEPTHS` (comma-separated), else the
/// config file's `orderbook_depths`, else every depth Bybit serves.
fn orderbook_depths(env_value: Option<&str>, config_value: Option<&[u16]>) -> Result<Vec<u16>> {
    let mut depths = match (env_value, config_value) {
        (Some(value), _) => value
            .split(',')
            .map(|depth| {
                depth
                    .trim()
                    .parse::<u16>()
                    .with_context(|| format!("invalid BYBIT_ORDERBOOK_DEPTHS {value}"))
            })
            .collect::<Result<Vec<_>>>()?,
        (None, Some(depths)) => depths.to_vec(),
        (None, None) => BYBIT_DEPTHS.to_vec(),
    };
    depths.sort_unstable();
    depths.dedup();
    if depths.is_empty() {
        bail!("Bybit orderbook depths must name at least one depth");
    }
    if let Some(depth) = depths.iter().find(|depth| !BYBIT_DEPTHS.contains(depth)) {
        bail!("Bybit serves no orderbook depth {depth}; it serves {BYBIT_DEPTHS:?}");
    }
    Ok(depths)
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
    /// The depth whose message made this record; `None` for a trade or a
    /// minute image.
    book_depth: Option<u16>,
    payload: BybitPayload,
}

impl BybitEvent {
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
            ("updateId".to_string(), optional_long_value(self.update_id)),
            (
                "bookDepth".to_string(),
                optional_int_value(self.book_depth.map(i32::from)),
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

type BybitPayload = LevelPayload<BybitTradeExtra>;

#[derive(Clone)]
struct BybitTradeExtra {
    tick_direction: Option<String>,
    block_trade: Option<bool>,
    rpi: Option<bool>,
}

impl TradeExtra for BybitTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            (
                "tickDirection".to_string(),
                optional_string_value(self.tick_direction),
            ),
            (
                "blockTrade".to_string(),
                optional_bool_value(self.block_trade),
            ),
            ("rpi".to_string(), optional_bool_value(self.rpi)),
        ]
    }
}

#[derive(Deserialize)]
struct WsOrderbookMessage {
    topic: String,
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

/// One background rotating writer for a Bybit market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "bybit-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join(market.category.as_str()).join("events"),
            market_dir: market.symbol.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "bybit".to_string()),
                ("category".to_string(), market.category.as_str().to_string()),
                ("symbol".to_string(), market.symbol.clone()),
                (
                    "instrument".to_string(),
                    format!(
                        "BYBIT.{}",
                        market.category.instrument_symbol(&market.symbol)
                    ),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Bybit",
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

fn optional_string_value(value: Option<String>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(Value::String(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn optional_int_value(value: Option<i32>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(Value::Int(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn optional_bool_value(value: Option<bool>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(Value::Boolean(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn side_from_bybit_code(value: &str) -> Result<Side> {
    match value.trim().to_ascii_lowercase().as_str() {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        other => bail!("unsupported Bybit side {other}"),
    }
}

fn normalize_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

/// The depth an `orderbook.<depth>.<symbol>` topic names.
fn topic_depth(topic: &str) -> Result<u16> {
    topic
        .split('.')
        .nth(1)
        .and_then(|depth| depth.parse().ok())
        .with_context(|| format!("Bybit orderbook topic {topic} names no depth"))
}

/// The first minute boundary after `now_ns`.
fn next_image_ns(now_ns: i64) -> i64 {
    now_ns - now_ns.rem_euclid(IMAGE_INTERVAL_NS) + IMAGE_INTERVAL_NS
}

fn subscription_arg_batches(args: &[String]) -> impl Iterator<Item = &[String]> {
    args.chunks(MAX_SUBSCRIBE_ARGS_PER_REQUEST)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::level_events::LevelChange;

    #[test]
    fn reloading_config_does_not_reclaim_the_archive() {
        crate::test_env::assert_reload_keeps_the_archive(
            "bybit",
            &["BYBIT_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
            || Config::from_env().map(|config| config.data_dir),
        );
    }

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

    #[test]
    fn every_depth_bybit_serves_is_merged_by_default() {
        assert_eq!(
            orderbook_depths(None, None).unwrap(),
            vec![1, 50, 200, 1000]
        );
        assert_eq!(
            orderbook_depths(Some("1000, 1,50,1"), Some(&[200])).unwrap(),
            vec![1, 50, 1000]
        );
        assert_eq!(orderbook_depths(None, Some(&[50])).unwrap(), vec![50]);
        assert!(orderbook_depths(Some("500"), None).is_err());
        assert!(orderbook_depths(None, Some(&[])).is_err());
    }

    #[test]
    fn an_orderbook_topic_names_its_depth() {
        assert_eq!(topic_depth("orderbook.1000.BTCUSDT").unwrap(), 1000);
        assert!(topic_depth("orderbook.rpi.BTCUSDT").is_err());
    }

    #[test]
    fn images_fall_on_minute_boundaries() {
        assert_eq!(next_image_ns(0), IMAGE_INTERVAL_NS);
        assert_eq!(next_image_ns(IMAGE_INTERVAL_NS - 1), IMAGE_INTERVAL_NS);
        assert_eq!(next_image_ns(IMAGE_INTERVAL_NS), 2 * IMAGE_INTERVAL_NS);
    }

    fn sample_events() -> Vec<BybitEvent> {
        vec![
            BybitEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: BybitCategory::Linear,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                update_id: Some(7),
                book_depth: Some(50),
                payload: BybitPayload::Snapshot {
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
            BybitEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: BybitCategory::Linear,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                update_id: Some(7),
                book_depth: Some(1000),
                payload: BybitPayload::L2Update {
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
            BybitEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: BybitCategory::Linear,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                update_id: Some(7),
                book_depth: None,
                payload: BybitPayload::Trade {
                    side: Side::Sell,
                    price: 100.5,
                    size: 1.5,
                    trade_id: "t1".to_string(),
                    extra: BybitTradeExtra {
                        tick_direction: Some("PlusTick".to_string()),
                        block_trade: Some(false),
                        rpi: None,
                    },
                },
            },
        ]
    }

    /// Feed `messages` through a merged book as the recorder does, and write
    /// what it records, at one second apart from `start_ns`, as a MONUSDT
    /// perp segment under `root`.
    fn record_segment(root: &std::path::Path, start_ns: i64, messages: Vec<DepthMessage>) {
        const SECOND: i64 = 1_000_000_000;
        let schema =
            Schema::parse_str(include_str!("../../schemas/bybit_market_event.avsc")).unwrap();
        let dir = crate::avro_files::dated_partition_dir(
            &root.join("bybit/linear/events/MONUSDT"),
            start_ns,
        )
        .unwrap();
        fs::create_dir_all(&dir).unwrap();
        let mut book = MergedBook::new(&[1, 50]);
        let mut writer = apache_avro::Writer::with_codec(&schema, Vec::new(), Codec::Null);
        let mut sequence_number = 0;
        let mut append = |received_timestamp_ns: i64, book_depth, payload| {
            let event = BybitEvent {
                timestamp_ns: received_timestamp_ns,
                received_timestamp_ns,
                category: BybitCategory::Linear,
                symbol: "MONUSDT".to_string(),
                source_sequence: None,
                update_id: None,
                book_depth,
                payload,
            };
            writer.append(event.to_avro(sequence_number)).unwrap();
            sequence_number += 1;
        };
        for (index, message) in messages.into_iter().enumerate() {
            let received_timestamp_ns = start_ns + index as i64 * SECOND;
            let depth = message.depth;
            match book.apply(message).unwrap().update {
                MergedUpdate::Snapshot { bids, asks } => append(
                    received_timestamp_ns,
                    Some(depth),
                    BybitPayload::Snapshot { bids, asks },
                ),
                MergedUpdate::Changes(changes) if changes.is_empty() => {}
                MergedUpdate::Changes(changes) => append(
                    received_timestamp_ns,
                    Some(depth),
                    BybitPayload::L2Update { changes },
                ),
            }
        }
        // A minute image, as `write_due_images` writes it.
        let (bids, asks) = book.image().unwrap();
        append(
            start_ns + 60 * SECOND,
            None,
            BybitPayload::Snapshot { bids, asks },
        );
        let end_ns = start_ns + 900 * SECOND;
        fs::write(
            dir.join(format!("{start_ns}_{end_ns}.avro")),
            writer.into_inner().unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn replay_seeds_from_the_newest_minute_image() {
        use algo_mm_core::InstrumentId;

        const SECOND: i64 = 1_000_000_000;
        // 2026-10-29 00:00 UTC, a segment boundary.
        let segment = 1_793_232_000 * SECOND;
        let root = std::env::temp_dir().join(format!(
            "bybit-seed-{}-{}",
            std::process::id(),
            now_timestamp_ns().unwrap()
        ));
        let level = |price: f64, size: f64| Level { price, size };
        let message =
            |depth, snapshot, update_id, bids: Vec<Level>, asks: Vec<Level>| DepthMessage {
                depth,
                snapshot,
                seq: Some(update_id),
                update_id: Some(update_id),
                bids,
                asks,
            };
        record_segment(
            &root,
            segment,
            vec![
                message(1, true, 1, vec![level(100.0, 1.0)], vec![level(101.0, 1.0)]),
                message(
                    50,
                    true,
                    2,
                    vec![level(100.0, 1.0), level(99.0, 2.0)],
                    vec![level(101.0, 1.0)],
                ),
                message(50, false, 3, vec![level(98.0, 3.0)], vec![]),
                // Depth 1 restating the touch changes nothing, and is not recorded.
                message(1, true, 4, vec![level(100.0, 1.0)], vec![level(101.0, 1.0)]),
            ],
        );
        let packets = crate::replay::load_bybit_test_packets(
            &root,
            &InstrumentId::from("BYBIT.MONUSDTP"),
            (segment + 61 * SECOND) as u64,
            (segment + 120 * SECOND) as u64,
        )
        .unwrap();
        fs::remove_dir_all(&root).unwrap();

        // From the image at 60 s, not the start at 61 s, and holding every
        // level the depths merged.
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].timestamp() as i64, segment + 60 * SECOND);
        let snapshot = packets[0].updates()[0].as_book_snapshot().unwrap();
        let prices = |levels: &[algo_mm_feed::FeedBookLevel]| {
            levels.iter().map(|level| level.price).collect::<Vec<_>>()
        };
        assert_eq!(prices(&snapshot.bids), vec![100.0, 99.0, 98.0]);
        assert_eq!(prices(&snapshot.asks), vec![101.0]);
    }

    #[test]
    fn recorded_events_match_the_schema() {
        let schema =
            Schema::parse_str(include_str!("../../schemas/bybit_market_event.avsc")).unwrap();
        for (sequence_number, event) in sample_events().into_iter().enumerate() {
            let value = event.to_avro(sequence_number as i64);
            assert!(value.validate(&schema), "{value:?}");
        }
    }
}
