use crate::avro_files::{finalize_avro_file, live_segment_end_for, live_segment_start_for};
use crate::background_avro_writer::{BackgroundAvroWriter, BackgroundAvroWriterBackend};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate,
    new_publisher_session_id,
};
use algo_mm_core::Side;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Schema as AvroSchema, Writer, types::Value};
use chrono::{Datelike, TimeZone, Utc};
use databento::{
    LiveClient,
    dbn::{
        Action as DbnAction, Mbp1Msg, PitSymbolMap, SType, Schema as DbnSchema, Side as DbnSide,
        TradeMsg,
        decode::{DbnDecoder, DecodeRecord},
    },
    live::Subscription,
};
use dotenvy::dotenv;
use serde::Deserialize;
use std::{
    collections::HashMap,
    env,
    fs::{self, File, OpenOptions},
    io::BufWriter,
    io::Cursor,
    path::{Path, PathBuf},
};
use tokio::time::{Duration, Instant, interval, sleep_until};

const DATABENTO_DATA_DIR_NAME: &str = "databento";
const DEFAULT_DATASET: &str = "EQUS.MINI";
const DEFAULT_BACKFILL_QUERY_CHUNK: Duration = Duration::from_secs(3 * 60 * 60);

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    let schema = Box::leak(Box::new(
        AvroSchema::parse_str(include_str!("../schemas/databento_market_event.avsc"))
            .context("failed to parse Databento Avro schema")?,
    ));
    App::new(config, schema)?.run().await
}

pub async fn run_backfill_from_env() -> Result<()> {
    dotenv().ok();

    let config = BackfillConfig::from_env()?;
    let schema = Box::leak(Box::new(
        AvroSchema::parse_str(include_str!("../schemas/databento_market_event.avsc"))
            .context("failed to parse Databento Avro schema")?,
    ));
    BackfillApp::new(config, schema)?.run().await
}

struct App {
    config: Config,
    markets: HashMap<String, MarketRuntime>,
}

impl App {
    fn new(config: Config, schema: &'static AvroSchema) -> Result<Self> {
        let capture_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("databento-market-data-writer");
        let publisher_session_id = new_publisher_session_id("databento");
        let markets = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.raw_symbol.clone(),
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
                        side_inferer: DatabentoTradeSideInferer::default(),
                    },
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        Ok(Self { config, markets })
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let close_result = self.close_writers();
        result.and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut client = LiveClient::builder()
            .key_from_env()
            .context("DATABENTO_API_KEY is required")?
            .dataset(self.config.dataset.as_str())
            .build()
            .await
            .with_context(|| format!("failed to connect Databento {}", self.config.dataset))?;

        let symbols = self
            .config
            .markets
            .iter()
            .map(|market| market.raw_symbol.as_str())
            .collect::<Vec<_>>();
        client
            .subscribe(
                Subscription::builder()
                    .symbols(symbols.clone())
                    .schema(DbnSchema::Mbp1)
                    .stype_in(SType::RawSymbol)
                    .build(),
            )
            .await
            .context("failed to subscribe Databento MBP-1")?;
        client
            .subscribe(
                Subscription::builder()
                    .symbols(symbols)
                    .schema(DbnSchema::Trades)
                    .stype_in(SType::RawSymbol)
                    .build(),
            )
            .await
            .context("failed to subscribe Databento Trades")?;
        client
            .start()
            .await
            .context("failed to start Databento live session")?;

        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut symbol_map = PitSymbolMap::new();
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                _ = async {
                    if let Some(stop_at) = stop_at {
                        sleep_until(stop_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => break,
                record = client.next_record() => {
                    let Some(record) = record.context("Databento live stream error")? else {
                        bail!("Databento live stream closed");
                    };
                    if let Some(mbp1) = record.get::<Mbp1Msg>() {
                        self.handle_mbp1(&symbol_map, mbp1)?;
                    } else if let Some(trade) = record.get::<TradeMsg>() {
                        self.handle_trade(&symbol_map, trade)?;
                    } else {
                        symbol_map.on_record(record).context("failed to update Databento symbol map")?;
                    }
                }
            }
        }

        Ok(())
    }

    fn handle_mbp1(&mut self, symbol_map: &PitSymbolMap, msg: &Mbp1Msg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let Some(market) = self.markets.get_mut(&raw_symbol) else {
            return Ok(());
        };
        market.append_event(DatabentoEvent::from_mbp1(&raw_symbol, msg)?)
    }

    fn handle_trade(&mut self, symbol_map: &PitSymbolMap, msg: &TradeMsg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let Some(market) = self.markets.get_mut(&raw_symbol) else {
            return Ok(());
        };
        market.append_event(DatabentoEvent::from_trade(&raw_symbol, msg)?)
    }

    fn raw_symbol_for(&self, symbol_map: &PitSymbolMap, instrument_id: u32) -> Result<String> {
        if let Some(symbol) = symbol_map.get(instrument_id) {
            return Ok(normalize_raw_symbol(symbol));
        }
        if self.markets.len() == 1 {
            return self
                .markets
                .keys()
                .next()
                .cloned()
                .ok_or_else(|| anyhow!("Databento config has no markets"));
        }
        bail!("missing Databento symbol mapping for instrument_id {instrument_id}")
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
}

struct BackfillApp {
    config: BackfillConfig,
    schema: &'static AvroSchema,
}

impl BackfillApp {
    fn new(config: BackfillConfig, schema: &'static AvroSchema) -> Result<Self> {
        Ok(Self { config, schema })
    }

    async fn run(&self) -> Result<()> {
        let client = reqwest::Client::new();

        for market in &self.config.markets {
            self.backfill_market(&client, market).await?;
        }
        Ok(())
    }

    async fn backfill_market(&self, client: &reqwest::Client, market: &MarketConfig) -> Result<()> {
        let mut writer = RotatingAvroWriter::new(
            self.schema,
            self.config.avro_codec.codec(),
            self.config.data_dir.clone(),
            market,
            self.config.write_start_ns,
            self.config.segment_duration,
        );
        let mut sequence_number = 0;
        let mut chunk_start_ns = self.config.write_start_ns;
        while chunk_start_ns < self.config.write_end_ns {
            let chunk_end_ns = chunk_start_ns
                .saturating_add(self.config.query_chunk_ns)
                .min(self.config.write_end_ns);
            let mut events = self
                .fetch_chunk_events(client, market, chunk_start_ns, chunk_end_ns)
                .await?;
            events.sort_by_key(|event| {
                (
                    event.ts_event_ns,
                    event.sort_rank(),
                    event.source_sequence.unwrap_or_default(),
                )
            });
            for event in events {
                let timestamp_ns = event.ts_event_ns;
                writer.append(timestamp_ns, event.to_avro(sequence_number))?;
                sequence_number += 1;
            }
            chunk_start_ns = chunk_end_ns;
        }
        writer.close()
    }

    async fn fetch_chunk_events(
        &self,
        client: &reqwest::Client,
        market: &MarketConfig,
        chunk_start_ns: i64,
        chunk_end_ns: i64,
    ) -> Result<Vec<DatabentoEvent>> {
        let (mut events, mut trade_events) = tokio::try_join!(
            self.fetch_schema_events(
                client,
                market,
                DbnSchema::Mbp1,
                chunk_start_ns,
                chunk_end_ns
            ),
            self.fetch_schema_events(
                client,
                market,
                DbnSchema::Trades,
                chunk_start_ns,
                chunk_end_ns
            ),
        )?;
        events.append(&mut trade_events);
        Ok(events)
    }

    async fn fetch_schema_events(
        &self,
        client: &reqwest::Client,
        market: &MarketConfig,
        schema: DbnSchema,
        chunk_start_ns: i64,
        chunk_end_ns: i64,
    ) -> Result<Vec<DatabentoEvent>> {
        let mut events = Vec::new();
        let request_start_ns = chunk_start_ns
            .saturating_sub(self.config.request_pad_ns)
            .max(self.config.write_start_ns)
            .max(0);
        let request_end_ns = chunk_end_ns
            .saturating_add(self.config.request_pad_ns)
            .min(self.config.write_end_ns);
        let form = vec![
            ("dataset", self.config.dataset.clone()),
            ("symbols", market.raw_symbol.clone()),
            ("schema", schema.to_string()),
            ("stype_in", SType::RawSymbol.to_string()),
            ("stype_out", "instrument_id".to_string()),
            ("encoding", "dbn".to_string()),
            ("compression", "none".to_string()),
            ("start", request_start_ns.to_string()),
            ("end", request_end_ns.to_string()),
        ];
        let response = client
            .post("https://hist.databento.com/v0/timeseries.get_range")
            .basic_auth(&self.config.api_key, Some(""))
            .form(&form)
            .send()
            .await
            .with_context(|| {
                format!(
                    "failed to fetch Databento {} {} {}..{}",
                    schema, market.raw_symbol, chunk_start_ns, chunk_end_ns
                )
            })?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            bail!("Databento historical request failed with HTTP {status}: {body}");
        }
        let body = response
            .bytes()
            .await
            .context("failed to read Databento DBN body")?;
        let mut decoder = DbnDecoder::new(Cursor::new(body.as_ref()))
            .context("failed to decode Databento DBN metadata")?;
        match schema {
            DbnSchema::Mbp1 => {
                while let Some(msg) = decoder
                    .decode_record::<Mbp1Msg>()
                    .context("failed to decode Databento MBP-1 record")?
                {
                    let event = DatabentoEvent::from_mbp1(&market.raw_symbol, msg)?;
                    if event.ts_event_ns >= chunk_start_ns && event.ts_event_ns < chunk_end_ns {
                        events.push(event);
                    }
                }
            }
            DbnSchema::Trades => {
                while let Some(msg) = decoder
                    .decode_record::<TradeMsg>()
                    .context("failed to decode Databento trade record")?
                {
                    let event = DatabentoEvent::from_trade(&market.raw_symbol, msg)?;
                    if event.ts_event_ns >= chunk_start_ns && event.ts_event_ns < chunk_end_ns {
                        events.push(event);
                    }
                }
            }
            other => bail!("unsupported Databento backfill schema {other}"),
        }
        Ok(events)
    }
}

struct MarketRuntime {
    config: MarketConfig,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    writer: BackgroundAvroWriter,
    sequence_number: i64,
    side_inferer: DatabentoTradeSideInferer,
}

impl MarketRuntime {
    fn append_event(&mut self, event: DatabentoEvent) -> Result<()> {
        let sequence_number = self.sequence_number;
        self.sequence_number += 1;
        let timestamp_ns = event.ts_event_ns;
        let source_sequence = event.source_sequence;
        let live_updates = self.live_updates_for_event(&event);
        let value = event.clone().to_avro(sequence_number);
        self.writer.append(timestamp_ns, value)?;
        self.publish_live_event(&event, sequence_number, source_sequence, live_updates);
        Ok(())
    }

    fn live_updates_for_event(&mut self, event: &DatabentoEvent) -> Vec<LiveMarketDataUpdate> {
        match &event.payload {
            DatabentoPayload::Bbo {
                bid_price,
                bid_size,
                ask_price,
                ask_size,
                ..
            } => {
                self.side_inferer.observe_bbo(*bid_price, *ask_price);
                let bids = finite_positive_level(*bid_price, *bid_size)
                    .map(|level| vec![level])
                    .unwrap_or_default();
                let asks = finite_positive_level(*ask_price, *ask_size)
                    .map(|level| vec![level])
                    .unwrap_or_default();
                vec![LiveMarketDataUpdate::BookSnapshot { bids, asks }]
            }
            DatabentoPayload::Trade { side, price, size } => self
                .side_inferer
                .side_for_trade(*side, *price)
                .map(|side| {
                    vec![LiveMarketDataUpdate::Trade {
                        side: side.into(),
                        price: *price,
                        quantity: *size,
                        trade_id: None,
                    }]
                })
                .unwrap_or_default(),
        }
    }

    fn publish_live_event(
        &self,
        event: &DatabentoEvent,
        sequence_number: i64,
        source_sequence: Option<i64>,
        updates: Vec<LiveMarketDataUpdate>,
    ) {
        let meta = LiveEnvelopeMeta::new(
            "DATABENTO",
            self.config.symbol.clone(),
            sequence_number,
            &self.publisher_session_id,
            event.ts_event_ns,
            event.ts_recv_ns,
        )
        .with_market_type("equity")
        .with_source_sequence(source_sequence);
        if !updates.is_empty() {
            self.publisher.publish_envelope(meta, updates);
        }
    }
}

#[derive(Clone)]
struct Config {
    dataset: String,
    data_dir: PathBuf,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    avro_codec: AvroCodecChoice,
    markets: Vec<MarketConfig>,
}

impl Config {
    fn from_env() -> Result<Self> {
        let config_file = DatabentoMarketDataConfigFile::load_from_env()?;
        let dataset = env_var_any(&["DATABENTO_DATASET", "MARKET_DATA_DATASET"])
            .or_else(|| config_file.dataset.clone())
            .unwrap_or_else(|| DEFAULT_DATASET.to_string());
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let data_dir = market_data_root.join(DATABENTO_DATA_DIR_NAME);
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
        let markets = parse_markets(config_file)?;
        if markets.is_empty() {
            bail!("Databento config must contain at least one market");
        }
        Ok(Self {
            dataset,
            data_dir,
            run_seconds,
            segment_duration,
            avro_codec,
            markets,
        })
    }
}

#[derive(Clone)]
struct BackfillConfig {
    dataset: String,
    data_dir: PathBuf,
    api_key: String,
    write_start_ns: i64,
    write_end_ns: i64,
    query_chunk_ns: i64,
    request_pad_ns: i64,
    segment_duration: Option<Duration>,
    avro_codec: AvroCodecChoice,
    markets: Vec<MarketConfig>,
}

impl BackfillConfig {
    fn from_env() -> Result<Self> {
        let base = Config::from_env()?;
        let api_key = env::var("DATABENTO_API_KEY").context("DATABENTO_API_KEY is required")?;
        let write_start_ns = parse_i64_env("WRITE_START_NS")?;
        let write_end_ns = parse_i64_env("WRITE_END_NS")?;
        if write_start_ns < 0 {
            bail!("WRITE_START_NS must be non-negative");
        }
        if write_start_ns >= write_end_ns {
            bail!("WRITE_START_NS must be less than WRITE_END_NS");
        }
        let query_chunk_ns = parse_optional_duration_ns_env(
            &["DATABENTO_BACKFILL_CHUNK_SECONDS", "BACKFILL_CHUNK_SECONDS"],
            DEFAULT_BACKFILL_QUERY_CHUNK,
        )?;
        let request_pad_ns = parse_optional_duration_ns_env(
            &[
                "DATABENTO_BACKFILL_REQUEST_PAD_SECONDS",
                "BACKFILL_REQUEST_PAD_SECONDS",
            ],
            Duration::from_secs(1),
        )?;
        Ok(Self {
            dataset: base.dataset,
            data_dir: base.data_dir,
            api_key,
            write_start_ns,
            write_end_ns,
            query_chunk_ns,
            request_pad_ns,
            segment_duration: base.segment_duration,
            avro_codec: base.avro_codec,
            markets: base.markets,
        })
    }
}

#[derive(Clone, Deserialize)]
struct DatabentoMarketDataConfigFile {
    #[serde(default)]
    dataset: Option<String>,
    #[serde(default)]
    markets: Vec<DatabentoMarketDataConfigMarket>,
}

impl DatabentoMarketDataConfigFile {
    fn load_from_env() -> Result<Self> {
        let Some(path) =
            env_var_any(&["DATABENTO_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"]).map(PathBuf::from)
        else {
            return Ok(Self {
                dataset: Some(DEFAULT_DATASET.to_string()),
                markets: vec![DatabentoMarketDataConfigMarket {
                    raw_symbol: Some("SPY".to_string()),
                    symbol: Some("SPY".to_string()),
                }],
            });
        };
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
    }
}

#[derive(Clone, Deserialize)]
struct DatabentoMarketDataConfigMarket {
    #[serde(default, alias = "rawSymbol")]
    raw_symbol: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone, Debug)]
struct MarketConfig {
    raw_symbol: String,
    symbol: String,
}

fn parse_markets(config: DatabentoMarketDataConfigFile) -> Result<Vec<MarketConfig>> {
    Ok(config
        .markets
        .into_iter()
        .filter_map(|market| {
            let raw_symbol = market.raw_symbol.or(market.symbol.clone())?;
            let symbol = market.symbol.unwrap_or_else(|| raw_symbol.clone());
            Some(MarketConfig {
                raw_symbol: normalize_raw_symbol(&raw_symbol),
                symbol: normalize_instrument_symbol(&symbol),
            })
        })
        .collect::<Vec<_>>())
}

#[derive(Clone)]
struct DatabentoEvent {
    ts_event_ns: i64,
    ts_recv_ns: i64,
    publisher_id: i32,
    instrument_id: i64,
    raw_symbol: String,
    source_sequence: Option<i64>,
    payload: DatabentoPayload,
}

impl DatabentoEvent {
    fn from_mbp1(raw_symbol: &str, msg: &Mbp1Msg) -> Result<Self> {
        let level = &msg.levels[0];
        Ok(Self {
            ts_event_ns: ns_u64_to_i64(msg.hd.ts_event, "ts_event")?,
            ts_recv_ns: ns_u64_to_i64(msg.ts_recv, "ts_recv")?,
            publisher_id: i32::from(msg.hd.publisher_id),
            instrument_id: i64::from(msg.hd.instrument_id),
            raw_symbol: raw_symbol.to_string(),
            source_sequence: Some(i64::from(msg.sequence)),
            payload: DatabentoPayload::Bbo {
                action: dbn_action_code(msg.action()?),
                side: side_from_dbn(msg.side()?),
                event_price: msg.price_f64(),
                event_size: f64::from(msg.size),
                bid_price: level.bid_px_f64(),
                bid_size: f64::from(level.bid_sz),
                bid_count: i32::try_from(level.bid_ct).context("bid count exceeds i32")?,
                ask_price: level.ask_px_f64(),
                ask_size: f64::from(level.ask_sz),
                ask_count: i32::try_from(level.ask_ct).context("ask count exceeds i32")?,
            },
        })
    }

    fn from_trade(raw_symbol: &str, msg: &TradeMsg) -> Result<Self> {
        Ok(Self {
            ts_event_ns: ns_u64_to_i64(msg.hd.ts_event, "ts_event")?,
            ts_recv_ns: ns_u64_to_i64(msg.ts_recv, "ts_recv")?,
            publisher_id: i32::from(msg.hd.publisher_id),
            instrument_id: i64::from(msg.hd.instrument_id),
            raw_symbol: raw_symbol.to_string(),
            source_sequence: Some(i64::from(msg.sequence)),
            payload: DatabentoPayload::Trade {
                side: side_from_dbn(msg.side()?),
                price: msg.price_f64(),
                size: f64::from(msg.size),
            },
        })
    }

    fn to_avro(self, sequence_number: i64) -> Value {
        let event_type = match &self.payload {
            DatabentoPayload::Bbo { .. } => Value::Enum(1, "Bbo".to_string()),
            DatabentoPayload::Trade { .. } => Value::Enum(2, "Trade".to_string()),
        };
        let payload = match self.payload {
            DatabentoPayload::Bbo {
                action,
                side,
                event_price,
                event_size,
                bid_price,
                bid_size,
                bid_count,
                ask_price,
                ask_size,
                ask_count,
            } => Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("action".to_string(), Value::String(action)),
                    ("side".to_string(), optional_side_avro_enum(side)),
                    ("eventPrice".to_string(), Value::Double(event_price)),
                    ("eventSize".to_string(), Value::Double(event_size)),
                    ("bidPrice".to_string(), Value::Double(bid_price)),
                    ("bidSize".to_string(), Value::Double(bid_size)),
                    ("bidCount".to_string(), Value::Int(bid_count)),
                    ("askPrice".to_string(), Value::Double(ask_price)),
                    ("askSize".to_string(), Value::Double(ask_size)),
                    ("askCount".to_string(), Value::Int(ask_count)),
                ])),
            ),
            DatabentoPayload::Trade { side, price, size } => Value::Union(
                1,
                Box::new(Value::Record(vec![
                    ("side".to_string(), optional_side_avro_enum(side)),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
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
            ("tsEventNs".to_string(), Value::Long(self.ts_event_ns)),
            ("tsRecvNs".to_string(), Value::Long(self.ts_recv_ns)),
            ("publisherId".to_string(), Value::Int(self.publisher_id)),
            ("instrumentId".to_string(), Value::Long(self.instrument_id)),
            ("rawSymbol".to_string(), Value::String(self.raw_symbol)),
            ("payload".to_string(), payload),
        ])
    }

    fn sort_rank(&self) -> i32 {
        match &self.payload {
            DatabentoPayload::Bbo { .. } => 0,
            DatabentoPayload::Trade { .. } => 1,
        }
    }
}

#[derive(Clone)]
enum DatabentoPayload {
    Bbo {
        action: String,
        side: Option<Side>,
        event_price: f64,
        event_size: f64,
        bid_price: f64,
        bid_size: f64,
        bid_count: i32,
        ask_price: f64,
        ask_size: f64,
        ask_count: i32,
    },
    Trade {
        side: Option<Side>,
        price: f64,
        size: f64,
    },
}

struct RotatingAvroWriter {
    schema: &'static AvroSchema,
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
        schema: &'static AvroSchema,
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
        schema: &'static AvroSchema,
        codec: Codec,
        data_dir: PathBuf,
        market: &MarketConfig,
        capture_start_ns: i64,
        segment_duration: Option<Duration>,
    ) -> Result<BackgroundAvroWriter> {
        BackgroundAvroWriter::spawn(
            "Databento Avro writer",
            "databento-avro-writer",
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
            .context("failed to append Databento Avro row")?;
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
            .context("failed to flush Databento Avro writer")?;
        drop(current.writer);
        finalize_avro_file(&current.path, current.segment_start_ns, &["tsEventNs"])?;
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
            .context("failed to add Databento Avro metadata dataset_kind")?;
        writer
            .add_user_metadata("exchange".to_string(), "databento")
            .context("failed to add Databento Avro metadata exchange")?;
        writer
            .add_user_metadata("raw_symbol".to_string(), self.market.raw_symbol.clone())
            .context("failed to add Databento Avro metadata raw_symbol")?;
        writer
            .add_user_metadata("market_symbol".to_string(), self.market.symbol.clone())
            .context("failed to add Databento Avro metadata market_symbol")?;
        writer
            .add_user_metadata("schema_version".to_string(), "v1")
            .context("failed to add Databento Avro metadata schema_version")?;
        writer
            .add_user_metadata("window_start_ns".to_string(), segment_start_ns.to_string())
            .context("failed to add Databento Avro metadata window_start_ns")?;
        writer
            .add_user_metadata("window_end_ns".to_string(), segment_end_ns.to_string())
            .context("failed to add Databento Avro metadata window_end_ns")?;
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
            &self.market.raw_symbol,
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

fn parse_i64_env(name: &str) -> Result<i64> {
    env::var(name)
        .with_context(|| format!("{name} is required"))?
        .parse()
        .with_context(|| format!("invalid {name}"))
}

fn parse_optional_duration_ns_env(names: &[&str], default: Duration) -> Result<i64> {
    let duration = env_var_any(names)
        .map(|value| {
            let secs: u64 = value
                .parse()
                .with_context(|| format!("invalid {}", names[0]))?;
            if secs == 0 {
                bail!("{} must be greater than zero", names[0]);
            }
            Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
        })
        .transpose()?
        .unwrap_or(default);
    Ok(duration.as_nanos().min(i64::MAX as u128) as i64)
}

fn ns_u64_to_i64(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value).with_context(|| format!("Databento {field} exceeds i64"))
}

fn optional_long_value(value: Option<i64>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(Value::Long(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn optional_side_avro_enum(side: Option<Side>) -> Value {
    match side {
        Some(Side::Buy) => Value::Enum(1, "Buy".to_string()),
        Some(Side::Sell) => Value::Enum(2, "Sell".to_string()),
        None => Value::Enum(3, "Unknown".to_string()),
    }
}

#[derive(Clone, Copy, Debug)]
struct DatabentoBboSideState {
    bid_price: f64,
    ask_price: f64,
}

#[derive(Clone, Copy, Debug)]
struct DatabentoTradeSideState {
    price: f64,
    side: Side,
}

#[derive(Default)]
pub(crate) struct DatabentoTradeSideInferer {
    bbo: Option<DatabentoBboSideState>,
    last_trade: Option<DatabentoTradeSideState>,
}

impl DatabentoTradeSideInferer {
    pub(crate) fn observe_bbo(&mut self, bid_price: f64, ask_price: f64) {
        if bid_price.is_finite()
            && ask_price.is_finite()
            && bid_price > 0.0
            && ask_price > 0.0
            && bid_price <= ask_price
        {
            self.bbo = Some(DatabentoBboSideState {
                bid_price,
                ask_price,
            });
        }
    }

    pub(crate) fn side_for_trade(&mut self, source_side: Option<Side>, price: f64) -> Option<Side> {
        let side = source_side.or_else(|| self.infer_side(price));
        if let Some(side) = side {
            self.last_trade = Some(DatabentoTradeSideState { price, side });
        }
        side
    }

    fn infer_side(&self, price: f64) -> Option<Side> {
        if !price.is_finite() {
            return None;
        }
        if let Some(bbo) = self.bbo {
            if price >= bbo.ask_price {
                return Some(Side::Buy);
            }
            if price <= bbo.bid_price {
                return Some(Side::Sell);
            }
        }
        if let Some(last_trade) = self.last_trade {
            if price > last_trade.price {
                return Some(Side::Buy);
            }
            if price < last_trade.price {
                return Some(Side::Sell);
            }
            return Some(last_trade.side);
        }
        self.bbo.map(|bbo| {
            if price >= (bbo.bid_price + bbo.ask_price) / 2.0 {
                Side::Buy
            } else {
                Side::Sell
            }
        })
    }
}

fn side_from_dbn(side: DbnSide) -> Option<Side> {
    match side {
        DbnSide::Bid => Some(Side::Buy),
        DbnSide::Ask => Some(Side::Sell),
        DbnSide::None => None,
    }
}

fn dbn_action_code(action: DbnAction) -> String {
    let code = match action {
        DbnAction::Add => "A",
        DbnAction::Cancel => "C",
        DbnAction::Clear => "R",
        DbnAction::Fill => "F",
        DbnAction::Modify => "M",
        DbnAction::Trade => "T",
        DbnAction::None => "N",
    };
    code.to_string()
}

fn finite_positive_level(price: f64, size: f64) -> Option<LiveBookLevel> {
    (price.is_finite() && size > 0.0).then(|| LiveBookLevel::new(price, size))
}

fn now_timestamp_ns() -> Result<i64> {
    Utc::now()
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("current timestamp out of range"))
}

fn market_window_dir(base_dir: &Path, raw_symbol: &str, timestamp_ns: i64) -> PathBuf {
    let dt = Utc.timestamp_nanos(timestamp_ns);
    base_dir
        .join(raw_symbol)
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
}

fn normalize_raw_symbol(value: &str) -> String {
    value.trim().to_ascii_uppercase()
}

fn normalize_instrument_symbol(value: &str) -> String {
    value
        .trim()
        .replace(['/', '-', '_', '.'], "")
        .to_ascii_uppercase()
}

fn env_var_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| env::var(key).ok())
}
