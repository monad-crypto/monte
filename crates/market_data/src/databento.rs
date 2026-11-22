use crate::background_avro_writer::BackgroundAvroWriter;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate,
    new_publisher_session_id,
};
use crate::recorder_common::{ShutdownSignal, now_timestamp_ns, optional_long_value};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use algo_mm_core::Side;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Schema as AvroSchema, types::Value};
use chrono::{DateTime, Datelike, Utc, Weekday};
use config::{BackfillConfig, Config, MarketConfig, SymbolCheck, normalize_raw_symbol};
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
use std::{collections::HashMap, io::Cursor, path::PathBuf};
use tokio::time::{Duration, Instant, interval, sleep_until};

mod config;

/// How long after the live session starts every raw symbol must be mapped.
const SYMBOL_MAPPING_TIMEOUT: Duration = Duration::from_secs(60);

/// The dataset whose live sessions map no symbols when started in
/// [`closed_until`]'s window.
const EQUS_MINI: &str = "EQUS.MINI";

/// When a live EQUS.MINI session started at `now` would first map its
/// symbols, if not now: Monday 06:00 UTC, for a start between Sunday 09:30
/// and then. Databento's gateway maps no EQUS.MINI symbol for a session
/// started in that window, which brackets its Sunday 10:30 restart; after it,
/// each session the recorder started failed the mapping check and restarted
/// it every minute. US equities do not trade in it, so nothing is lost by
/// not recording. A session already open when it begins records on until
/// the restart ends it.
fn closed_until(now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let opens = |date: chrono::NaiveDate| date.and_hms_opt(6, 0, 0).map(|at| at.and_utc());
    let today = now.date_naive();
    match now.weekday() {
        Weekday::Sun if now.time() >= chrono::NaiveTime::from_hms_opt(9, 30, 0)? => {
            opens(today.succ_opt()?)
        }
        Weekday::Mon if now.time() < chrono::NaiveTime::from_hms_opt(6, 0, 0)? => opens(today),
        _ => None,
    }
}

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    // One writer per venue tree; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        AvroSchema::parse_str(include_str!("../schemas/databento_market_event.avsc"))
            .context("failed to parse Databento Avro schema")?,
    ));
    App::new(config, schema)?.run().await
}

pub async fn run_backfill_from_env() -> Result<()> {
    dotenv().ok();

    let config = BackfillConfig::from_env()?;
    crate::archive_lock::claim(&config.data_dir)?;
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
        let recording_start_ns = now_timestamp_ns()?;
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
                        writer: new_background(
                            schema,
                            config.avro_codec.codec(),
                            config.data_dir.clone(),
                            market,
                            recording_start_ns,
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
        let mut shutdown = ShutdownSignal::new()?;
        if self.config.dataset == EQUS_MINI
            && let Some(opens) = closed_until(Utc::now())
        {
            eprintln!(
                "Databento {EQUS_MINI} maps no symbols for a session started now; \
                 connecting at {opens}"
            );
            let wait = (opens - Utc::now()).to_std().unwrap_or_default();
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = shutdown.recv() => return Ok(()),
            }
        }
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
        let mut symbol_check = SymbolCheck::new(
            self.config
                .markets
                .iter()
                .map(|market| market.raw_symbol.as_str()),
            &self.config.dataset,
        );
        let symbols_due = Instant::now() + SYMBOL_MAPPING_TIMEOUT;
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    self.close_expired_writers(now_timestamp_ns()?)?;
                    if Instant::now() >= symbols_due {
                        symbol_check.ensure_mapped()?;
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
                record = client.next_record() => {
                    let Some(record) = record.context("Databento live stream error")? else {
                        bail!("Databento live stream closed");
                    };
                    if let Some(mbp1) = record.get::<Mbp1Msg>() {
                        self.handle_mbp1(&symbol_map, mbp1)?;
                    } else if let Some(trade) = record.get::<TradeMsg>() {
                        self.handle_trade(&symbol_map, trade)?;
                    } else {
                        if !symbol_check.is_done() {
                            symbol_check.on_record(&record)?;
                        }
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
        let mut writer = RotatingAvroWriter::new(writer_spec(
            self.schema,
            self.config.avro_codec.codec(),
            self.config.data_dir.clone(),
            market,
            self.config.write_start_ns,
            self.config.segment_duration,
        ));
        let mut sequence_number = 0;
        let mut chunk_start_ns = self.config.write_start_ns;
        while chunk_start_ns < self.config.write_end_ns {
            let chunk_end_ns = chunk_start_ns
                .saturating_add(self.config.query_chunk_ns)
                .min(self.config.write_end_ns);
            let mut events = self
                .fetch_chunk_events(client, market, chunk_start_ns, chunk_end_ns)
                .await?;
            // Write in receive-time order: the clock that segments the files
            // and that replay filters by. Sorting by event time instead would
            // let a row land in a window whose name does not cover it, and
            // replay discovers files by name.
            events.sort_by_key(|event| {
                (
                    event.ts_recv_ns,
                    event.ts_event_ns,
                    event.sort_rank(),
                    event.source_sequence.unwrap_or_default(),
                )
            });
            for event in events {
                // Files segment on receive time, the clock a live strategy ran on.
                let timestamp_ns = event.ts_recv_ns;
                writer.append(timestamp_ns, event.to_avro(sequence_number))?;
                sequence_number += 1;
            }
            chunk_start_ns = chunk_end_ns;
        }
        // The run stops at its configured end, which need not be a window
        // boundary, so the last file must not claim the rest of its window.
        writer.close_at(self.config.write_end_ns)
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
            .post(format!(
                "{}/v0/timeseries.get_range",
                self.config.historical_url.trim_end_matches('/')
            ))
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
        // Files segment on receive time, the clock a live strategy ran on.
        let timestamp_ns = event.ts_recv_ns;
        let source_sequence = event.source_sequence;
        let live_updates = self.live_updates_for_event(&event);
        // Publish first: the live stream should not wait on the archive row.
        self.publish_live_event(&event, sequence_number, source_sequence, live_updates);
        let value = event.to_avro(sequence_number);
        self.writer.append(timestamp_ns, value)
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
        // Published even when there is nothing to normalize, as a trade whose
        // side cannot be inferred leaves: the sequence is the one the archive
        // row carries, so a consumer watching publisher_sequence for lost
        // messages has to see every number. An empty envelope parses to no
        // packet.
        self.publisher.publish_envelope(meta, updates);
    }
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

/// How a Databento market's archive files are opened.
fn writer_spec(
    schema: &'static AvroSchema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> RotatingWriterSpec {
    RotatingWriterSpec {
        schema,
        codec,
        dataset_dir: data_dir.join("events"),
        market_dir: market.raw_symbol.clone(),
        metadata: vec![
            ("dataset_kind".to_string(), "events".to_string()),
            ("exchange".to_string(), "databento".to_string()),
            ("raw_symbol".to_string(), market.raw_symbol.clone()),
            ("market_symbol".to_string(), market.symbol.clone()),
            (
                "market_definition".to_string(),
                market.definition_json.clone(),
            ),
            ("schema_version".to_string(), "v1".to_string()),
        ],
        recording_start_ns,
        segment_duration,
        label: "Databento",
    }
}

/// One background rotating writer for a Databento market.
fn new_background(
    schema: &'static AvroSchema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "databento-avro-writer",
        writer_spec(
            schema,
            codec,
            data_dir,
            market,
            recording_start_ns,
            segment_duration,
        ),
    )
}

fn ns_u64_to_i64(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value).with_context(|| format!("Databento {field} exceeds i64"))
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

#[cfg(test)]
#[path = "databento_tests.rs"]
mod tests;
