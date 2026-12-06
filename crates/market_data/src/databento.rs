use crate::background_avro_writer::BackgroundAvroWriter;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, LiveEnvelopeMeta,
    LiveMarketDataUpdate, live_updates_from_market_data_updates, new_publisher_session_id,
};
use crate::recorder_common::{ShutdownSignal, now_timestamp_ns};
use crate::recorder_websocket::MAX_READY_FRAMES;
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::MarketDataUpdate;
use algo_mm_venues::databento::BookSchema;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Schema as AvroSchema};
use chrono::{DateTime, Datelike, Utc, Weekday};
use config::{BackfillConfig, Config, MarketConfig, SymbolCheck, normalize_raw_symbol};
use databento::{
    LiveClient,
    dbn::{
        Cmbp1Msg, MboMsg, Mbp1Msg, Mbp10Msg, PitSymbolMap, SType, Schema as DbnSchema, TradeMsg,
        decode::{DbnDecoder, DecodeRecord},
    },
    live::Subscription,
};
use dotenvy::dotenv;
use events::{DatabentoEvent, DatabentoPayload, finite_positive_level};
pub(crate) use events::{DatabentoTradeSideInferer, carries_trade};
use futures_util::FutureExt;
pub(crate) use mbo::{ArchivedMboSnapshot, MboBookState, MboRecord};
use mbo::SNAPSHOT_INTERVAL_NS;
use std::{collections::HashMap, io::Cursor, path::PathBuf};
use tokio::time::{Duration, Instant, interval, sleep_until};

mod config;
mod events;
mod mbo;

/// How long after the live session starts every raw symbol must be mapped.
const SYMBOL_MAPPING_TIMEOUT: Duration = Duration::from_secs(60);
const NANOS_PER_DAY: i64 = 86_400_000_000_000;

fn dbn_book_schema(book_schema: BookSchema) -> DbnSchema {
    match book_schema {
        BookSchema::Mbp1 => DbnSchema::Mbp1,
        BookSchema::Cmbp1 => DbnSchema::Cmbp1,
        BookSchema::Mbp10 => DbnSchema::Mbp10,
        BookSchema::Mbo => DbnSchema::Mbo,
    }
}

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

fn parse_event_schema() -> Result<&'static AvroSchema> {
    Ok(Box::leak(Box::new(
        AvroSchema::parse_str(include_str!("../schemas/databento_market_event.avsc"))
            .context("failed to parse Databento Avro schema")?,
    )))
}

fn parse_snapshot_schema() -> Result<&'static AvroSchema> {
    Ok(Box::leak(Box::new(
        AvroSchema::parse_str(include_str!("../schemas/databento_orderbook_snapshot.avsc"))
            .context("failed to parse Databento MBO snapshot Avro schema")?,
    )))
}

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    // One writer per dataset tree; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    crate::archive_lock::claim_category(&config.data_dir, &config.namespace_dir)?;
    let schema = parse_event_schema()?;
    let snapshot_schema = config
        .book_schema
        .is_order_by_order()
        .then(parse_snapshot_schema)
        .transpose()?;
    App::new(config, schema, snapshot_schema)?.run().await
}

pub async fn run_backfill_from_env() -> Result<()> {
    dotenv().ok();

    let config = BackfillConfig::from_env()?;
    crate::archive_lock::claim_category(&config.data_dir, &config.namespace_dir)?;
    let schema = parse_event_schema()?;
    let snapshot_schema = config
        .book_schema
        .is_order_by_order()
        .then(parse_snapshot_schema)
        .transpose()?;
    BackfillApp::new(config, schema, snapshot_schema)?
        .run()
        .await
}

struct App {
    config: Config,
    markets: HashMap<String, MarketRuntime>,
    /// Databento's receive time of the latest record: one that differs
    /// completes every market's gathered envelope.
    last_ts_recv_ns: Option<i64>,
}

impl App {
    fn new(
        config: Config,
        schema: &'static AvroSchema,
        snapshot_schema: Option<&'static AvroSchema>,
    ) -> Result<Self> {
        let recording_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("databento-market-data-writer");
        let publisher_session_id = new_publisher_session_id("databento");
        let dataset_root = config.data_dir.join(&config.namespace_dir);
        let markets = config
            .markets
            .iter()
            .map(|market| {
                let instrument = InstrumentId::from(
                    format!("{}.{}", algo_mm_venues::databento::VENUE, market.symbol).as_str(),
                );
                let snapshot_writer = match snapshot_schema {
                    Some(snap_schema) => Some(new_snapshot_background(
                        snap_schema,
                        config.avro_codec.codec(),
                        dataset_root.clone(),
                        market,
                        recording_start_ns,
                        config.segment_duration,
                    )?),
                    None => None,
                };
                Ok((
                    market.raw_symbol.clone(),
                    MarketRuntime {
                        config: market.clone(),
                        instrument,
                        live: LiveBatcher::new(
                            publisher.clone(),
                            LiveEnvelopeHeader::new(
                                &LiveEnvelopeMeta::new(
                                    algo_mm_venues::databento::VENUE,
                                    market.symbol.clone(),
                                    0,
                                    &publisher_session_id,
                                    0,
                                    0,
                                )
                                .with_market_type("equity"),
                            ),
                        ),
                        writer: new_background(
                            schema,
                            config.avro_codec.codec(),
                            dataset_root.clone(),
                            market,
                            recording_start_ns,
                            config.segment_duration,
                        )?,
                        snapshot_writer,
                        mbo_book: config
                            .book_schema
                            .is_order_by_order()
                            .then(MboBookState::default),
                        next_snapshot_ns: None,
                        side_inferer: DatabentoTradeSideInferer::default(),
                    },
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        Ok(Self {
            config,
            markets,
            last_ts_recv_ns: None,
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
        let book_schema = dbn_book_schema(self.config.book_schema);
        if self.config.book_schema.is_order_by_order() {
            // MBO carries trades inline and supports live snapshot seeding.
            client
                .subscribe(
                    Subscription::builder()
                        .symbols(symbols)
                        .schema(book_schema)
                        .stype_in(SType::RawSymbol)
                        .use_snapshot(true)
                        .build(),
                )
                .await
                .with_context(|| format!("failed to subscribe Databento {book_schema}"))?;
        } else {
            client
                .subscribe(
                    Subscription::builder()
                        .symbols(symbols.clone())
                        .schema(book_schema)
                        .stype_in(SType::RawSymbol)
                        .build(),
                )
                .await
                .with_context(|| format!("failed to subscribe Databento {book_schema}"))?;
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
        }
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
                    // Take every record that is ready before publishing, so
                    // the records of one receive time go out as one envelope
                    // per market.
                    let mut next = Some(record);
                    let mut taken = 0;
                    while let Some(record) = next.take() {
                        let Some(record) = record.context("Databento live stream error")? else {
                            bail!("Databento live stream closed");
                        };
                        if let Some(mbp1) = record.get::<Mbp1Msg>() {
                            self.handle_mbp1(&symbol_map, mbp1)?;
                        } else if let Some(cmbp1) = record.get::<Cmbp1Msg>() {
                            self.handle_cmbp1(&symbol_map, cmbp1)?;
                        } else if let Some(mbp10) = record.get::<Mbp10Msg>() {
                            self.handle_mbp10(&symbol_map, mbp10)?;
                        } else if let Some(mbo) = record.get::<MboMsg>() {
                            self.handle_mbo(&symbol_map, mbo)?;
                        } else if let Some(trade) = record.get::<TradeMsg>() {
                            self.handle_trade(&symbol_map, trade)?;
                        } else {
                            if !symbol_check.is_done() {
                                symbol_check.on_record(&record)?;
                            }
                            symbol_map
                                .on_record(record)
                                .context("failed to update Databento symbol map")?;
                        }
                        if taken >= MAX_READY_FRAMES {
                            break;
                        }
                        next = client.next_record().now_or_never();
                        taken += 1;
                    }
                }
            }
            // Publish what the records just handled gathered.
            self.flush_live()?;
        }

        Ok(())
    }

    fn handle_mbp1(&mut self, symbol_map: &PitSymbolMap, msg: &Mbp1Msg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let event = DatabentoEvent::from_mbp1(&raw_symbol, msg)?;
        self.append(&raw_symbol, event)
    }

    fn handle_cmbp1(&mut self, symbol_map: &PitSymbolMap, msg: &Cmbp1Msg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let event = DatabentoEvent::from_cmbp1(&raw_symbol, msg)?;
        self.append(&raw_symbol, event)
    }

    fn handle_mbp10(&mut self, symbol_map: &PitSymbolMap, msg: &Mbp10Msg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let event = DatabentoEvent::from_mbp10(&raw_symbol, msg)?;
        self.append(&raw_symbol, event)
    }

    fn handle_mbo(&mut self, symbol_map: &PitSymbolMap, msg: &MboMsg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let event = DatabentoEvent::from_mbo(&raw_symbol, msg)?;
        self.append(&raw_symbol, event)
    }

    fn handle_trade(&mut self, symbol_map: &PitSymbolMap, msg: &TradeMsg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let event = DatabentoEvent::from_trade(&raw_symbol, msg)?;
        self.append(&raw_symbol, event)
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

    /// Hands `event` to its market, first publishing every market's gathered
    /// envelope if it was received at another time than the record before.
    fn append(&mut self, raw_symbol: &str, event: DatabentoEvent) -> Result<()> {
        if self.last_ts_recv_ns != Some(event.ts_recv_ns) {
            self.flush_live()?;
            self.last_ts_recv_ns = Some(event.ts_recv_ns);
        }
        let Some(market) = self.markets.get_mut(raw_symbol) else {
            return Ok(());
        };
        market.append_event(event)
    }

    /// Publishes every market's gathered live envelope, then queues the
    /// archive rows held for it.
    fn flush_live(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.live.flush();
            market.writer.release()?;
            if let Some(snapshot_writer) = &mut market.snapshot_writer {
                snapshot_writer.release()?;
            }
        }
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close_expired(now_ns)?;
            if let Some(snapshot_writer) = &mut market.snapshot_writer {
                snapshot_writer.close_expired(now_ns)?;
            }
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close()?;
            if let Some(snapshot_writer) = &mut market.snapshot_writer {
                snapshot_writer.close()?;
            }
        }
        Ok(())
    }
}

struct BackfillApp {
    config: BackfillConfig,
    schema: &'static AvroSchema,
    snapshot_schema: Option<&'static AvroSchema>,
}

impl BackfillApp {
    fn new(
        config: BackfillConfig,
        schema: &'static AvroSchema,
        snapshot_schema: Option<&'static AvroSchema>,
    ) -> Result<Self> {
        Ok(Self {
            config,
            schema,
            snapshot_schema,
        })
    }

    async fn run(&self) -> Result<()> {
        let client = reqwest::Client::new();

        for market in &self.config.markets {
            if self.config.book_schema.is_order_by_order() {
                self.backfill_mbo_market(&client, market).await?;
            } else {
                self.backfill_market(&client, market).await?;
            }
        }
        Ok(())
    }

    async fn backfill_market(&self, client: &reqwest::Client, market: &MarketConfig) -> Result<()> {
        let mut writer = RotatingAvroWriter::new(writer_spec(
            self.schema,
            self.config.avro_codec.codec(),
            self.config.data_dir.join(&self.config.namespace_dir),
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

    async fn backfill_mbo_market(
        &self,
        client: &reqwest::Client,
        market: &MarketConfig,
    ) -> Result<()> {
        let snapshot_schema = self
            .snapshot_schema
            .ok_or_else(|| anyhow!("missing MBO snapshot schema"))?;
        let dataset_root = self.config.data_dir.join(&self.config.namespace_dir);
        let instrument = InstrumentId::from(
            format!("{}.{}", algo_mm_venues::databento::VENUE, market.symbol).as_str(),
        );
        let mut book = MboBookState::default();

        // Seed the order book from UTC midnight (or DATABENTO_MBO_SEED_START_NS)
        // up to write_start_ns so the first snapshot has every resting order.
        let seed_start_ns = self
            .config
            .mbo_seed_start_ns
            .unwrap_or_else(|| self.config.write_start_ns - (self.config.write_start_ns % NANOS_PER_DAY));
        let mut seed_chunk_start = seed_start_ns;
        while seed_chunk_start < self.config.write_start_ns {
            let seed_chunk_end = seed_chunk_start
                .saturating_add(self.config.query_chunk_ns)
                .min(self.config.write_start_ns);
            let mut events = self
                .fetch_schema_events(
                    client,
                    market,
                    DbnSchema::Mbo,
                    seed_chunk_start,
                    seed_chunk_end,
                    seed_start_ns,
                    self.config.write_start_ns,
                )
                .await?;
            events.sort_by_key(|event| {
                (
                    event.ts_recv_ns,
                    event.ts_event_ns,
                    event.source_sequence.unwrap_or_default(),
                )
            });
            for event in &events {
                if let DatabentoPayload::Mbo {
                    action,
                    side,
                    order_id,
                    price,
                    size,
                    flags,
                } = &event.payload
                {
                    book.apply_record(
                        &instrument,
                        &MboRecord {
                            timestamp_ns: event.ts_recv_ns,
                            action,
                            side: *side,
                            order_id,
                            price: *price,
                            size: *size,
                            flags: *flags,
                        },
                    );
                }
            }
            seed_chunk_start = seed_chunk_end;
        }

        let mut writer = RotatingAvroWriter::new(writer_spec(
            self.schema,
            self.config.avro_codec.codec(),
            dataset_root.clone(),
            market,
            self.config.write_start_ns,
            self.config.segment_duration,
        ));
        let mut snapshot_writer = RotatingAvroWriter::new(snapshot_writer_spec(
            snapshot_schema,
            self.config.avro_codec.codec(),
            dataset_root,
            market,
            self.config.write_start_ns,
            self.config.segment_duration,
        ));

        let mut sequence_number = 0i64;
        let mut next_snapshot_ns = if book.is_seeded() {
            // Sequence -1 marks the pre-window seed snapshot so an in-window
            // event at write_start_ns (sequence 0) is never skipped by replay.
            snapshot_writer.append(
                self.config.write_start_ns,
                book.to_snapshot_avro(self.config.write_start_ns, -1, &market.raw_symbol),
            )?;
            Some(self.config.write_start_ns.saturating_add(SNAPSHOT_INTERVAL_NS))
        } else {
            None
        };

        let mut chunk_start_ns = self.config.write_start_ns;
        while chunk_start_ns < self.config.write_end_ns {
            let chunk_end_ns = chunk_start_ns
                .saturating_add(self.config.query_chunk_ns)
                .min(self.config.write_end_ns);
            let mut events = self
                .fetch_schema_events(
                    client,
                    market,
                    DbnSchema::Mbo,
                    chunk_start_ns,
                    chunk_end_ns,
                    self.config.write_start_ns,
                    self.config.write_end_ns,
                )
                .await?;
            events.sort_by_key(|event| {
                (
                    event.ts_recv_ns,
                    event.ts_event_ns,
                    event.source_sequence.unwrap_or_default(),
                )
            });
            for event in events {
                let timestamp_ns = event.ts_recv_ns;
                if let DatabentoPayload::Mbo {
                    action,
                    side,
                    order_id,
                    price,
                    size,
                    flags,
                } = &event.payload
                {
                    book.apply_record(
                        &instrument,
                        &MboRecord {
                            timestamp_ns,
                            action,
                            side: *side,
                            order_id,
                            price: *price,
                            size: *size,
                            flags: *flags,
                        },
                    );
                }
                writer.append(timestamp_ns, event.to_avro(sequence_number))?;
                if book.is_seeded()
                    && next_snapshot_ns.is_none_or(|due| timestamp_ns >= due)
                {
                    snapshot_writer.append(
                        timestamp_ns,
                        book.to_snapshot_avro(timestamp_ns, sequence_number, &market.raw_symbol),
                    )?;
                    next_snapshot_ns = Some(timestamp_ns.saturating_add(SNAPSHOT_INTERVAL_NS));
                }
                sequence_number += 1;
            }
            chunk_start_ns = chunk_end_ns;
        }
        writer.close_at(self.config.write_end_ns)?;
        snapshot_writer.close_at(self.config.write_end_ns)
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
                dbn_book_schema(self.config.book_schema),
                chunk_start_ns,
                chunk_end_ns,
                self.config.write_start_ns,
                self.config.write_end_ns,
            ),
            self.fetch_schema_events(
                client,
                market,
                DbnSchema::Trades,
                chunk_start_ns,
                chunk_end_ns,
                self.config.write_start_ns,
                self.config.write_end_ns,
            ),
        )?;
        events.append(&mut trade_events);
        Ok(events)
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_schema_events(
        &self,
        client: &reqwest::Client,
        market: &MarketConfig,
        schema: DbnSchema,
        chunk_start_ns: i64,
        chunk_end_ns: i64,
        clamp_start_ns: i64,
        clamp_end_ns: i64,
    ) -> Result<Vec<DatabentoEvent>> {
        let mut events = Vec::new();
        let request_start_ns = chunk_start_ns
            .saturating_sub(self.config.request_pad_ns)
            .max(clamp_start_ns)
            .max(0);
        let request_end_ns = chunk_end_ns
            .saturating_add(self.config.request_pad_ns)
            .min(clamp_end_ns);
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
            DbnSchema::Cmbp1 => {
                while let Some(msg) = decoder
                    .decode_record::<Cmbp1Msg>()
                    .context("failed to decode Databento CMBP-1 record")?
                {
                    let event = DatabentoEvent::from_cmbp1(&market.raw_symbol, msg)?;
                    if event.ts_event_ns >= chunk_start_ns && event.ts_event_ns < chunk_end_ns {
                        events.push(event);
                    }
                }
            }
            DbnSchema::Mbp10 => {
                while let Some(msg) = decoder
                    .decode_record::<Mbp10Msg>()
                    .context("failed to decode Databento MBP-10 record")?
                {
                    let event = DatabentoEvent::from_mbp10(&market.raw_symbol, msg)?;
                    if event.ts_event_ns >= chunk_start_ns && event.ts_event_ns < chunk_end_ns {
                        events.push(event);
                    }
                }
            }
            DbnSchema::Mbo => {
                while let Some(msg) = decoder
                    .decode_record::<MboMsg>()
                    .context("failed to decode Databento MBO record")?
                {
                    let event = DatabentoEvent::from_mbo(&market.raw_symbol, msg)?;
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
    instrument: InstrumentId,
    /// The live envelope the records of the current receive time gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    snapshot_writer: Option<BackgroundAvroWriter>,
    mbo_book: Option<MboBookState>,
    next_snapshot_ns: Option<i64>,
    side_inferer: DatabentoTradeSideInferer,
}

impl MarketRuntime {
    fn append_event(&mut self, event: DatabentoEvent) -> Result<()> {
        // Files segment on receive time, the clock a live strategy ran on.
        let timestamp_ns = event.ts_recv_ns;
        let (mut live_updates, snapshot_due, emitted_snapshot) = self.process_event(&event);
        if snapshot_due
            && !emitted_snapshot
            && let (Some(book), Ok(ts)) = (&self.mbo_book, Timestamp::try_from(timestamp_ns))
        {
            live_updates.extend(live_updates_from_market_data_updates(vec![
                MarketDataUpdate::recorder_book_snapshot(
                    book.to_book_snapshot(ts, self.instrument.clone()),
                ),
            ]));
        }
        // Batch for the live stream first: it should not wait on the archive
        // row. Records of one receive time share an envelope, as replay
        // merges them into one packet, and every row records its sequence.
        // An envelope goes out even when there is nothing to normalize, as a
        // trade whose side cannot be inferred leaves: a consumer watching
        // publisher_sequence for lost messages has to see every number.
        let sequence_number = self.live.add(
            event.ts_event_ns,
            event.ts_recv_ns,
            event.source_sequence,
            live_updates,
        );
        if snapshot_due
            && let (Some(snapshot_writer), Some(book)) =
                (&mut self.snapshot_writer, &self.mbo_book)
        {
            let snapshot_row =
                book.to_snapshot_avro(timestamp_ns, sequence_number, &self.config.raw_symbol);
            snapshot_writer.hold_with(timestamp_ns, move || snapshot_row);
        }
        // The writer thread builds the row: this thread reads the next
        // message once it returns.
        // Held until the envelope is published (`flush_live`): queueing
        // it wakes the writer thread, which the live stream must not wait on.
        self.writer
            .hold_with(timestamp_ns, move || event.to_avro(sequence_number));
        Ok(())
    }

    fn process_event(
        &mut self,
        event: &DatabentoEvent,
    ) -> (Vec<LiveMarketDataUpdate>, bool, bool) {
        if let DatabentoPayload::Mbo {
            action,
            side,
            order_id,
            price,
            size,
            flags,
        } = &event.payload
        {
            let Some(book) = &mut self.mbo_book else {
                return (Vec::new(), false, false);
            };
            let updates = book.apply_record(
                &self.instrument,
                &MboRecord {
                    timestamp_ns: event.ts_recv_ns,
                    action,
                    side: *side,
                    order_id,
                    price: *price,
                    size: *size,
                    flags: *flags,
                },
            );
            let emitted_snapshot = updates.iter().any(|u| u.as_book_snapshot().is_some());
            let live_updates = live_updates_from_market_data_updates(updates);
            let snapshot_due = book.is_seeded()
                && self
                    .next_snapshot_ns
                    .is_none_or(|due| event.ts_recv_ns >= due);
            if snapshot_due {
                self.next_snapshot_ns = Some(event.ts_recv_ns.saturating_add(SNAPSHOT_INTERVAL_NS));
            }
            return (live_updates, snapshot_due, emitted_snapshot);
        }
        (self.live_updates_for_event(event), false, false)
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
            DatabentoPayload::Book { bids, asks, .. } => {
                if let (Some(best_bid), Some(best_ask)) = (bids.first(), asks.first()) {
                    self.side_inferer
                        .observe_bbo(best_bid.price, best_ask.price);
                }
                let bids = bids
                    .iter()
                    .filter_map(|level| finite_positive_level(level.price, level.size))
                    .collect();
                let asks = asks
                    .iter()
                    .filter_map(|level| finite_positive_level(level.price, level.size))
                    .collect();
                vec![LiveMarketDataUpdate::BookSnapshot { bids, asks }]
            }
            // A trade from a publisher the instrument does not carry (a TRF
            // print in Nasdaq Basic) is archived but not published as an
            // update, nor shown to the side inferer: replay skips it too.
            DatabentoPayload::Trade { .. }
                if !carries_trade(self.config.dataset, event.publisher_id) =>
            {
                Vec::new()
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
            DatabentoPayload::Mbo { .. } => Vec::new(),
        }
    }
}

/// How a Databento market's archive files are opened. `dataset_root` is
/// the dataset's tree, `{MARKET_DATA_ROOT}/db/equsm`.
fn writer_spec(
    schema: &'static AvroSchema,
    codec: Codec,
    dataset_root: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> RotatingWriterSpec {
    stream_writer_spec(
        schema,
        codec,
        dataset_root,
        "events",
        market,
        recording_start_ns,
        segment_duration,
    )
}

fn snapshot_writer_spec(
    schema: &'static AvroSchema,
    codec: Codec,
    dataset_root: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> RotatingWriterSpec {
    stream_writer_spec(
        schema,
        codec,
        dataset_root,
        "snapshots",
        market,
        recording_start_ns,
        segment_duration,
    )
}

fn stream_writer_spec(
    schema: &'static AvroSchema,
    codec: Codec,
    dataset_root: PathBuf,
    stream: &str,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> RotatingWriterSpec {
    RotatingWriterSpec {
        schema,
        codec,
        dataset_dir: dataset_root.join(stream),
        market_dir: market.raw_symbol.clone(),
        metadata: vec![
            ("dataset_kind".to_string(), stream.to_string()),
            (
                "exchange".to_string(),
                algo_mm_venues::databento::ARCHIVE_DIR.to_string(),
            ),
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

/// One background rotating writer for a Databento market's event stream.
fn new_background(
    schema: &'static AvroSchema,
    codec: Codec,
    dataset_root: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "databento-avro-writer",
        writer_spec(
            schema,
            codec,
            dataset_root,
            market,
            recording_start_ns,
            segment_duration,
        ),
    )
}

/// One background rotating writer for a Databento MBO market's snapshot stream.
fn new_snapshot_background(
    schema: &'static AvroSchema,
    codec: Codec,
    dataset_root: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "databento-snapshot-avro-writer",
        snapshot_writer_spec(
            schema,
            codec,
            dataset_root,
            market,
            recording_start_ns,
            segment_duration,
        ),
    )
}

#[cfg(test)]
#[path = "databento_tests.rs"]
mod tests;
