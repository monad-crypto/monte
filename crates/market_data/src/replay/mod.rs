//! Historical market data replay readers.
//!
//! This module turns persisted exchange Avro files into `MarketDataPacket`s.
//! Signal sampling and historical strategy simulations should use this shared path
//! so exchange parsing and book reconstruction stay consistent.

pub(crate) mod avro_cursor;
mod binance;
mod bybit;
mod coinbase;
pub(crate) mod continuation;
mod databento;
mod drake;
pub(crate) mod hellotrade;
mod hyperliquid;
mod kuru;
mod level_archive;
mod lighter;
mod okx;
pub(crate) mod onchain;

use crate::crystal::replay::CrystalHistoricalSource;
use crate::kuru2::replay::Kuru2HistoricalSource;
use crate::perpl::replay::PerplHistoricalSource;
use crate::recorder_common::env_var_any;
use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{MarketDataPacket, MarketDataUpdate};
use algo_mm_feed::BlockchainAttrs;
#[cfg(feature = "profiling")]
use algo_mm_signals::TimedCounter;
use algo_mm_venues::evm::hex::hex_data;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::types::Value as AvroValue;
use binance::BinanceHistoricalSource;
use bybit::BybitHistoricalSource;
use coinbase::CoinbaseHistoricalSource;
use continuation::ReplayContinuation;
use databento::DatabentoHistoricalSource;
use drake::DrakeHistoricalSource;
use hellotrade::HelloTradeHistoricalSource;
use hyperliquid::HyperliquidHistoricalSource;
use kuru::KuruHistoricalSource;
use lighter::LighterHistoricalSource;
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use okx::OkxHistoricalSource;
#[cfg(feature = "profiling")]
use std::cell::RefCell;
#[cfg(feature = "profiling")]
use std::fmt::Write as _;
#[cfg(feature = "profiling")]
use std::time::{Duration, Instant};
use std::{env, path::PathBuf, thread};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ChainPosition {
    pub(crate) block_number: u64,
    pub(crate) log_index: u64,
}

impl ChainPosition {
    pub(crate) fn from_attrs(attrs: &BlockchainAttrs) -> Self {
        Self {
            block_number: attrs.block_number,
            log_index: attrs.log_index,
        }
    }

    fn is_after(self, other: Self) -> bool {
        (self.block_number, self.log_index) > (other.block_number, other.log_index)
    }
}

const SNAPSHOT_INCREMENTAL_LOOKBACK_NS: i64 = 10 * 1_000_000_000;

pub(crate) fn canonical_market_data_config_path(file_name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("config")
        .join(file_name)
}

#[cfg(feature = "profiling")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct HistoricalReplayProfile {
    enabled: bool,
    instrument_load: TimedCounter,
    avro_read: TimedCounter,
    packet_normalize: TimedCounter,
    packet_merge: TimedCounter,
    instruments_loaded: u64,
    raw_events_loaded: u64,
    packets_emitted: u64,
    updates_emitted: u64,
}

#[cfg(feature = "profiling")]
impl HistoricalReplayProfile {
    fn enabled(&self) -> bool {
        self.enabled
    }

    fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    fn record_instrument_load(&mut self, elapsed: Duration, packets: &[MarketDataPacket]) {
        self.instrument_load.record(elapsed);
        self.instruments_loaded += 1;
        self.packets_emitted += packets.len() as u64;
        self.updates_emitted += packets
            .iter()
            .map(|packet| packet.len() as u64)
            .sum::<u64>();
    }

    fn record_avro_read(&mut self, elapsed: Duration, raw_events_loaded: usize) {
        self.avro_read.record(elapsed);
        self.raw_events_loaded += raw_events_loaded as u64;
    }

    fn record_packet_normalize(&mut self, elapsed: Duration) {
        self.packet_normalize.record(elapsed);
    }

    fn record_packet_merge(&mut self, elapsed: Duration) {
        self.packet_merge.record(elapsed);
    }

    fn merge_from(&mut self, other: Self) {
        self.instrument_load.count += other.instrument_load.count;
        self.instrument_load.total += other.instrument_load.total;
        self.avro_read.count += other.avro_read.count;
        self.avro_read.total += other.avro_read.total;
        self.packet_normalize.count += other.packet_normalize.count;
        self.packet_normalize.total += other.packet_normalize.total;
        self.packet_merge.count += other.packet_merge.count;
        self.packet_merge.total += other.packet_merge.total;
        self.instruments_loaded += other.instruments_loaded;
        self.raw_events_loaded += other.raw_events_loaded;
        self.packets_emitted += other.packets_emitted;
        self.updates_emitted += other.updates_emitted;
    }

    fn summary(&self) -> String {
        let mut output = String::new();
        writeln!(&mut output, "historical_replay:").expect("write to string");
        writeln!(
            &mut output,
            "  instruments_loaded: {}",
            self.instruments_loaded
        )
        .expect("write to string");
        writeln!(
            &mut output,
            "  raw_events_loaded: {}",
            self.raw_events_loaded
        )
        .expect("write to string");
        writeln!(&mut output, "  packets_emitted: {}", self.packets_emitted)
            .expect("write to string");
        writeln!(&mut output, "  updates_emitted: {}", self.updates_emitted)
            .expect("write to string");
        write_replay_profile_counter_line(&mut output, "instrument_load", &self.instrument_load);
        write_replay_profile_counter_line(&mut output, "avro_read", &self.avro_read);
        write_replay_profile_counter_line(&mut output, "packet_normalize", &self.packet_normalize);
        write_replay_profile_counter_line(&mut output, "packet_merge", &self.packet_merge);
        output
    }
}

#[cfg(feature = "profiling")]
pub(crate) fn replay_profile_start(profile: Option<&HistoricalReplayProfile>) -> Option<Instant> {
    profile.and_then(|profile| profile.enabled().then(Instant::now))
}

#[cfg(feature = "profiling")]
pub(crate) fn record_replay_avro_read(
    profile: Option<&mut HistoricalReplayProfile>,
    start: Option<Instant>,
    raw_events_loaded: usize,
) {
    if let (Some(profile), Some(start)) = (profile, start) {
        profile.record_avro_read(start.elapsed(), raw_events_loaded);
    }
}

#[cfg(feature = "profiling")]
fn write_replay_profile_counter_line(output: &mut String, label: &str, counter: &TimedCounter) {
    writeln!(
        output,
        "  {label}: count={} total={} avg={}",
        counter.count,
        format_replay_profile_duration(counter.total),
        counter
            .average_ns()
            .map(format_replay_profile_ns)
            .unwrap_or_else(|| "n/a".to_owned())
    )
    .expect("write to string");
}

#[cfg(feature = "profiling")]
fn format_replay_profile_duration(duration: Duration) -> String {
    format!("{:.3}ms", duration.as_secs_f64() * 1_000.0)
}

#[cfg(feature = "profiling")]
fn format_replay_profile_ns(ns: u128) -> String {
    if ns >= 1_000_000 {
        format!("{:.3}ms", ns as f64 / 1_000_000.0)
    } else if ns >= 1_000 {
        format!("{:.3}us", ns as f64 / 1_000.0)
    } else {
        format!("{ns}ns")
    }
}

#[derive(Clone)]
pub struct HistoricalMarketDataReader {
    market_data_root: PathBuf,
    market_data_config: Option<PathBuf>,
}

struct InstrumentReplayLoad {
    packets: Vec<MarketDataPacket>,
    #[cfg(feature = "profiling")]
    profile: HistoricalReplayProfile,
}

struct PacketStreamCursor {
    stream_index: usize,
    head: Option<MarketDataPacket>,
    tail: std::vec::IntoIter<MarketDataPacket>,
}

impl PacketStreamCursor {
    fn new(stream_index: usize, packets: Vec<MarketDataPacket>) -> Self {
        let mut tail = packets.into_iter();
        let head = tail.next();
        Self {
            stream_index,
            head,
            tail,
        }
    }

    fn timestamp(&self) -> Option<Timestamp> {
        self.head.as_ref().map(MarketDataPacket::timestamp)
    }

    fn pop(&mut self) -> Option<MarketDataPacket> {
        let packet = self.head.take()?;
        self.head = self.tail.next();
        Some(packet)
    }
}

/// Lazily merge already-loaded per-feed packet streams by packet timestamp.
///
/// The exchange readers preserve feed order within each stream. This iterator picks the lowest
/// timestamp currently available across streams, using the original feed order as a deterministic
/// tie-breaker, without materializing one combined packet vector.
pub struct HistoricalReplayPacketStream {
    cursors: Vec<PacketStreamCursor>,
    packet_count: usize,
    update_count: usize,
}

impl HistoricalReplayPacketStream {
    fn new(streams: Vec<Vec<MarketDataPacket>>) -> Self {
        let packet_count = streams.iter().map(Vec::len).sum();
        let update_count = streams
            .iter()
            .flat_map(|stream| stream.iter())
            .map(MarketDataPacket::len)
            .sum();
        let cursors = streams
            .into_iter()
            .enumerate()
            .map(|(stream_index, packets)| PacketStreamCursor::new(stream_index, packets))
            .collect();
        Self {
            cursors,
            packet_count,
            update_count,
        }
    }

    pub fn packet_count(&self) -> usize {
        self.packet_count
    }

    pub fn update_count(&self) -> usize {
        self.update_count
    }
}

impl Iterator for HistoricalReplayPacketStream {
    type Item = MarketDataPacket;

    fn next(&mut self) -> Option<Self::Item> {
        let stream_index = self
            .cursors
            .iter()
            .filter_map(|cursor| {
                cursor
                    .timestamp()
                    .map(|timestamp| (cursor.stream_index, timestamp))
            })
            .min_by_key(|(stream_index, timestamp)| (*timestamp, *stream_index))
            .map(|(stream_index, _)| stream_index)?;

        self.cursors[stream_index].pop()
    }
}

pub struct HistoricalReplayChunkedPacketStream<'a> {
    replay: &'a HistoricalReplayRun,
    chunk_ns: Timestamp,
    next_start_ns: Timestamp,
    end_ns: Timestamp,
    first_chunk: bool,
    current_chunk: std::vec::IntoIter<MarketDataPacket>,
    packet_count: usize,
    update_count: usize,
    error: Option<anyhow::Error>,
    continuations: Option<Vec<ReplayContinuation>>,
}

impl<'a> HistoricalReplayChunkedPacketStream<'a> {
    fn new(replay: &'a HistoricalReplayRun, chunk_ns: Timestamp) -> Result<Self> {
        if chunk_ns == 0 {
            bail!("historical replay chunk_ns must be positive");
        }
        Ok(Self {
            replay,
            chunk_ns,
            next_start_ns: replay.init_ns,
            end_ns: replay.end_ns,
            first_chunk: true,
            current_chunk: Vec::new().into_iter(),
            packet_count: 0,
            update_count: 0,
            error: None,
            continuations: None,
        })
    }

    pub fn packet_count(&self) -> usize {
        self.packet_count
    }

    pub fn update_count(&self) -> usize {
        self.update_count
    }

    pub fn take_error(&mut self) -> Result<()> {
        if let Some(error) = self.error.take() {
            Err(error)
        } else {
            Ok(())
        }
    }

    fn load_next_chunk(&mut self) -> Result<bool> {
        while self.next_start_ns < self.end_ns {
            let chunk_start_ns = self.next_start_ns;
            let chunk_end_ns = chunk_start_ns
                .saturating_add(self.chunk_ns)
                .min(self.end_ns);
            if chunk_end_ns <= chunk_start_ns {
                self.next_start_ns = self.end_ns;
                return Ok(false);
            }
            self.next_start_ns = chunk_end_ns;
            let first_chunk = self.first_chunk;
            self.first_chunk = false;
            let require_end_coverage =
                self.replay.require_end_coverage && chunk_end_ns == self.end_ns;

            let stream = self.replay.load_packet_stream_for_range(
                chunk_start_ns,
                chunk_end_ns,
                require_end_coverage,
                self.continuations.as_deref_mut(),
            )?;
            let packets = stream
                .filter(|packet| {
                    let timestamp = packet.timestamp();
                    (first_chunk || timestamp >= chunk_start_ns) && timestamp < chunk_end_ns
                })
                .collect::<Vec<_>>();
            if packets.is_empty() {
                continue;
            }
            self.packet_count += packets.len();
            self.update_count += packets.iter().map(MarketDataPacket::len).sum::<usize>();
            self.current_chunk = packets.into_iter();
            return Ok(true);
        }
        Ok(false)
    }
}

impl Iterator for HistoricalReplayChunkedPacketStream<'_> {
    type Item = MarketDataPacket;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(packet) = self.current_chunk.next() {
                return Some(packet);
            }
            match self.load_next_chunk() {
                Ok(true) => {}
                Ok(false) => return None,
                Err(error) => {
                    self.error = Some(error);
                    return None;
                }
            }
        }
    }
}

fn load_instrument_replay_stream(
    reader: HistoricalMarketDataReader,
    instrument: InstrumentId,
    init_ns: Timestamp,
    end_ns: Timestamp,
    require_end_coverage: bool,
    mut continuation: Option<&mut ReplayContinuation>,
    #[cfg(feature = "profiling")] profiling_enabled: bool,
) -> Result<InstrumentReplayLoad> {
    #[cfg(feature = "profiling")]
    let instrument_start = profiling_enabled.then(Instant::now);
    #[cfg(feature = "profiling")]
    let mut profile = HistoricalReplayProfile::default();
    #[cfg(feature = "profiling")]
    profile.set_enabled(profiling_enabled);

    let packets = reader.load_packets_with_profile(
        &instrument,
        init_ns,
        end_ns,
        require_end_coverage,
        continuation.as_deref_mut(),
        #[cfg(feature = "profiling")]
        Some(&mut profile),
    )?;

    if let Some(state) = continuation {
        state.initialized = true;
    }
    #[cfg(feature = "profiling")]
    {
        if let Some(instrument_start) = instrument_start {
            profile.record_instrument_load(instrument_start.elapsed(), &packets);
        }
        Ok(InstrumentReplayLoad { packets, profile })
    }
    #[cfg(not(feature = "profiling"))]
    {
        Ok(InstrumentReplayLoad { packets })
    }
}

impl HistoricalMarketDataReader {
    pub fn new(
        market_data_root: Option<PathBuf>,
        market_data_config: Option<PathBuf>,
    ) -> Result<Self> {
        let market_data_root = market_data_root
            .or_else(|| env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"]).map(PathBuf::from))
            .unwrap_or_else(|| PathBuf::from("data"));
        Ok(Self {
            market_data_root,
            market_data_config,
        })
    }

    /// Load packets for one instrument in the order persisted in the underlying Avro files.
    ///
    /// This deliberately does not sort records. Multi-feed historical runs should use
    /// `HistoricalReplayRun`, which lazily merges per-feed packet streams at the run boundary.
    pub fn load_packets(
        &self,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
    ) -> Result<Vec<MarketDataPacket>> {
        self.load_packets_with_profile(
            instrument,
            start_ns,
            end_ns,
            false,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
    }

    fn load_packets_with_profile(
        &self,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let (exchange, _) = instrument
            .as_str()
            .split_once('.')
            .ok_or_else(|| anyhow!("instrument must have exchange prefix: {instrument}"))?;
        let packets = match exchange {
            "KURU" => KuruHistoricalSource::new(self.market_data_config.clone())?.load_packets(
                &self.market_data_root,
                instrument,
                start_ns,
                end_ns,
                require_end_coverage,
                continuation,
                #[cfg(feature = "profiling")]
                profile.as_deref_mut(),
            ),
            "LIGHTER" => LighterHistoricalSource::new(self.market_data_config.clone())?
                .load_packets(
                    &self.market_data_root,
                    instrument,
                    start_ns,
                    end_ns,
                    require_end_coverage,
                    continuation,
                    #[cfg(feature = "profiling")]
                    profile.as_deref_mut(),
                ),
            "HELLOTRADE" => HelloTradeHistoricalSource::new(self.market_data_config.clone())?
                .load_packets(
                    &self.market_data_root,
                    instrument,
                    start_ns,
                    end_ns,
                    require_end_coverage,
                    continuation,
                    #[cfg(feature = "profiling")]
                    profile.as_deref_mut(),
                ),
            "HYPERLIQUID" => HyperliquidHistoricalSource::new(self.market_data_config.clone())?
                .load_packets(
                    &self.market_data_root,
                    instrument,
                    start_ns,
                    end_ns,
                    require_end_coverage,
                    continuation,
                    #[cfg(feature = "profiling")]
                    profile.as_deref_mut(),
                ),
            "COINBASE" => CoinbaseHistoricalSource::new(self.market_data_config.clone())?
                .load_packets(
                    &self.market_data_root,
                    instrument,
                    start_ns,
                    end_ns,
                    require_end_coverage,
                    continuation,
                    #[cfg(feature = "profiling")]
                    profile.as_deref_mut(),
                ),
            "DATABENTO" => DatabentoHistoricalSource::new(self.market_data_config.clone())?
                .load_packets(
                    &self.market_data_root,
                    instrument,
                    start_ns,
                    end_ns,
                    require_end_coverage,
                    continuation,
                    #[cfg(feature = "profiling")]
                    profile.as_deref_mut(),
                ),
            "BYBIT" => BybitHistoricalSource::new(self.market_data_config.clone())?.load_packets(
                &self.market_data_root,
                instrument,
                start_ns,
                end_ns,
                require_end_coverage,
                continuation,
                #[cfg(feature = "profiling")]
                profile.as_deref_mut(),
            ),
            "BINANCE" => BinanceHistoricalSource::new(self.market_data_config.clone())?
                .load_packets(
                    &self.market_data_root,
                    instrument,
                    start_ns,
                    end_ns,
                    require_end_coverage,
                    continuation,
                    #[cfg(feature = "profiling")]
                    profile.as_deref_mut(),
                ),
            "OKX" => OkxHistoricalSource::new(self.market_data_config.clone())?.load_packets(
                &self.market_data_root,
                instrument,
                start_ns,
                end_ns,
                require_end_coverage,
                continuation,
                #[cfg(feature = "profiling")]
                profile.as_deref_mut(),
            ),
            "PERPL" => PerplHistoricalSource::new(self.market_data_config.clone())?.load_packets(
                &self.market_data_root,
                instrument,
                start_ns,
                end_ns,
                require_end_coverage,
                continuation,
                #[cfg(feature = "profiling")]
                profile.as_deref_mut(),
            ),
            "DRAKE" => DrakeHistoricalSource::new(self.market_data_config.clone())?.load_packets(
                &self.market_data_root,
                instrument,
                start_ns,
                end_ns,
                require_end_coverage,
                continuation,
                #[cfg(feature = "profiling")]
                profile.as_deref_mut(),
            ),
            "CRYSTAL" => CrystalHistoricalSource::new(self.market_data_config.clone())?
                .load_packets(
                    &self.market_data_root,
                    instrument,
                    start_ns,
                    end_ns,
                    require_end_coverage,
                    continuation,
                    #[cfg(feature = "profiling")]
                    profile.as_deref_mut(),
                ),
            "KURU2" => Kuru2HistoricalSource::new(self.market_data_config.clone())?.load_packets(
                &self.market_data_root,
                instrument,
                start_ns,
                end_ns,
                require_end_coverage,
                continuation,
                #[cfg(feature = "profiling")]
                profile.as_deref_mut(),
            ),
            other => bail!("unsupported historical market data exchange {other}"),
        }?;
        // Archives hold decoded venue quantities; convert once per instrument load.
        let multiplier = crate::instrument_metadata::InstrumentMetadataCatalog::configured()?
            .quantity_multiplier(instrument.as_str())?;
        Ok(packets
            .into_iter()
            .map(|packet| crate::quantity_scaling::scale_packet(packet, multiplier))
            .collect())
    }
}

pub struct HistoricalReplayRun {
    reader: HistoricalMarketDataReader,
    instruments: Vec<InstrumentId>,
    init_ns: Timestamp,
    end_ns: Timestamp,
    require_end_coverage: bool,
    #[cfg(feature = "profiling")]
    profile: RefCell<HistoricalReplayProfile>,
}

impl HistoricalReplayRun {
    pub fn new(
        reader: HistoricalMarketDataReader,
        instruments: impl IntoIterator<Item = InstrumentId>,
        init_ns: Timestamp,
        end_ns: Timestamp,
    ) -> Result<Self> {
        let instruments = instruments.into_iter().collect::<Vec<_>>();
        if instruments.is_empty() {
            bail!("historical replay requires at least one feed instrument");
        }
        if init_ns >= end_ns {
            bail!("historical replay init_ts must be < end_ts");
        }
        Ok(Self {
            reader,
            instruments,
            init_ns,
            end_ns,
            require_end_coverage: false,
            #[cfg(feature = "profiling")]
            profile: RefCell::new(HistoricalReplayProfile::default()),
        })
    }

    pub fn from_paths(
        market_data_root: Option<PathBuf>,
        market_data_config: Option<PathBuf>,
        instruments: impl IntoIterator<Item = InstrumentId>,
        init_ns: Timestamp,
        end_ns: Timestamp,
    ) -> Result<Self> {
        Self::new(
            HistoricalMarketDataReader::new(market_data_root, market_data_config)?,
            instruments,
            init_ns,
            end_ns,
        )
    }

    pub fn with_end_coverage_required(mut self) -> Self {
        self.require_end_coverage = true;
        self
    }

    #[cfg(feature = "profiling")]
    pub fn set_profiling_enabled(&mut self, enabled: bool) {
        self.profile.get_mut().set_enabled(enabled);
    }

    #[cfg(feature = "profiling")]
    pub fn profiling_summary(&self) -> String {
        self.profile.borrow().summary()
    }

    pub fn load_packet_stream(&self) -> Result<HistoricalReplayPacketStream> {
        self.load_packet_stream_for_range(
            self.init_ns,
            self.end_ns,
            self.require_end_coverage,
            None,
        )
    }

    pub fn load_chunked_packet_stream(
        &self,
        chunk_ns: Timestamp,
    ) -> Result<HistoricalReplayChunkedPacketStream<'_>> {
        HistoricalReplayChunkedPacketStream::new(self, chunk_ns)
    }

    /// Read bounded windows while preserving each feed's parser and book state.
    /// Unlike independently seeded chunks, this never reapplies bootstrap snapshots.
    pub fn load_continuous_packet_stream(
        &self,
        chunk_ns: Timestamp,
    ) -> Result<HistoricalReplayChunkedPacketStream<'_>> {
        let mut stream = HistoricalReplayChunkedPacketStream::new(self, chunk_ns)?;
        stream.continuations = Some(
            self.instruments
                .iter()
                .map(|_| ReplayContinuation::default())
                .collect(),
        );
        Ok(stream)
    }

    /// Load per-feed packet streams and return a lazy k-way timestamp merge iterator.
    ///
    /// Exchange readers preserve Avro order within a feed. The returned iterator picks the
    /// lowest-timestamp stream head each time, using the configured feed order for ties, while
    /// never reordering packets within one feed.
    fn load_packet_stream_for_range(
        &self,
        init_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuations: Option<&mut [ReplayContinuation]>,
    ) -> Result<HistoricalReplayPacketStream> {
        #[cfg(feature = "profiling")]
        let profiling_enabled = self.profile.borrow().enabled();

        let streams = thread::scope(|scope| {
            let mut handles = Vec::with_capacity(self.instruments.len());
            let states = match continuations {
                Some(states) => states.iter_mut().map(Some).collect::<Vec<_>>(),
                None => self.instruments.iter().map(|_| None).collect(),
            };
            for (instrument, continuation) in self.instruments.iter().zip(states) {
                let reader = self.reader.clone();
                let instrument = instrument.clone();
                handles.push(scope.spawn(move || {
                    load_instrument_replay_stream(
                        reader,
                        instrument,
                        init_ns,
                        end_ns,
                        require_end_coverage,
                        continuation,
                        #[cfg(feature = "profiling")]
                        profiling_enabled,
                    )
                }));
            }

            let mut streams = Vec::with_capacity(handles.len());
            #[cfg(feature = "profiling")]
            let mut profile = HistoricalReplayProfile::default();
            for handle in handles {
                let load = handle
                    .join()
                    .map_err(|_| anyhow!("historical replay worker panicked"))??;
                #[cfg(feature = "profiling")]
                {
                    profile.merge_from(load.profile);
                }
                streams.push(load.packets);
            }
            #[cfg(feature = "profiling")]
            {
                self.profile.borrow_mut().merge_from(profile);
            }
            Ok::<_, anyhow::Error>(streams)
        })?;

        Ok(HistoricalReplayPacketStream::new(streams))
    }

    pub fn load_packets(&self) -> Result<Vec<MarketDataPacket>> {
        let packet_stream = self.load_packet_stream()?;
        #[cfg(feature = "profiling")]
        let merge_start = self.profile.borrow().enabled().then(Instant::now);
        let packets = packet_stream.collect();
        #[cfg(feature = "profiling")]
        if let Some(merge_start) = merge_start {
            self.profile
                .borrow_mut()
                .record_packet_merge(merge_start.elapsed());
        }
        Ok(packets)
    }

    pub fn for_each_packet(
        &self,
        mut on_packet: impl FnMut(MarketDataPacket) -> Result<()>,
    ) -> Result<()> {
        for packet in self.load_packet_stream()? {
            on_packet(packet)?;
        }
        Ok(())
    }
}

/// Group raw exchange events into [`MarketDataPacket`]s by shared timestamp.
///
/// Walks `events` with one-step lookahead so all events that report the same `timestamp_of` value
/// are bundled into a single packet. `apply` mutates per-feed book state for one raw event and
/// returns the resulting normalized updates; emitted updates from same-timestamp events are merged
/// into one packet. Events whose application yields no updates do not produce a packet, but they
/// still anchor the timestamp window for any subsequent same-timestamp events.
///
/// Iteration stops after processing the first packet whose timestamp reaches or exceeds `end_ns`,
/// matching the way each exchange reader trims its tail.
pub(crate) fn collect_packets<E, T, F>(
    events: Vec<E>,
    timestamp_of: T,
    end_ns: i64,
    mut apply: F,
    #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
) -> Result<Vec<MarketDataPacket>>
where
    T: Fn(&E) -> i64,
    F: FnMut(E) -> Result<Vec<MarketDataUpdate>>,
{
    #[cfg(feature = "profiling")]
    let normalize_start = replay_profile_start(profile.as_deref());
    let mut packets = Vec::new();
    let mut iter = events.into_iter().peekable();
    while let Some(event) = iter.next() {
        let timestamp_ns = timestamp_of(&event);
        let mut updates = apply(event)?;
        while iter
            .peek()
            .is_some_and(|next| timestamp_of(next) == timestamp_ns)
        {
            let next = iter.next().expect("peeked event is present");
            updates.extend(apply(next)?);
        }
        if !updates.is_empty() {
            packets.push(MarketDataPacket::new(updates));
        }
        if timestamp_ns >= end_ns {
            break;
        }
    }
    #[cfg(feature = "profiling")]
    if let (Some(profile), Some(normalize_start)) = (profile.as_deref_mut(), normalize_start) {
        profile.record_packet_normalize(normalize_start.elapsed());
    }
    Ok(packets)
}

pub(crate) fn blockchain_attrs(fields: &[(String, AvroValue)]) -> Result<BlockchainAttrs> {
    let block_number = u64::try_from(long_field(fields, "blockNumber")?)
        .context("blockNumber must be non-negative")?;
    let transaction_index = optional_long_field(fields, "transactionIndex")?
        .map(|value| u64::try_from(value).context("transactionIndex must be non-negative"))
        .transpose()?;
    let log_index =
        u64::try_from(long_field(fields, "logIndex")?).context("logIndex must be non-negative")?;
    let transaction_hash = fixed_hex_field(fields, "transactionHash")?;
    Ok(BlockchainAttrs::new_optional(
        block_number,
        transaction_index,
        log_index,
    ))
    .map(|attrs| attrs.with_transaction_hash(transaction_hash))
}

pub(crate) fn optional_chain_position(
    fields: &[(String, AvroValue)],
) -> Result<Option<ChainPosition>> {
    let Some(block_number) = optional_long_field(fields, "lastBlockNumber")? else {
        return Ok(None);
    };
    let Some(log_index) = optional_long_field(fields, "lastLogIndex")? else {
        return Ok(None);
    };
    Ok(Some(ChainPosition {
        block_number: u64::try_from(block_number)
            .context("lastBlockNumber must be non-negative")?,
        log_index: u64::try_from(log_index).context("lastLogIndex must be non-negative")?,
    }))
}

pub(crate) fn is_after_seed_position(
    seed_position: Option<ChainPosition>,
    attrs: Option<&BlockchainAttrs>,
) -> bool {
    let Some(seed_position) = seed_position else {
        return true;
    };
    attrs
        .map(ChainPosition::from_attrs)
        .map(|event_position| event_position.is_after(seed_position))
        .unwrap_or(true)
}

pub(crate) fn replay_incremental_start_ns(
    seed_position: Option<ChainPosition>,
    snapshot_start_ns: i64,
) -> i64 {
    if seed_position.is_some() {
        snapshot_start_ns
            .saturating_sub(SNAPSHOT_INCREMENTAL_LOOKBACK_NS)
            .max(0)
    } else {
        snapshot_start_ns
    }
}

pub(crate) fn record_fields(value: &AvroValue) -> Result<&[(String, AvroValue)]> {
    match value {
        AvroValue::Record(fields) => Ok(fields),
        other => bail!("expected record, got {other:?}"),
    }
}

fn field<'a>(fields: &'a [(String, AvroValue)], name: &str) -> Result<&'a AvroValue> {
    fields
        .iter()
        .find_map(|(field_name, value)| (field_name == name).then_some(value))
        .ok_or_else(|| anyhow!("missing field {name}"))
}

fn field_at<'a>(
    fields: &'a [(String, AvroValue)],
    index: usize,
    name: &str,
) -> Result<&'a AvroValue> {
    if let Some((field_name, value)) = fields.get(index) {
        if field_name == name {
            return Ok(value);
        }
    }
    field(fields, name)
}

pub(crate) fn long_field(fields: &[(String, AvroValue)], name: &str) -> Result<i64> {
    match field(fields, name)? {
        AvroValue::Long(value) => Ok(*value),
        other => bail!("field {name} expected long, got {other:?}"),
    }
}

fn long_field_at(fields: &[(String, AvroValue)], index: usize, name: &str) -> Result<i64> {
    match field_at(fields, index, name)? {
        AvroValue::Long(value) => Ok(*value),
        other => bail!("field {name} expected long, got {other:?}"),
    }
}

fn fixed_hex_field(fields: &[(String, AvroValue)], name: &str) -> Result<String> {
    match field(fields, name)? {
        AvroValue::Fixed(_, bytes) => Ok(hex_data(bytes)),
        other => bail!("field {name} expected fixed bytes, got {other:?}"),
    }
}

fn double_field_at(fields: &[(String, AvroValue)], index: usize, name: &str) -> Result<f64> {
    match field_at(fields, index, name)? {
        AvroValue::Double(value) => Ok(*value),
        other => bail!("field {name} expected double, got {other:?}"),
    }
}

pub(crate) fn optional_long_field(
    fields: &[(String, AvroValue)],
    name: &str,
) -> Result<Option<i64>> {
    match fields
        .iter()
        .find_map(|(field_name, value)| (field_name == name).then_some(value))
    {
        Some(AvroValue::Long(value)) => Ok(Some(*value)),
        Some(AvroValue::Union(_, value)) if matches!(value.as_ref(), AvroValue::Null) => Ok(None),
        Some(AvroValue::Union(_, value)) => match value.as_ref() {
            AvroValue::Long(value) => Ok(Some(*value)),
            other => bail!("field {name} expected optional long, got {other:?}"),
        },
        Some(other) => bail!("field {name} expected long, got {other:?}"),
        None => Ok(None),
    }
}

pub(crate) fn array_field<'a>(
    fields: &'a [(String, AvroValue)],
    name: &str,
) -> Result<&'a [AvroValue]> {
    match field(fields, name)? {
        AvroValue::Array(values) => Ok(values),
        other => bail!("field {name} expected array, got {other:?}"),
    }
}

fn array_field_at<'a>(
    fields: &'a [(String, AvroValue)],
    index: usize,
    name: &str,
) -> Result<&'a [AvroValue]> {
    match field_at(fields, index, name)? {
        AvroValue::Array(values) => Ok(values),
        other => bail!("field {name} expected array, got {other:?}"),
    }
}

pub(crate) fn union_record_field<'a>(
    fields: &'a [(String, AvroValue)],
    name: &str,
) -> Result<(u32, &'a [(String, AvroValue)])> {
    match field(fields, name)? {
        AvroValue::Union(index, value) => Ok((*index, record_fields(value)?)),
        other => bail!("field {name} expected union record, got {other:?}"),
    }
}

fn union_record_field_at<'a>(
    fields: &'a [(String, AvroValue)],
    index: usize,
    name: &str,
) -> Result<(u32, &'a [(String, AvroValue)])> {
    match field_at(fields, index, name)? {
        AvroValue::Union(index, value) => Ok((*index, record_fields(value)?)),
        other => bail!("field {name} expected union record, got {other:?}"),
    }
}

pub(crate) fn side_field(fields: &[(String, AvroValue)], name: &str) -> Result<Side> {
    match field(fields, name)? {
        AvroValue::Enum(_, value) if value == "Buy" => Ok(Side::Buy),
        AvroValue::Enum(_, value) if value == "Sell" => Ok(Side::Sell),
        other => bail!("field {name} expected Buy/Sell enum, got {other:?}"),
    }
}

fn side_field_at(fields: &[(String, AvroValue)], index: usize, name: &str) -> Result<Side> {
    match field_at(fields, index, name)? {
        AvroValue::Enum(_, value) if value == "Buy" => Ok(Side::Buy),
        AvroValue::Enum(_, value) if value == "Sell" => Ok(Side::Sell),
        other => bail!("field {name} expected Buy/Sell enum, got {other:?}"),
    }
}

pub(crate) fn decimal_field(fields: &[(String, AvroValue)], name: &str) -> Result<BigInt> {
    match field(fields, name)? {
        AvroValue::Decimal(value) => Ok(BigInt::from(value.clone())),
        other => bail!("field {name} expected decimal, got {other:?}"),
    }
}

pub(crate) fn decimal_to_f64(
    fields: &[(String, AvroValue)],
    name: &str,
    scale: i32,
) -> Result<f64> {
    scaled_decimal_to_f64(&decimal_field(fields, name)?, scale)
}

pub(crate) fn scaled_decimal_to_f64(value: &BigInt, scale: i32) -> Result<f64> {
    let value = value
        .to_f64()
        .ok_or_else(|| anyhow!("decimal value does not fit in f64"))?;
    Ok(value / 10_f64.powi(scale))
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_feed::TradeUpdate;

    #[test]
    fn collect_packets_groups_same_timestamp_events() {
        struct RawEvent {
            ts: i64,
            price: f64,
        }
        let events = vec![
            RawEvent { ts: 10, price: 1.0 },
            RawEvent { ts: 10, price: 2.0 },
            RawEvent { ts: 20, price: 3.0 },
            RawEvent { ts: 30, price: 4.0 },
            RawEvent { ts: 30, price: 5.0 },
            RawEvent { ts: 30, price: 6.0 },
        ];

        let packets = collect_packets(
            events,
            |event| event.ts,
            i64::MAX,
            |event| {
                Ok(vec![MarketDataUpdate::trade_update(
                    "EX.A",
                    TradeUpdate::new(event.ts as u64, Side::Buy, event.price, 1.0),
                )])
            },
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();

        assert_eq!(packets.len(), 3);
        assert_eq!(packets[0].len(), 2);
        assert_eq!(packets[1].len(), 1);
        assert_eq!(packets[2].len(), 3);
        assert_eq!(
            packets
                .iter()
                .map(MarketDataPacket::timestamp)
                .collect::<Vec<_>>(),
            vec![10, 20, 30]
        );
    }

    #[test]
    fn collect_packets_skips_events_that_produce_no_updates() {
        struct RawEvent {
            ts: i64,
            emit: bool,
        }
        let events = vec![
            RawEvent { ts: 5, emit: false },
            RawEvent { ts: 5, emit: true },
            RawEvent { ts: 7, emit: false },
            RawEvent { ts: 9, emit: true },
        ];

        let packets = collect_packets(
            events,
            |event| event.ts,
            i64::MAX,
            |event| {
                Ok(if event.emit {
                    vec![MarketDataUpdate::trade_update(
                        "EX.A",
                        TradeUpdate::new(event.ts as u64, Side::Buy, 1.0, 1.0),
                    )]
                } else {
                    Vec::new()
                })
            },
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();

        assert_eq!(
            packets
                .iter()
                .map(MarketDataPacket::timestamp)
                .collect::<Vec<_>>(),
            vec![5, 9]
        );
    }

    #[test]
    fn collect_packets_stops_after_first_packet_at_or_past_end_ns() {
        struct RawEvent {
            ts: i64,
        }
        let events = vec![
            RawEvent { ts: 1 },
            RawEvent { ts: 5 },
            RawEvent { ts: 12 },
            RawEvent { ts: 18 },
        ];

        let packets = collect_packets(
            events,
            |event| event.ts,
            10,
            |event| {
                Ok(vec![MarketDataUpdate::trade_update(
                    "EX.A",
                    TradeUpdate::new(event.ts as u64, Side::Buy, 1.0, 1.0),
                )])
            },
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();

        assert_eq!(
            packets
                .iter()
                .map(MarketDataPacket::timestamp)
                .collect::<Vec<_>>(),
            vec![1, 5, 12]
        );
    }

    #[test]
    fn seed_position_filters_included_blockchain_events() {
        let seed = Some(ChainPosition {
            block_number: 10,
            log_index: 7,
        });

        let before = BlockchainAttrs::new(10, 1, 6);
        let same = BlockchainAttrs::new(10, 2, 7);
        let after_same_timestamp = BlockchainAttrs::new(10, 2, 8);
        let later_block = BlockchainAttrs::new(11, 0, 0);

        assert!(!is_after_seed_position(seed, Some(&before)));
        assert!(!is_after_seed_position(seed, Some(&same)));
        assert!(is_after_seed_position(seed, Some(&after_same_timestamp)));
        assert!(is_after_seed_position(seed, Some(&later_block)));
    }

    #[test]
    fn chain_seed_replays_incrementals_before_snapshot_timestamp() {
        let seed = Some(ChainPosition {
            block_number: 10,
            log_index: 7,
        });

        assert_eq!(
            replay_incremental_start_ns(seed, 12_000_000_000),
            2_000_000_000
        );
        assert_eq!(replay_incremental_start_ns(seed, 5), 0);
        assert_eq!(replay_incremental_start_ns(None, 123), 123);
    }

    #[test]
    fn packet_stream_orders_heads_without_reordering_a_stream() {
        let packet_stream = HistoricalReplayPacketStream::new(vec![
            vec![
                MarketDataPacket::trade_update(
                    InstrumentId::from("EX.A"),
                    TradeUpdate::new(30, Side::Buy, 100.0, 1.0),
                ),
                MarketDataPacket::trade_update(
                    InstrumentId::from("EX.A"),
                    TradeUpdate::new(5, Side::Buy, 101.0, 1.0),
                ),
            ],
            vec![MarketDataPacket::trade_update(
                InstrumentId::from("EX.B"),
                TradeUpdate::new(10, Side::Buy, 101.0, 1.0),
            )],
            vec![MarketDataPacket::trade_update(
                InstrumentId::from("EX.C"),
                TradeUpdate::new(10, Side::Buy, 102.0, 1.0),
            )],
        ]);
        assert_eq!(packet_stream.packet_count(), 4);
        assert_eq!(packet_stream.update_count(), 4);
        let packets = packet_stream.collect::<Vec<_>>();

        assert_eq!(
            packets
                .iter()
                .map(MarketDataPacket::instrument)
                .map(InstrumentId::as_str)
                .collect::<Vec<_>>(),
            vec!["EX.B", "EX.C", "EX.A", "EX.A"]
        );
        assert_eq!(
            packets
                .iter()
                .map(MarketDataPacket::timestamp)
                .collect::<Vec<_>>(),
            vec![10, 10, 30, 5]
        );
    }
}
