#[cfg(feature = "profiling")]
use crate::profile::profiling_enabled_from_env;
use crate::{
    capture::{DataCaptureProcess, SignalDumpCsvHandler, capture_event_loop_clock_config},
    util::{feed_instruments_from_config, init_ns_from_config, required_timestamp_ns},
};
use algo_mm_config::DataCaptureConfig;
use algo_mm_core::Timestamp;
use algo_mm_engine::{MarketDataEngine, VenueEventLoop};
use algo_mm_market_data::replay::{HistoricalMarketDataReader, HistoricalReplayRun};
use algo_mm_valuation::SignalRegistry;
use anyhow::{Result, bail};
#[cfg(feature = "profiling")]
use std::time::Instant;
use std::{io::Write, path::PathBuf};

// Read one-minute input windows while keeping capture and signal state alive.
const REPLAY_CHUNK_NS: Timestamp = 60 * 1_000_000_000;

pub(crate) struct HistoricalSignalDumpRun {
    replay: HistoricalReplayRun,
    event_loop: VenueEventLoop,
    market_data: MarketDataEngine,
    data_capture: DataCaptureProcess,
}
impl HistoricalSignalDumpRun {
    pub(crate) fn new(
        config: DataCaptureConfig,
        market_data_root: Option<PathBuf>,
        market_data_config: Option<PathBuf>,
    ) -> Result<Self> {
        let output_format = config.output_format.as_deref().unwrap_or("csv");
        if output_format != "csv" {
            bail!("SignalDump currently supports csv output, got {output_format}");
        }

        let start_ns = required_timestamp_ns(config.start_ts.as_ref(), "start_ts")?;
        let end_ns = required_timestamp_ns(config.end_ts.as_ref(), "end_ts")?;
        let init_ns = init_ns_from_config(&config, start_ns)?;
        if init_ns > start_ns {
            bail!("init_ts must be <= start_ts");
        }
        if start_ns >= end_ns {
            bail!("start_ts must be < end_ts");
        }

        let registry = SignalRegistry::with_builtins();
        let instruments = feed_instruments_from_config(&config)?;
        #[cfg(feature = "profiling")]
        let profiling_enabled = profiling_enabled_from_env();
        let market_data =
            MarketDataEngine::from_signal_configs(&config.signals, instruments.clone(), &registry)?;
        #[cfg(feature = "profiling")]
        let market_data = {
            let mut market_data = market_data;
            market_data.set_profiling_enabled(profiling_enabled);
            market_data
        };
        let mut data_capture = DataCaptureProcess::new(&config, start_ns, end_ns)?;
        data_capture.resolve_signal_indices(&market_data)?;
        let clock_config = capture_event_loop_clock_config(&config, start_ns)?;
        #[cfg(feature = "profiling")]
        let data_capture = {
            let mut data_capture = data_capture;
            data_capture.set_profiling_enabled(profiling_enabled);
            data_capture
        };
        let replay = HistoricalReplayRun::new(
            HistoricalMarketDataReader::new(market_data_root, market_data_config)?,
            instruments,
            init_ns,
            end_ns,
        )?;
        #[cfg(feature = "profiling")]
        let replay = {
            let mut replay = replay;
            replay.set_profiling_enabled(profiling_enabled);
            replay
        };
        let event_loop = VenueEventLoop::new(init_ns, end_ns, clock_config)?;

        Ok(Self {
            replay,
            event_loop,
            market_data,
            data_capture,
        })
    }

    fn run_capture(&mut self) -> Result<()> {
        self.run_capture_chunked(REPLAY_CHUNK_NS)
    }

    fn run_capture_chunked(&mut self, chunk_ns: Timestamp) -> Result<()> {
        let mut packets = self.replay.load_continuous_packet_stream(chunk_ns)?;
        #[cfg(feature = "profiling")]
        let profiling = self.data_capture.profile.enabled();
        #[cfg(feature = "profiling")]
        let mut replay_elapsed = std::time::Duration::ZERO;
        {
            let mut handler = SignalDumpCsvHandler {
                market_data: &mut self.market_data,
                data_capture: &mut self.data_capture,
            };
            // Loading happens lazily in next(), so time it separately from signal evaluation.
            #[cfg(feature = "profiling")]
            let stream = std::iter::from_fn(|| {
                let start = profiling.then(Instant::now);
                let packet = packets.next();
                if let Some(start) = start {
                    replay_elapsed += start.elapsed();
                }
                packet
            });
            #[cfg(not(feature = "profiling"))]
            let stream = &mut packets;
            self.event_loop.run_replay(stream, &mut handler)?;
        }
        // Iterator exhaustion can mean a deferred read error, not successful completion.
        packets.take_error()?;
        #[cfg(feature = "profiling")]
        {
            if profiling {
                self.data_capture
                    .profile
                    .replay_load_total
                    .record(replay_elapsed);
            }
            self.data_capture.profile.packets_loaded = packets.packet_count() as u64;
            self.data_capture.profile.updates_loaded = packets.update_count() as u64;
        }
        self.data_capture
            .fulfill_remaining_time_lookaheads(&self.market_data);
        Ok(())
    }

    pub(crate) fn write_csv<W: Write>(&mut self, writer: &mut W) -> Result<()> {
        self.run_capture()?;

        #[cfg(feature = "profiling")]
        {
            self.data_capture.write_csv_profiled(writer)?;
        }
        #[cfg(not(feature = "profiling"))]
        {
            self.data_capture.write_csv(writer)?;
        }
        Ok(())
    }

    #[cfg(feature = "profiling")]
    pub(crate) fn profiling_summary(&self) -> Option<String> {
        if !self.market_data.profiling_enabled() {
            return None;
        }
        let mut summary = self.data_capture.profile.summary();
        summary.push_str(&self.replay.profiling_summary());
        summary.push_str(&self.market_data.profiling_summary());
        Some(summary)
    }
}

#[cfg(test)]
#[path = "dump_tests.rs"]
mod tests;
