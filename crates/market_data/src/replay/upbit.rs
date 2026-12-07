use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use super::recorded_markets::market_dir_name;
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::MarketDataPacket;
use anyhow::{Result, anyhow};
use std::path::Path;

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: crate::upbit::TRADE_SIDE,
    // Upbit's spot trades all printed on the book.
    book_trade_type: None,
    // Every Upbit orderbook message is a full top-30 snapshot.
    seeds_from_snapshot: true,
};

pub(crate) struct UpbitHistoricalSource;

impl UpbitHistoricalSource {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let events = market_data_root.join("upbit").join("events");
        load_level_packets(
            &ARCHIVE,
            &events.join(self.market_dir(&events, instrument)?),
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    /// The market directory under `events` that `instrument` is recorded in,
    /// named by its newest segment header.
    fn market_dir(&self, events: &Path, instrument: &InstrumentId) -> Result<String> {
        market_dir_name(events, instrument.as_str())?.ok_or_else(|| {
            anyhow!(
                "no Upbit market recorded under {} for instrument {instrument}",
                events.display()
            )
        })
    }
}
