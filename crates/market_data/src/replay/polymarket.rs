use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use super::recorded_markets::market_dir_name;
use crate::level_events::ArchivedTradeSide;
use anyhow::{Result, anyhow};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use std::path::Path;

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    // Polymarket's public last_trade_price prints CLOB trades directly.
    book_trade_type: None,
    // The Polymarket recorder writes a full book snapshot on subscribe, after
    // trade matches, and every minute.
    seeds_from_snapshot: true,
};

pub(crate) struct PolymarketHistoricalSource;

impl PolymarketHistoricalSource {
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
        let events = market_data_root.join("polymarket").join("events");
        let dir = market_dir_name(&events, instrument.as_str())?.ok_or_else(|| {
            anyhow!(
                "no Polymarket market recorded under {} for instrument {instrument}",
                events.display()
            )
        })?;
        load_level_packets(
            &ARCHIVE,
            &events.join(dir),
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }
}
