use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use super::recorded_markets::market_dir_name;
use crate::level_events::ArchivedTradeSide;
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::MarketDataPacket;
use anyhow::{Result, anyhow};
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    // Lighter archives a `tradeType` of its own, which says nothing about
    // whether the trade printed on the book. All of its trades did.
    book_trade_type: None,
    // It snapshots only on subscribe.
    seeds_from_snapshot: false,
};

pub(crate) struct LighterHistoricalSource;

impl LighterHistoricalSource {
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
        load_level_packets(
            &ARCHIVE,
            &self.market_dir(market_data_root, instrument)?,
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    /// The market directory `instrument` is recorded in, named by its newest
    /// segment header or, for segments recorded before the header existed,
    /// its sidecar.
    fn market_dir(&self, market_data_root: &Path, instrument: &InstrumentId) -> Result<PathBuf> {
        let lighter = market_data_root.join("lighter");
        for market_type in ["perp", "spot"] {
            let events = lighter.join(market_type).join("events");
            if let Some(dir) = market_dir_name(&events, instrument.as_str())? {
                return Ok(events.join(dir));
            }
        }
        Err(anyhow!(
            "no Lighter market recorded under {} for instrument {instrument}",
            lighter.display()
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sidecar_names_a_market_recorded_before_headers() {
        let root = std::env::temp_dir().join(format!("lighter_sidecar_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        crate::replay::recorded_markets::write_legacy_market(
            &root.join("lighter/perp/events/MON"),
            "lighter",
            "LIGHTER.MONUSDCP",
            serde_json::json!({"market_type": "perp", "symbol": "MON", "market_index": 91}),
            serde_json::json!({}),
        );
        let source = LighterHistoricalSource;
        assert_eq!(
            source
                .market_dir(&root, &InstrumentId::from("LIGHTER.MONUSDCP"))
                .unwrap(),
            root.join("lighter/perp/events/MON")
        );
        assert!(
            source
                .market_dir(&root, &InstrumentId::from("LIGHTER.MON"))
                .is_err()
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
