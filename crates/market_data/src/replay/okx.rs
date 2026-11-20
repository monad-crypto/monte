use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use crate::level_events::ArchivedTradeSide;
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::MarketDataPacket;
use anyhow::{Result, anyhow};
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;
use super::recorded_markets::market_dir_name;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    // The venue's trades all printed on the book.
    book_trade_type: None,
    // It snapshots only on subscribe.
    seeds_from_snapshot: false,
};

pub(crate) struct OkxHistoricalSource;

impl OkxHistoricalSource {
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
            &market_dir(market_data_root, instrument)?,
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

/// The market directory `instrument` is recorded in, named by its newest
/// segment header or, for segments recorded before the header existed, its
/// sidecar.
fn market_dir(market_data_root: &Path, instrument: &InstrumentId) -> Result<PathBuf> {
    for category in ["spot", "swap"] {
        let events = market_data_root.join("okx").join(category).join("events");
        if let Some(inst_id) = market_dir_name(&events, instrument.as_str())? {
            return Ok(events.join(inst_id));
        }
    }
    Err(anyhow!(
        "no OKX market recorded under {} for instrument {instrument}",
        market_data_root.join("okx").display()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sidecar_names_a_market_recorded_before_headers() {
        let root = std::env::temp_dir().join(format!("okx_sidecar_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        crate::replay::recorded_markets::write_legacy_market(
            &root.join("okx/swap/events/MON-USDT-SWAP"),
            "okx",
            "OKX.MONUSDTP",
            serde_json::json!({"category": "swap", "inst_id": "MON-USDT-SWAP"}),
            serde_json::json!({}),
        );
        assert_eq!(
            market_dir(&root, &InstrumentId::from("OKX.MONUSDTP")).unwrap(),
            root.join("okx/swap/events/MON-USDT-SWAP")
        );
        for other in ["OKX.MONUSDT", "OKX_SWAP.MONUSDT"] {
            assert!(market_dir(&root, &InstrumentId::from(other)).is_err());
        }
        let _ = std::fs::remove_dir_all(&root);
    }
}
