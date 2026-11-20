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
    // The recorder archives its merged book every minute. A recording from
    // before it merged depths (2026-10-29) holds a venue snapshot only where
    // the recorder subscribed, which seeds a replay starting within 15
    // minutes of it.
    seeds_from_snapshot: true,
};

/// Load packets from a Bybit archive under `market_data_root` as replay does,
/// for the recorder's replay-seeding test.
#[cfg(test)]
pub(crate) fn load_test_packets(
    market_data_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
) -> Result<Vec<MarketDataPacket>> {
    BybitHistoricalSource.load_packets(
        market_data_root,
        instrument,
        start_ns,
        end_ns,
        false,
        None,
        #[cfg(feature = "profiling")]
        None,
    )
}

pub(crate) struct BybitHistoricalSource;

impl BybitHistoricalSource {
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
        let market = self.market_for_instrument(market_data_root, instrument)?;
        load_level_packets(
            &ARCHIVE,
            &market_dir(market_data_root, market.category, &market.symbol),
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    /// The market `instrument` is recorded under, named by its market
    /// directory's newest segment header or, for segments recorded before
    /// the header existed, its sidecar.
    fn market_for_instrument(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
    ) -> Result<BybitMarketConfig> {
        for category in [BybitCategory::Spot, BybitCategory::Linear] {
            let events = market_data_root
                .join("bybit")
                .join(category.as_str())
                .join("events");
            if let Some(symbol) = market_dir_name(&events, instrument.as_str())? {
                return Ok(BybitMarketConfig { category, symbol });
            }
        }
        Err(anyhow!(
            "no Bybit market recorded under {} for instrument {instrument}",
            market_data_root.join("bybit").display()
        ))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BybitCategory {
    Spot,
    Linear,
}

impl BybitCategory {
    fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Linear => "linear",
        }
    }
}

#[derive(Clone, Debug)]
struct BybitMarketConfig {
    category: BybitCategory,
    symbol: String,
}

fn market_dir(market_data_root: &Path, category: BybitCategory, symbol: &str) -> PathBuf {
    market_data_root
        .join("bybit")
        .join(category.as_str())
        .join("events")
        .join(symbol)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replay::recorded_markets::write_legacy_market;
    use serde_json::json;

    #[test]
    fn a_sidecar_names_a_market_recorded_before_headers() {
        let root = std::env::temp_dir().join(format!("bybit_sidecar_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        write_legacy_market(
            &root.join("bybit/linear/events/MONUSDT"),
            "bybit",
            "BYBIT.MONUSDTP",
            json!({"category": "perp", "symbol": "MONUSDT"}),
            json!({}),
        );
        let market = BybitHistoricalSource
            .market_for_instrument(&root, &InstrumentId::from("BYBIT.MONUSDTP"))
            .unwrap();
        assert_eq!(market.category, BybitCategory::Linear);
        assert_eq!(market.symbol, "MONUSDT");
        for other in ["BYBIT.MONUSDT", "BYBIT_PERP.MONUSDT"] {
            assert!(
                BybitHistoricalSource
                    .market_for_instrument(&root, &InstrumentId::from(other))
                    .is_err(),
                "{other} should not resolve"
            );
        }
        let _ = std::fs::remove_dir_all(&root);
    }
}
