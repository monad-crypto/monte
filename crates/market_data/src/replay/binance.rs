use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use crate::level_events::{ArchivedTradeSide, BOOK_TRADE_TYPE};
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::MarketDataPacket;
#[cfg(test)]
use algo_mm_engine::MarketDataUpdate;
use anyhow::{Result, anyhow};
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;
use super::recorded_markets::market_dir_name;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    // Binance's USD-M `X`, archived as `tradeType`.
    book_trade_type: Some(BOOK_TRADE_TYPE),
    // Every partial-depth message is a whole book, and the diff-depth
    // recorder archives its book every minute.
    seeds_from_snapshot: true,
};

/// Replay a Binance archive file through this venue's own archive config,
/// for the recorder's round-trip test.
#[cfg(test)]
pub(crate) fn replay_archive_file(
    path: &Path,
    instrument: &InstrumentId,
) -> Result<Vec<MarketDataUpdate>> {
    super::level_archive::replay_archive_file(&ARCHIVE, path, instrument)
}

/// Load packets from a Binance archive under `market_data_root` as replay
/// does, for the recorder's replay-seeding test. `continuing` stands for a
/// later window of a continuous replay.
#[cfg(test)]
pub(crate) fn load_test_packets(
    market_data_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    continuing: bool,
) -> Result<Vec<MarketDataPacket>> {
    let mut continuation = ReplayContinuation::default();
    continuation.initialized = continuing;
    BinanceHistoricalSource.load_packets(
        market_data_root,
        instrument,
        start_ns,
        end_ns,
        false,
        Some(&mut continuation),
        #[cfg(feature = "profiling")]
        None,
    )
}

pub(crate) struct BinanceHistoricalSource;

impl BinanceHistoricalSource {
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
    ) -> Result<BinanceMarketConfig> {
        for category in [BinanceCategory::Spot, BinanceCategory::Usdm] {
            let events = market_data_root
                .join("binance")
                .join(category.as_str())
                .join("events");
            if let Some(symbol) = market_dir_name(&events, instrument.as_str())? {
                return Ok(BinanceMarketConfig { category, symbol });
            }
        }
        Err(anyhow!(
            "no Binance market recorded under {} for instrument {instrument}",
            market_data_root.join("binance").display()
        ))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BinanceCategory {
    Spot,
    Usdm,
}

impl BinanceCategory {
    fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Usdm => "usdm",
        }
    }
}

#[derive(Clone, Debug)]
struct BinanceMarketConfig {
    category: BinanceCategory,
    symbol: String,
}

fn market_dir(market_data_root: &Path, category: BinanceCategory, symbol: &str) -> PathBuf {
    market_data_root
        .join("binance")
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
        let root = std::env::temp_dir().join(format!("binance_sidecar_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        write_legacy_market(
            &root.join("binance/usdm/events/MONUSDT"),
            "binance",
            "BINANCE.MONUSDTP",
            json!({"category": "perp", "symbol": "MONUSDT"}),
            json!({}),
        );
        let market = BinanceHistoricalSource
            .market_for_instrument(&root, &InstrumentId::from("BINANCE.MONUSDTP"))
            .unwrap();
        assert_eq!(market.category, BinanceCategory::Usdm);
        assert_eq!(market.symbol, "MONUSDT");
        for other in ["BINANCE.MONUSDT", "BINANCE_PERP.MONUSDT"] {
            assert!(
                BinanceHistoricalSource
                    .market_for_instrument(&root, &InstrumentId::from(other))
                    .is_err(),
                "{other} should not resolve"
            );
        }
        let _ = std::fs::remove_dir_all(&root);
    }
}
