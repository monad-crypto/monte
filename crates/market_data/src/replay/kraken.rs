use super::canonical_market_data_config_path;
use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use crate::kraken::{market_dir, normalize_symbol};
use crate::level_events::ArchivedTradeSide;
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::MarketDataPacket;
use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
};

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    // Kraken's spot trades all printed on the book.
    book_trade_type: None,
    // The recorder archives an image of its checksum-verified book every
    // minute, from the first recording on.
    seeds_from_snapshot: true,
};

/// For the Kraken recorder's archive test.
#[cfg(test)]
pub(crate) fn load_test_packets(
    market_data_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
) -> Result<Vec<MarketDataPacket>> {
    KrakenHistoricalSource::new(None)?.load_packets(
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

pub(crate) struct KrakenHistoricalSource {
    /// Instrument and archive directory of each configured pair.
    markets: Vec<(String, String)>,
}

impl KrakenHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let path = market_data_config
            .unwrap_or_else(|| canonical_market_data_config_path("kraken-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        let config: KrakenMarketDataConfigFile = serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .map(|market| {
                    let symbol = normalize_symbol(market.symbol.as_deref().unwrap_or(&market.pair));
                    (format!("KRAKEN.{symbol}"), market_dir(&market.pair))
                })
                .collect(),
        })
    }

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
        load_level_packets(
            &ARCHIVE,
            &market_data_root
                .join("kraken")
                .join("events")
                .join(self.market_dir(instrument)?),
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    fn market_dir(&self, instrument: &InstrumentId) -> Result<&str> {
        self.markets
            .iter()
            .find(|(configured, _)| configured == instrument.as_str())
            .map(|(_, dir)| dir.as_str())
            .ok_or_else(|| anyhow!("no Kraken market configured for instrument {instrument}"))
    }
}

#[derive(Deserialize)]
struct KrakenMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<KrakenMarketDataConfigMarket>,
}

#[derive(Deserialize)]
struct KrakenMarketDataConfigMarket {
    pair: String,
    #[serde(default)]
    symbol: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_config_maps_each_pair_to_its_archive_directory() {
        let source = KrakenHistoricalSource::new(None).unwrap();
        let dir = |instrument: &str| {
            source
                .market_dir(&InstrumentId::from(instrument))
                .unwrap()
                .to_string()
        };
        assert_eq!(dir("KRAKEN.USDCUSD"), "USDC-USD");
        // Kraken's websocket v2 spells Bitcoin `BTC`, not the `XBT` its REST
        // `AssetPairs` still reports, so the archive directory does too.
        assert_eq!(dir("KRAKEN.BTCUSD"), "BTC-USD");
        assert_eq!(dir("KRAKEN.ETHUSD"), "ETH-USD");
        assert!(
            source
                .market_dir(&InstrumentId::from("KRAKEN.USDC/USD"))
                .is_err()
        );
        assert!(
            source
                .market_dir(&InstrumentId::from("KRAKEN.XBTUSD"))
                .is_err()
        );
    }
}
