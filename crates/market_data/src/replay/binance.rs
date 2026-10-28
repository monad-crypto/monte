use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use crate::level_events::{ArchivedTradeSide, BOOK_TRADE_TYPE};
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::MarketDataPacket;
#[cfg(test)]
use algo_mm_engine::MarketDataUpdate;
use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
};

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;
use super::canonical_market_data_config_path;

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
    BinanceHistoricalSource::new(None)?.load_packets(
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

pub(crate) struct BinanceHistoricalSource {
    markets: Vec<BinanceMarketConfig>,
}

impl BinanceHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = BinanceMarketDataConfigFile::load(market_data_config)?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .map(|market| {
                    let category = market
                        .category
                        .as_deref()
                        .map(BinanceCategory::parse)
                        .transpose()?
                        .unwrap_or(BinanceCategory::Usdm);
                    let symbol = market.symbol.unwrap_or_else(|| "MONUSDT".to_owned());
                    Ok(BinanceMarketConfig {
                        category,
                        symbol: normalize_binance_symbol(&symbol),
                    })
                })
                .collect::<Result<Vec<_>>>()?,
        })
    }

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
        let market = self.market_for_instrument(instrument)?;
        load_level_packets(
            &ARCHIVE,
            &market_data_partition_root(market_data_root, market.category, &market.symbol),
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<BinanceMarketConfig> {
        self.markets
            .iter()
            .find(|market| market.matches_instrument(instrument.as_str()))
            .cloned()
            .ok_or_else(|| anyhow!("no Binance market configured for instrument {instrument}"))
    }
}

#[derive(Default, Deserialize)]
struct BinanceMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<BinanceMarketDataConfigMarket>,
}

impl BinanceMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path =
            path.unwrap_or_else(|| canonical_market_data_config_path("binance-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct BinanceMarketDataConfigMarket {
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BinanceCategory {
    Spot,
    Usdm,
}

impl BinanceCategory {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "usdm" | "usd-m" | "linear" | "perp" | "perps" | "perpetual" | "perpetuals" => {
                Ok(Self::Usdm)
            }
            other => bail!("unsupported Binance category {other}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Usdm => "usdm",
        }
    }

    fn instrument_symbol(self, symbol: &str) -> String {
        match self {
            Self::Spot => symbol.to_string(),
            Self::Usdm => format!("{symbol}P"),
        }
    }
}

#[derive(Clone, Debug)]
struct BinanceMarketConfig {
    category: BinanceCategory,
    symbol: String,
}

impl BinanceMarketConfig {
    fn instrument(&self) -> String {
        format!("BINANCE.{}", self.category.instrument_symbol(&self.symbol))
    }

    fn matches_instrument(&self, instrument: &str) -> bool {
        self.instrument() == instrument
    }
}

fn market_data_partition_root(
    market_data_root: &Path,
    category: BinanceCategory,
    symbol: &str,
) -> PathBuf {
    market_data_root
        .join("binance")
        .join(category.as_str())
        .join("events")
        .join(symbol)
}

fn normalize_binance_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_config_includes_requested_spot_and_perp_markets() {
        let source = BinanceHistoricalSource::new(None).unwrap();
        for instrument in [
            "BINANCE.BTCUSDT",
            "BINANCE.ETHUSDT",
            "BINANCE.SOLUSDT",
            "BINANCE.USDCUSDT",
            "BINANCE.BTCUSDTP",
            "BINANCE.ETHUSDTP",
            "BINANCE.MONUSDTP",
            "BINANCE.SOLUSDTP",
            "BINANCE.HYPEUSDTP",
        ] {
            assert!(
                source
                    .market_for_instrument(&InstrumentId::from(instrument))
                    .is_ok(),
                "{instrument} should be configured"
            );
        }
    }

    #[test]
    fn binance_uses_canonical_perp_symbol_suffix() {
        let source = BinanceHistoricalSource {
            markets: vec![BinanceMarketConfig {
                category: BinanceCategory::Usdm,
                symbol: "MONUSDT".to_string(),
            }],
        };
        let market = source
            .market_for_instrument(&InstrumentId::from("BINANCE.MONUSDTP"))
            .unwrap();
        assert_eq!(market.category, BinanceCategory::Usdm);
        assert_eq!(market.symbol, "MONUSDT");
        for alias in [
            "BINANCE_SPOT.MONUSDT",
            "BINANCE_PERP.MONUSDT",
            "BINANCE_USDM.MONUSDT",
        ] {
            assert!(
                source
                    .market_for_instrument(&InstrumentId::from(alias))
                    .is_err(),
                "{alias} should not be accepted"
            );
        }
    }
}
