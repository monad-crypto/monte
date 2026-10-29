use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use crate::level_events::ArchivedTradeSide;
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::MarketDataPacket;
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
    BybitHistoricalSource::new(None)?.load_packets(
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

pub(crate) struct BybitHistoricalSource {
    markets: Vec<BybitMarketConfig>,
}

impl BybitHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = BybitMarketDataConfigFile::load(market_data_config)?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .map(|market| {
                    let category = market
                        .category
                        .as_deref()
                        .map(BybitCategory::parse)
                        .transpose()?
                        .unwrap_or(BybitCategory::Linear);
                    let symbol = market.symbol.unwrap_or_else(|| "MONUSDT".to_owned());
                    Ok(BybitMarketConfig {
                        category,
                        symbol: normalize_bybit_symbol(&symbol),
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

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<BybitMarketConfig> {
        self.markets
            .iter()
            .find(|market| market.matches_instrument(instrument.as_str()))
            .cloned()
            .ok_or_else(|| anyhow!("no Bybit market configured for instrument {instrument}"))
    }
}

#[derive(Default, Deserialize)]
struct BybitMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<BybitMarketDataConfigMarket>,
}

impl BybitMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path =
            path.unwrap_or_else(|| canonical_market_data_config_path("bybit-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct BybitMarketDataConfigMarket {
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BybitCategory {
    Spot,
    Linear,
}

impl BybitCategory {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "linear" | "perp" | "perps" | "perpetual" | "perpetuals" => Ok(Self::Linear),
            other => bail!("unsupported Bybit category {other}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Linear => "linear",
        }
    }

    fn instrument_symbol(self, symbol: &str) -> String {
        match self {
            Self::Spot => symbol.to_string(),
            Self::Linear => format!("{symbol}P"),
        }
    }
}

#[derive(Clone, Debug)]
struct BybitMarketConfig {
    category: BybitCategory,
    symbol: String,
}

impl BybitMarketConfig {
    fn instrument(&self) -> String {
        format!("BYBIT.{}", self.category.instrument_symbol(&self.symbol))
    }

    fn matches_instrument(&self, instrument: &str) -> bool {
        self.instrument() == instrument
    }
}

fn market_data_partition_root(
    market_data_root: &Path,
    category: BybitCategory,
    symbol: &str,
) -> PathBuf {
    market_data_root
        .join("bybit")
        .join(category.as_str())
        .join("events")
        .join(symbol)
}

fn normalize_bybit_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_config_includes_requested_spot_and_perp_markets() {
        let source = BybitHistoricalSource::new(None).unwrap();
        for instrument in [
            "BYBIT.MONUSDT",
            "BYBIT.BTCUSDT",
            "BYBIT.ETHUSDT",
            "BYBIT.SOLUSDT",
            "BYBIT.HYPEUSDT",
            "BYBIT.MONUSDTP",
            "BYBIT.BTCUSDTP",
            "BYBIT.ETHUSDTP",
            "BYBIT.SOLUSDTP",
            "BYBIT.HYPEUSDTP",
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
    fn bybit_uses_canonical_perp_symbol_suffix() {
        let source = BybitHistoricalSource {
            markets: vec![BybitMarketConfig {
                category: BybitCategory::Linear,
                symbol: "MONUSDT".to_string(),
            }],
        };
        let market = source
            .market_for_instrument(&InstrumentId::from("BYBIT.MONUSDTP"))
            .unwrap();
        assert_eq!(market.category, BybitCategory::Linear);
        assert_eq!(market.symbol, "MONUSDT");
        for alias in [
            "BYBIT_SPOT.MONUSDT",
            "BYBIT_PERP.MONUSDT",
            "BYBIT_LINEAR.MONUSDT",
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
