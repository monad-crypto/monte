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
    // It snapshots only on subscribe.
    seeds_from_snapshot: false,
};

pub(crate) struct OkxHistoricalSource {
    markets: Vec<OkxMarketConfig>,
}

impl OkxHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = OkxMarketDataConfigFile::load(market_data_config)?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .map(|market| {
                    let category = market
                        .category
                        .as_deref()
                        .map(OkxCategory::parse)
                        .transpose()?
                        .unwrap_or(OkxCategory::Swap);
                    let inst_id = market.inst_id;
                    let symbol = market
                        .symbol
                        .or_else(|| inst_id.as_deref().map(normalize_okx_symbol))
                        .unwrap_or_else(|| "MONUSDT".to_owned());
                    let inst_id = inst_id.unwrap_or_else(|| category.inst_id_from_symbol(&symbol));
                    Ok(OkxMarketConfig {
                        category,
                        inst_id: normalize_okx_inst_id(&inst_id),
                        symbol: normalize_okx_symbol(&symbol),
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
            &market_data_partition_root(market_data_root, market.category, &market.inst_id),
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<OkxMarketConfig> {
        self.markets
            .iter()
            .find(|market| market.matches_instrument(instrument.as_str()))
            .cloned()
            .ok_or_else(|| anyhow!("no OKX market configured for instrument {instrument}"))
    }
}

#[derive(Default, Deserialize)]
struct OkxMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<OkxMarketDataConfigMarket>,
}

impl OkxMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path =
            path.unwrap_or_else(|| canonical_market_data_config_path("okx-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct OkxMarketDataConfigMarket {
    #[serde(default)]
    category: Option<String>,
    #[serde(default, alias = "instId")]
    inst_id: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OkxCategory {
    Spot,
    Swap,
}

impl OkxCategory {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "swap" | "linear" | "perp" | "perps" | "perpetual" | "perpetuals" => Ok(Self::Swap),
            other => bail!("unsupported OKX category {other}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Swap => "swap",
        }
    }

    fn instrument_symbol(self, symbol: &str) -> String {
        match self {
            Self::Spot => symbol.to_string(),
            Self::Swap => format!("{symbol}P"),
        }
    }

    fn inst_id_from_symbol(self, symbol: &str) -> String {
        let normalized = normalize_okx_symbol(symbol);
        let inst_id = if normalized.ends_with("USDT") {
            format!("{}-USDT", normalized.trim_end_matches("USDT"))
        } else if normalized.ends_with("USD") {
            format!("{}-USD", normalized.trim_end_matches("USD"))
        } else {
            normalized
        };
        match self {
            Self::Spot => inst_id,
            Self::Swap => format!("{inst_id}-SWAP"),
        }
    }
}

#[derive(Clone, Debug)]
struct OkxMarketConfig {
    category: OkxCategory,
    inst_id: String,
    symbol: String,
}

impl OkxMarketConfig {
    fn instrument(&self) -> String {
        format!("OKX.{}", self.category.instrument_symbol(&self.symbol))
    }

    fn matches_instrument(&self, instrument: &str) -> bool {
        self.instrument() == instrument
    }
}

fn market_data_partition_root(
    market_data_root: &Path,
    category: OkxCategory,
    inst_id: &str,
) -> PathBuf {
    market_data_root
        .join("okx")
        .join(category.as_str())
        .join("events")
        .join(inst_id)
}

fn normalize_okx_inst_id(value: &str) -> String {
    value.trim().replace('_', "-").to_ascii_uppercase()
}

fn normalize_okx_symbol(value: &str) -> String {
    value
        .trim()
        .to_ascii_uppercase()
        .trim_end_matches("-SWAP")
        .replace(['/', '-', '_'], "")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_config_includes_requested_spot_and_perp_markets() {
        let source = OkxHistoricalSource::new(None).unwrap();
        for instrument in [
            "OKX.MONUSDT",
            "OKX.BTCUSDT",
            "OKX.ETHUSDT",
            "OKX.SOLUSDT",
            "OKX.HYPEUSDT",
            "OKX.MONUSDTP",
            "OKX.BTCUSDTP",
            "OKX.ETHUSDTP",
            "OKX.SOLUSDTP",
            "OKX.HYPEUSDTP",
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
    fn okx_uses_canonical_perp_symbol_suffix() {
        let source = OkxHistoricalSource {
            markets: vec![OkxMarketConfig {
                category: OkxCategory::Swap,
                inst_id: "MON-USDT-SWAP".to_string(),
                symbol: "MONUSDT".to_string(),
            }],
        };
        let market = source
            .market_for_instrument(&InstrumentId::from("OKX.MONUSDTP"))
            .unwrap();
        assert_eq!(market.category, OkxCategory::Swap);
        assert_eq!(market.inst_id, "MON-USDT-SWAP");
        for alias in ["OKX_SPOT.MONUSDT", "OKX_PERP.MONUSDT", "OKX_SWAP.MONUSDT"] {
            assert!(
                source
                    .market_for_instrument(&InstrumentId::from(alias))
                    .is_err(),
                "{alias} should not be accepted"
            );
        }
    }
}
