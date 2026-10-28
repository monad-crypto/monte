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
    // Lighter archives a `tradeType` of its own, which says nothing about
    // whether the trade printed on the book. All of its trades did.
    book_trade_type: None,
    // It snapshots only on subscribe.
    seeds_from_snapshot: false,
};

pub(crate) struct LighterHistoricalSource {
    markets: Vec<LighterMarketConfig>,
}

impl LighterHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = LighterMarketDataConfigFile::load(market_data_config)?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .map(|market| {
                    let market_type = market
                        .market_type
                        .as_deref()
                        .map(LighterMarketType::parse)
                        .transpose()?
                        .unwrap_or(LighterMarketType::Perp);
                    let symbol = market.symbol.unwrap_or_else(|| "MON".to_owned());
                    let market_index = market
                        .market_index
                        .ok_or_else(|| anyhow!("Lighter market {symbol} missing market_index"))?;
                    Ok(LighterMarketConfig {
                        market_type,
                        symbol: normalize_lighter_symbol(&symbol),
                        _market_index: market_index,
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
            &market_data_partition_root(market_data_root, market.market_type, &market.symbol),
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<LighterMarketConfig> {
        self.markets
            .iter()
            .find(|market| market.matches_instrument(instrument.as_str()))
            .cloned()
            .ok_or_else(|| anyhow!("no Lighter market configured for instrument {instrument}"))
    }
}

#[derive(Default, Deserialize)]
struct LighterMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<LighterMarketDataConfigMarket>,
}

impl LighterMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path =
            path.unwrap_or_else(|| canonical_market_data_config_path("lighter-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct LighterMarketDataConfigMarket {
    #[serde(default)]
    market_type: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
    #[serde(default)]
    market_index: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LighterMarketType {
    Perp,
    Spot,
}

impl LighterMarketType {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "perp" | "perps" | "perpetual" | "perpetuals" => Ok(Self::Perp),
            "spot" => Ok(Self::Spot),
            other => bail!("unsupported Lighter market_type {other}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Perp => "perp",
            Self::Spot => "spot",
        }
    }

    fn instrument_symbol(self, symbol: &str) -> String {
        match self {
            Self::Perp => format!("{symbol}USDCP"),
            Self::Spot => symbol.to_string(),
        }
    }
}

#[derive(Clone, Debug)]
struct LighterMarketConfig {
    market_type: LighterMarketType,
    symbol: String,
    _market_index: i64,
}

impl LighterMarketConfig {
    fn instrument(&self) -> String {
        format!(
            "LIGHTER.{}",
            self.market_type.instrument_symbol(&self.symbol)
        )
    }

    fn matches_instrument(&self, instrument: &str) -> bool {
        self.instrument() == instrument
    }
}

fn market_data_partition_root(
    market_data_root: &Path,
    market_type: LighterMarketType,
    symbol: &str,
) -> PathBuf {
    market_data_root
        .join("lighter")
        .join(market_type.as_str())
        .join("events")
        .join(symbol)
}

fn normalize_lighter_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_config_includes_requested_perp_markets() {
        let source = LighterHistoricalSource::new(None).unwrap();
        for instrument in [
            "LIGHTER.MONUSDCP",
            "LIGHTER.BTCUSDCP",
            "LIGHTER.ETHUSDCP",
            "LIGHTER.SOLUSDCP",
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
    fn lighter_uses_canonical_perp_symbol_suffix() {
        let source = LighterHistoricalSource {
            markets: vec![LighterMarketConfig {
                market_type: LighterMarketType::Perp,
                symbol: "MON".to_string(),
                _market_index: 91,
            }],
        };
        let market = source
            .market_for_instrument(&InstrumentId::from("LIGHTER.MONUSDCP"))
            .unwrap();
        assert_eq!(market.market_type, LighterMarketType::Perp);
        assert_eq!(market.symbol, "MON");
        assert_eq!(market._market_index, 91);
        assert!(
            source
                .market_for_instrument(&InstrumentId::from("LIGHTER.MON"))
                .is_err()
        );
    }
}
