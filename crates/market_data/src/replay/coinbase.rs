use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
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
use super::canonical_market_data_config_path;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: crate::coinbase::TRADE_SIDE,
    // The venue's trades all printed on the book.
    book_trade_type: None,
    // It snapshots only on subscribe.
    seeds_from_snapshot: false,
};

pub(crate) struct CoinbaseHistoricalSource {
    markets: Vec<CoinbaseMarketConfig>,
}

impl CoinbaseHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = CoinbaseMarketDataConfigFile::load(market_data_config)?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .filter_map(|market| {
                    let product_id = market.product_id.clone().or_else(|| {
                        market
                            .symbol
                            .as_deref()
                            .map(coinbase_product_id_from_symbol)
                    })?;
                    let symbol = market
                        .symbol
                        .unwrap_or_else(|| normalize_coinbase_symbol(&product_id));
                    Some(CoinbaseMarketConfig {
                        product_id: normalize_coinbase_product_id(&product_id),
                        symbol: normalize_coinbase_symbol(&symbol),
                    })
                })
                .collect(),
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
            &market_data_partition_root(market_data_root, &market.product_id),
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<CoinbaseMarketConfig> {
        self.markets
            .iter()
            .find(|market| market.instrument() == instrument.as_str())
            .cloned()
            .ok_or_else(|| anyhow!("no Coinbase market configured for instrument {instrument}"))
    }
}

#[derive(Default, Deserialize)]
struct CoinbaseMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<CoinbaseMarketDataConfigMarket>,
}

impl CoinbaseMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path =
            path.unwrap_or_else(|| canonical_market_data_config_path("coinbase-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct CoinbaseMarketDataConfigMarket {
    #[serde(default, alias = "productId")]
    product_id: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone, Debug)]
struct CoinbaseMarketConfig {
    product_id: String,
    symbol: String,
}

impl CoinbaseMarketConfig {
    fn instrument(&self) -> String {
        format!("COINBASE.{}", self.symbol)
    }
}

fn market_data_partition_root(market_data_root: &Path, product_id: &str) -> PathBuf {
    market_data_root
        .join("coinbase")
        .join("events")
        .join(product_id)
}

fn normalize_coinbase_product_id(value: &str) -> String {
    value.trim().replace('/', "-").to_ascii_uppercase()
}

fn normalize_coinbase_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

fn coinbase_product_id_from_symbol(value: &str) -> String {
    let normalized = value.trim().replace('/', "-").to_ascii_uppercase();
    if normalized.contains('-') {
        return normalized;
    }

    for quote in ["USDC", "USDT", "USD", "BTC", "ETH", "EUR", "GBP"] {
        if let Some(base) = normalized.strip_suffix(quote) {
            if !base.is_empty() {
                return format!("{base}-{quote}");
            }
        }
    }
    normalized
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_config_includes_requested_spot_markets() {
        let source = CoinbaseHistoricalSource::new(None).unwrap();
        for instrument in [
            "COINBASE.MONUSD",
            "COINBASE.BTCUSD",
            "COINBASE.ETHUSD",
            "COINBASE.SOLUSD",
            "COINBASE.HYPEUSD",
            "COINBASE.USDTUSD",
        ] {
            assert!(
                source
                    .market_for_instrument(&InstrumentId::from(instrument))
                    .is_ok(),
                "{instrument} should be configured"
            );
        }
    }
}
