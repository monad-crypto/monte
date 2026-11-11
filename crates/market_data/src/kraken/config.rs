//! The Kraken recorder's config: the pairs to record, the book depth to
//! subscribe to, and where to connect and write.

use super::book::Precision;
use crate::recorder_common::{AvroCodecChoice, env_var_any, parse_segment_duration_env};
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::{collections::HashSet, env, fs, path::PathBuf};
use tokio::time::Duration;

const KRAKEN_DATA_DIR_NAME: &str = "kraken";
const DEFAULT_WS_URL: &str = "wss://ws.kraken.com/v2";
/// The deepest book Kraken's v2 book channel serves. USDC/USD rests a few
/// hundred levels, so this is its whole book; BTC/USD and ETH/USD rest at
/// the subscription, so levels fall out of it and the recorder removes them.
const DEFAULT_BOOK_DEPTH: usize = 1000;
const BOOK_DEPTHS: &[usize] = &[10, 25, 100, 500, 1000];

#[derive(Clone)]
pub(super) struct Config {
    pub(super) ws_url: String,
    pub(super) data_dir: PathBuf,
    pub(super) run_seconds: Option<Duration>,
    pub(super) segment_duration: Option<Duration>,
    pub(super) avro_codec: AvroCodecChoice,
    pub(super) book_depth: usize,
    pub(super) markets: Vec<MarketConfig>,
}

impl Config {
    pub(super) fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let config_file = KrakenMarketDataConfigFile::load_from_env()?;
        let ws_url = env_var_any(&["KRAKEN_WS_URL", "WS_URL"])
            .or(config_file.websocket_url.clone())
            .unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let run_seconds = env::var("RUN_SECONDS")
            .or_else(|_| env::var("CAPTURE_SECONDS"))
            .ok()
            .map(|value| {
                let secs: u64 = value.parse().context("invalid RUN_SECONDS")?;
                Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
            })
            .transpose()?;
        let book_depth = env::var("KRAKEN_BOOK_DEPTH")
            .ok()
            .map(|value| value.parse::<usize>().context("invalid KRAKEN_BOOK_DEPTH"))
            .transpose()?
            .or(config_file.book_depth)
            .unwrap_or(DEFAULT_BOOK_DEPTH);
        if !BOOK_DEPTHS.contains(&book_depth) {
            bail!("Kraken book depth {book_depth} is not one of {BOOK_DEPTHS:?}");
        }
        let markets = parse_markets(config_file)?;
        if markets.is_empty() {
            bail!("Kraken config must contain at least one market");
        }
        Ok(Self {
            ws_url,
            data_dir: market_data_root.join(KRAKEN_DATA_DIR_NAME),
            run_seconds,
            segment_duration: parse_segment_duration_env()?,
            avro_codec: AvroCodecChoice::from_env()?,
            book_depth,
            markets,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct MarketConfig {
    /// Kraken's websocket v2 symbol, `USDC/USD`.
    pub(super) pair: String,
    /// The symbol in the instrument id, `USDCUSD`.
    pub(super) symbol: String,
    /// The decimals Kraken quotes price and quantity to, which its book
    /// checksum is computed at: the instrument channel's `price_precision`
    /// and `qty_precision`.
    pub(super) precision: Precision,
}

impl MarketConfig {
    pub(super) fn instrument(&self) -> String {
        format!("KRAKEN.{}", self.symbol)
    }

    /// The archive directory for the pair: its symbol with `-` for `/`,
    /// `USDC-USD`.
    pub(super) fn market_dir(&self) -> String {
        market_dir(&self.pair)
    }
}

pub(crate) fn market_dir(pair: &str) -> String {
    pair.trim().to_ascii_uppercase().replace('/', "-")
}

#[derive(Clone, Deserialize)]
pub(super) struct KrakenMarketDataConfigFile {
    #[serde(default)]
    websocket_url: Option<String>,
    #[serde(default)]
    book_depth: Option<usize>,
    #[serde(default)]
    markets: Vec<KrakenMarketDataConfigMarket>,
}

impl KrakenMarketDataConfigFile {
    fn load_from_env() -> Result<Self> {
        let Some(path) =
            env_var_any(&["KRAKEN_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"]).map(PathBuf::from)
        else {
            return Ok(Self {
                websocket_url: None,
                book_depth: None,
                markets: default_markets(),
            });
        };
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
    }
}

#[derive(Clone, Deserialize)]
struct KrakenMarketDataConfigMarket {
    pair: String,
    #[serde(default)]
    symbol: Option<String>,
    price_precision: u32,
    qty_precision: u32,
}

/// What a run with no config file records: the checked-in config's pairs.
fn default_markets() -> Vec<KrakenMarketDataConfigMarket> {
    let market = |pair: &str, symbol: &str, price_precision| KrakenMarketDataConfigMarket {
        pair: pair.to_string(),
        symbol: Some(symbol.to_string()),
        price_precision,
        qty_precision: 8,
    };
    vec![
        market("USDC/USD", "USDCUSD", 4),
        market("BTC/USD", "BTCUSD", 1),
        market("ETH/USD", "ETHUSD", 2),
    ]
}

fn parse_markets(config: KrakenMarketDataConfigFile) -> Result<Vec<MarketConfig>> {
    let mut seen = HashSet::new();
    config
        .markets
        .into_iter()
        .map(|market| {
            let pair = market.pair.trim().to_ascii_uppercase();
            if !pair.contains('/') {
                bail!("Kraken pair {pair} must be a websocket v2 symbol such as USDC/USD");
            }
            let symbol = normalize_symbol(market.symbol.as_deref().unwrap_or(&pair));
            if !seen.insert(symbol.clone()) {
                bail!("Kraken config lists {symbol} twice");
            }
            Ok(MarketConfig {
                pair,
                symbol,
                precision: Precision::new(market.price_precision, market.qty_precision)?,
            })
        })
        .collect()
}

pub(crate) fn normalize_symbol(value: &str) -> String {
    value
        .trim()
        .to_ascii_uppercase()
        .replace(['/', '-', '_'], "")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reloading_config_does_not_reclaim_the_archive() {
        crate::test_env::assert_reload_keeps_the_archive(
            "kraken",
            &["KRAKEN_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
            || Config::from_env().map(|config| config.data_dir),
        );
    }

    /// Kraken's websocket v2 spells Bitcoin `BTC`, which the symbol and the
    /// archive directory follow; its REST `AssetPairs` still says `XBT`.
    #[test]
    fn the_checked_in_config_records_the_three_spot_pairs() {
        let raw = include_str!("../../config/kraken-market-data.json");
        let markets = parse_markets(serde_json::from_str(raw).unwrap()).unwrap();
        let market = |pair: &str, symbol: &str, price| MarketConfig {
            pair: pair.to_string(),
            symbol: symbol.to_string(),
            precision: Precision::new(price, 8).unwrap(),
        };
        assert_eq!(
            markets,
            vec![
                market("USDC/USD", "USDCUSD", 4),
                market("BTC/USD", "BTCUSD", 1),
                market("ETH/USD", "ETHUSD", 2),
            ]
        );
        let described = markets
            .iter()
            .map(|market| (market.instrument(), market.market_dir()))
            .collect::<Vec<_>>();
        assert_eq!(
            described,
            vec![
                ("KRAKEN.USDCUSD".to_string(), "USDC-USD".to_string()),
                ("KRAKEN.BTCUSD".to_string(), "BTC-USD".to_string()),
                ("KRAKEN.ETHUSD".to_string(), "ETH-USD".to_string()),
            ]
        );
    }

    /// A run with no config file records the same pairs.
    #[test]
    fn the_default_markets_match_the_checked_in_config() {
        let raw = include_str!("../../config/kraken-market-data.json");
        let checked_in = parse_markets(serde_json::from_str(raw).unwrap()).unwrap();
        let defaults = parse_markets(KrakenMarketDataConfigFile {
            websocket_url: None,
            book_depth: None,
            markets: default_markets(),
        })
        .unwrap();
        assert_eq!(defaults, checked_in);
    }
}
