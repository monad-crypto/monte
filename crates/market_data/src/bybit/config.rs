//! The Bybit recorder's config: the markets to record, the book depths to
//! merge, and where to connect and write.

use super::merged_book::BYBIT_DEPTHS;
use super::normalize_symbol;
use crate::recorder_common::{AvroCodecChoice, env_var_any, parse_segment_duration_env};
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::{env, fs, path::PathBuf};
use tokio::time::Duration;

const BYBIT_DATA_DIR_NAME: &str = "bybit";
const DEFAULT_SPOT_WS_URL: &str = "wss://stream.bybit.com/v5/public/spot";
const DEFAULT_LINEAR_WS_URL: &str = "wss://stream.bybit.com/v5/public/linear";

#[derive(Clone)]
pub(super) struct Config {
    pub(super) spot_ws_url: String,
    pub(super) linear_ws_url: String,
    pub(super) data_dir: PathBuf,
    pub(super) run_seconds: Option<Duration>,
    pub(super) segment_duration: Option<Duration>,
    pub(super) initial_lookback: Duration,
    pub(super) avro_codec: AvroCodecChoice,
    /// The book depths merged, ascending.
    pub(super) orderbook_depths: Vec<u16>,
    /// The one category this process records (`BYBIT_CATEGORY`), or every
    /// category when unset. Production runs one process per category, so a
    /// connection lost in one cannot hide behind the other keeping the process
    /// alive.
    pub(super) category: Option<BybitCategory>,
    pub(super) markets: Vec<MarketConfig>,
}

impl Config {
    pub(super) fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let config_file = BybitMarketDataConfigFile::load_from_env()?;
        let ws_url = env_var_any(&["BYBIT_WS_URL", "WS_URL"]).or(config_file.websocket_url.clone());
        let spot_ws_url = env_var_any(&["BYBIT_SPOT_WS_URL"])
            .or(config_file.spot_websocket_url.clone())
            .or_else(|| ws_url.clone())
            .unwrap_or_else(|| DEFAULT_SPOT_WS_URL.to_string());
        let linear_ws_url = env_var_any(&["BYBIT_LINEAR_WS_URL", "BYBIT_PERP_WS_URL"])
            .or(config_file.linear_websocket_url.clone())
            .or(ws_url)
            .unwrap_or_else(|| DEFAULT_LINEAR_WS_URL.to_string());
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let data_dir = market_data_root.join(BYBIT_DATA_DIR_NAME);
        let run_seconds = env::var("RUN_SECONDS")
            .or_else(|_| env::var("CAPTURE_SECONDS"))
            .ok()
            .map(|value| {
                let secs: u64 = value.parse().context("invalid RUN_SECONDS")?;
                Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
            })
            .transpose()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = env::var("INITIAL_LOOKBACK_SECONDS")
            .ok()
            .map(|value| {
                let secs: u64 = value.parse().context("invalid INITIAL_LOOKBACK_SECONDS")?;
                Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
            })
            .transpose()?
            .unwrap_or_else(|| Duration::from_secs(5));
        let orderbook_depths = orderbook_depths(
            env::var("BYBIT_ORDERBOOK_DEPTHS").ok().as_deref(),
            config_file.orderbook_depths.as_deref(),
        )?;
        let category = env_var_any(&["BYBIT_CATEGORY"])
            .map(|value| BybitCategory::parse(&value))
            .transpose()?;
        let markets = parse_markets(config_file)?
            .into_iter()
            .filter(|market| category.is_none_or(|category| market.category == category))
            .collect::<Vec<_>>();
        if markets.is_empty() {
            match category {
                Some(category) => bail!(
                    "Bybit config must contain at least one {} market",
                    category.as_str()
                ),
                None => bail!("Bybit config must contain at least one market"),
            }
        }
        Ok(Self {
            spot_ws_url,
            linear_ws_url,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            orderbook_depths,
            category,
            markets,
        })
    }

    pub(super) fn ws_url_for(&self, category: BybitCategory) -> String {
        match category {
            BybitCategory::Spot => self.spot_ws_url.clone(),
            BybitCategory::Linear => self.linear_ws_url.clone(),
        }
    }
}

#[derive(Clone, Deserialize)]
struct BybitMarketDataConfigFile {
    #[serde(default)]
    websocket_url: Option<String>,
    #[serde(default)]
    spot_websocket_url: Option<String>,
    #[serde(default)]
    linear_websocket_url: Option<String>,
    #[serde(default)]
    orderbook_depths: Option<Vec<u16>>,
    #[serde(default)]
    markets: Vec<BybitMarketDataConfigMarket>,
}

impl BybitMarketDataConfigFile {
    fn load_from_env() -> Result<Self> {
        let Some(path) =
            env_var_any(&["BYBIT_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"]).map(PathBuf::from)
        else {
            return Ok(Self {
                websocket_url: None,
                spot_websocket_url: None,
                linear_websocket_url: None,
                orderbook_depths: None,
                markets: default_markets(),
            });
        };
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
    }
}

#[derive(Clone, Deserialize)]
struct BybitMarketDataConfigMarket {
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone)]
pub(super) struct MarketConfig {
    pub(super) category: BybitCategory,
    pub(super) symbol: String,
}

/// The depths to merge: `BYBIT_ORDERBOOK_DEPTHS` (comma-separated), else the
/// config file's `orderbook_depths`, else every depth Bybit serves.
fn orderbook_depths(env_value: Option<&str>, config_value: Option<&[u16]>) -> Result<Vec<u16>> {
    let mut depths = match (env_value, config_value) {
        (Some(value), _) => value
            .split(',')
            .map(|depth| {
                depth
                    .trim()
                    .parse::<u16>()
                    .with_context(|| format!("invalid BYBIT_ORDERBOOK_DEPTHS {value}"))
            })
            .collect::<Result<Vec<_>>>()?,
        (None, Some(depths)) => depths.to_vec(),
        (None, None) => BYBIT_DEPTHS.to_vec(),
    };
    depths.sort_unstable();
    depths.dedup();
    if depths.is_empty() {
        bail!("Bybit orderbook depths must name at least one depth");
    }
    if let Some(depth) = depths.iter().find(|depth| !BYBIT_DEPTHS.contains(depth)) {
        bail!("Bybit serves no orderbook depth {depth}; it serves {BYBIT_DEPTHS:?}");
    }
    Ok(depths)
}

fn parse_markets(config: BybitMarketDataConfigFile) -> Result<Vec<MarketConfig>> {
    config
        .markets
        .into_iter()
        .map(|market| {
            let category = market
                .category
                .as_deref()
                .map(BybitCategory::parse)
                .transpose()?
                .unwrap_or(BybitCategory::Linear);
            let symbol = market.symbol.unwrap_or_else(|| "MONUSDT".to_string());
            Ok(MarketConfig {
                category,
                symbol: normalize_symbol(&symbol),
            })
        })
        .collect()
}

fn default_markets() -> Vec<BybitMarketDataConfigMarket> {
    vec![
        BybitMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("MONUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("BTCUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("ETHUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("SOLUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("spot".to_string()),
            symbol: Some("HYPEUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("linear".to_string()),
            symbol: Some("MONUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("linear".to_string()),
            symbol: Some("BTCUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("linear".to_string()),
            symbol: Some("ETHUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("linear".to_string()),
            symbol: Some("SOLUSDT".to_string()),
        },
        BybitMarketDataConfigMarket {
            category: Some("linear".to_string()),
            symbol: Some("HYPEUSDT".to_string()),
        },
    ]
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum BybitCategory {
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

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Linear => "linear",
        }
    }

    pub(super) fn instrument_symbol(self, symbol: &str) -> String {
        match self {
            Self::Spot => symbol.to_string(),
            Self::Linear => format!("{symbol}P"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reloading_config_does_not_reclaim_the_archive() {
        crate::test_env::assert_reload_keeps_the_archive(
            "bybit",
            &["BYBIT_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
            || Config::from_env().map(|config| config.data_dir),
        );
    }

    #[test]
    fn every_depth_bybit_serves_is_merged_by_default() {
        assert_eq!(
            orderbook_depths(None, None).unwrap(),
            vec![1, 50, 200, 1000]
        );
        assert_eq!(
            orderbook_depths(Some("1000, 1,50,1"), Some(&[200])).unwrap(),
            vec![1, 50, 1000]
        );
        assert_eq!(orderbook_depths(None, Some(&[50])).unwrap(), vec![50]);
        assert!(orderbook_depths(Some("500"), None).is_err());
        assert!(orderbook_depths(None, Some(&[])).is_err());
    }
}
