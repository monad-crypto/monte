//! The Bybit recorder's config: the markets to record, resolved from the
//! recorded instruments file, the book depths to merge, and where to connect
//! and write.

use super::merged_book::BYBIT_DEPTHS;
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{AvroCodecChoice, env_var_any, parse_segment_duration_env};
use algo_mm_venues::bybit;
use anyhow::{Context, Result, anyhow, bail, ensure};
use std::{env, path::PathBuf};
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
    /// The recorder's settings, with the definition of every market its
    /// recorded instruments file lists, looked up on `instruments-info`. The
    /// config watcher re-runs this whenever that file changes.
    pub(super) async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let category = env_var_any(&["BYBIT_CATEGORY"])
            .map(|value| BybitCategory::parse(&value))
            .transpose()?;
        let recorded = recorded_markets(category)?;
        let ws_url = env_var_any(&["BYBIT_WS_URL", "WS_URL"]);
        let spot_ws_url = env_var_any(&["BYBIT_SPOT_WS_URL"])
            .or_else(|| ws_url.clone())
            .unwrap_or_else(|| DEFAULT_SPOT_WS_URL.to_string());
        let linear_ws_url = env_var_any(&["BYBIT_LINEAR_WS_URL", "BYBIT_PERP_WS_URL"])
            .or(ws_url)
            .unwrap_or_else(|| DEFAULT_LINEAR_WS_URL.to_string());
        let rest_url =
            env_var_any(&["BYBIT_REST_URL"]).unwrap_or_else(|| bybit::DEFAULT_REST_URL.to_string());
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
        let orderbook_depths =
            orderbook_depths(env::var("BYBIT_ORDERBOOK_DEPTHS").ok().as_deref())?;
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .context("failed to build the Bybit REST client")?;
        let markets = bybit::fetch_definitions(&http, &rest_url, &recorded)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded Bybit markets")?
            .into_iter()
            .map(MarketConfig::new)
            .collect::<Result<Vec<_>>>()?;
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

/// The entries of the recorded instruments file: category and symbol, each
/// market once, all of `category` when this process records only one.
fn recorded_markets(category: Option<BybitCategory>) -> Result<Vec<bybit::MarketId>> {
    let mut markets: Vec<bybit::MarketId> = Vec::new();
    for market in load_recorded::<bybit::MarketId>()? {
        ensure!(
            !markets.contains(&market),
            "Bybit {} {} is listed twice",
            market.category.as_str(),
            market.symbol
        );
        let kind = BybitCategory::of(market.category);
        if let Some(category) = category {
            ensure!(
                kind == category,
                "BYBIT_CATEGORY={} records no {} market {}; list it in the {} unit's \
                 recorded instruments",
                category.as_str(),
                market.category.as_str(),
                market.symbol,
                market.category.as_str()
            );
        }
        markets.push(market);
    }
    Ok(markets)
}

#[derive(Clone)]
pub(super) struct MarketConfig {
    pub(super) category: BybitCategory,
    pub(super) symbol: String,
    /// The part of the instrument ID after the dot: `BTCUSDTP`.
    pub(super) instrument_symbol: String,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    pub(super) definition_json: String,
}

impl MarketConfig {
    fn new(definition: bybit::MarketDefinition) -> Result<Self> {
        Ok(Self {
            category: BybitCategory::of(definition.category),
            symbol: definition.symbol.clone(),
            instrument_symbol: definition.instrument_symbol().to_owned(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode a Bybit market definition")?,
        })
    }
}

/// The depths to merge: `BYBIT_ORDERBOOK_DEPTHS` (comma-separated), else
/// every depth Bybit serves.
fn orderbook_depths(env_value: Option<&str>) -> Result<Vec<u16>> {
    let mut depths = match env_value {
        Some(value) => value
            .split(',')
            .map(|depth| {
                depth
                    .trim()
                    .parse::<u16>()
                    .with_context(|| format!("invalid BYBIT_ORDERBOOK_DEPTHS {value}"))
            })
            .collect::<Result<Vec<_>>>()?,
        None => BYBIT_DEPTHS.to_vec(),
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

    fn of(category: bybit::Category) -> Self {
        match category {
            bybit::Category::Spot => Self::Spot,
            bybit::Category::Linear => Self::Linear,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_depth_bybit_serves_is_merged_by_default() {
        assert_eq!(orderbook_depths(None).unwrap(), vec![1, 50, 200, 1000]);
        assert_eq!(
            orderbook_depths(Some("1000, 1,50,1")).unwrap(),
            vec![1, 50, 1000]
        );
        assert!(orderbook_depths(Some("500")).is_err());
        assert!(orderbook_depths(Some("")).is_err());
    }
}
