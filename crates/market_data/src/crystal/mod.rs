//! Experimental Crystal singleton-contract market data.
//!
//! Snapshots are resting CLOB liquidity at block end. Trades are aggregate
//! taker transfers (including fees), not individual executions.
mod archive;
mod capture;
mod decode;
mod event_book;
mod event_history;
mod event_seed;
mod history;
#[allow(dead_code)] // consumed by the forthcoming order-by-order replay reader
mod normalize;
mod order_events;
pub(crate) mod replay;
mod rpc_capture;
#[allow(dead_code)] // consumed by the forthcoming order-by-order capture/replay
mod seed;
#[allow(dead_code)] // consumed by the forthcoming order-by-order capture/replay
mod store;

pub use archive::run_from_env;
pub use decode::{decode_snapshot, decode_trade, snapshot_call};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CrystalMarket {
    pub symbol: String,
    pub address: String,
    pub base_decimals: u8,
    pub quote_decimals: u8,
    /// Decimal integer, as returned by getMarket.
    pub scale_factor: String,
    /// Tick traversal distance. Must not exceed the current bid tick index.
    pub distance: u64,
    pub max_levels: u64,
}

impl CrystalMarket {
    pub fn instrument(&self) -> String {
        format!("CRYSTAL.{}", self.symbol)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.symbol.is_empty()
                && self
                    .symbol
                    .bytes()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit()),
            "Crystal symbol must contain uppercase letters or digits"
        );
        validate_address(&self.address)?;
        ensure!(
            self.base_decimals <= 38 && self.quote_decimals <= 38,
            "Crystal decimals exceed 38"
        );
        ensure!(
            self.scale_factor
                .parse::<u128>()
                .context("invalid Crystal scale_factor")?
                > 0,
            "Crystal scale_factor must be positive"
        );
        ensure!(
            self.distance > 0 && self.max_levels > 0,
            "Crystal distance and max_levels must be positive"
        );
        Ok(())
    }

    pub(crate) fn price(&self, raw: u128) -> f64 {
        raw as f64 * 10_f64.powi(self.base_decimals as i32 - self.quote_decimals as i32)
            / self.scale_factor.parse::<u128>().expect("validated scale") as f64
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CrystalConfig {
    pub router_address: String,
    pub markets: Vec<CrystalMarket>,
}

impl CrystalConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let config: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        validate_address(&self.router_address)?;
        ensure!(!self.markets.is_empty(), "no Crystal markets configured");
        let mut symbols = std::collections::HashSet::new();
        let mut addresses = std::collections::HashSet::new();
        for market in &self.markets {
            market.validate()?;
            ensure!(symbols.insert(&market.symbol), "duplicate Crystal symbol");
            ensure!(
                addresses.insert(market.address.to_ascii_lowercase()),
                "duplicate Crystal market address"
            );
        }
        Ok(())
    }
}

fn validate_address(address: &str) -> Result<()> {
    let bytes = hex::decode(
        address
            .strip_prefix("0x")
            .context("address needs 0x prefix")?,
    )?;
    ensure!(
        bytes.len() == 20 && bytes.iter().any(|b| *b != 0),
        "expected nonzero 20-byte Crystal address"
    );
    Ok(())
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct BlockRecord {
    pub timestamp_ns: i64,
    pub block_number: u64,
    pub block_hash: String,
    pub router_address: String,
    pub market: CrystalMarket,
    pub snapshot: String,
    pub trades: Vec<serde_json::Value>,
}

#[cfg(test)]
mod tests;
