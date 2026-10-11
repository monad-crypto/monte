//! Crystal singleton-contract market data, normalized order-by-order.
//!
//! Per-order events are decoded from the on-chain `OrdersUpdated` and `Fill`
//! logs (each carries the maker order id); the aggregate `Trade` log is dropped
//! in favor of per-`Fill` trades. Replay seeds from periodic per-order snapshots
//! reconstructed by walking the contract's FIFO order queues. Only CLOB orders
//! are event tracked, so any AMM depth is not represented.
mod archive;
mod capture;
mod checkpoint;
mod decode;
mod event_book;
mod event_seed;
mod normalize;
mod order_events;
pub(crate) mod replay;
mod seed;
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
        let raw = std::fs::read(path)
            .with_context(|| format!("failed to read Crystal config {}", path.display()))?;
        let config: Self = serde_json::from_slice(&raw)?;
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

#[cfg(test)]
mod tests;
