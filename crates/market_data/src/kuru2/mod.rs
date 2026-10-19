//! KURU2: Kuru's second-generation spot orderbooks, normalized order-by-order.
//!
//! Each market is an OrderBook proxy that reports its book in two packed events:
//! `BookUpdatesPacked` (orders resting and leaving without a trade) and
//! `TradesPacked` (maker fills, which are the only record of fill-induced
//! depth changes). Passive liquidity bands add depth at two prices per band,
//! reported by `PassiveBandUpdated`. Decoding lives in
//! [`algo_mm_venues::kuru2::packed`], shared with order entry.
//!
//! The contract has no per-order book view, so the book is rebuilt from events
//! alone: from the market's deployment for a fresh archive, else from the
//! archive's newest snapshot. `getL2Book` is the per-window check.
mod archive;
mod book;
mod chain;
mod events;
mod passive;
pub(crate) mod replay;
mod store;
mod venue;

pub use archive::run_from_env;

use algo_mm_venues::kuru2::quote::QuoteScales;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::Path;

/// One configured market. The scales are the contract's, checked against the
/// chain when capture starts, so replay can convert without an RPC.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Kuru2Market {
    /// Uppercase letters and digits, for example `MONUSDC`.
    pub symbol: String,
    pub address: String,
    pub base_decimals: u8,
    pub quote_decimals: u8,
    /// Raw price units per quote unit per base unit.
    pub price_precision: u64,
    /// Raw size units per base unit. Decimal string: it is a `uint96`.
    pub size_precision: String,
    pub tick_size: u64,
    pub passive_spread_ticks: u64,
}

impl Kuru2Market {
    pub fn instrument(&self) -> String {
        format!("KURU2.{}", self.symbol)
    }

    pub(crate) fn size_precision(&self) -> u128 {
        self.size_precision
            .parse()
            .expect("validated KURU2 size_precision")
    }

    pub(crate) fn price(&self, raw: u64) -> f64 {
        raw as f64 / self.price_precision as f64
    }

    pub(crate) fn size(&self, raw: u128) -> f64 {
        raw as f64 / self.size_precision() as f64
    }

    /// The market's quote conversion, shared with order entry.
    pub(crate) fn quote_scales(&self) -> QuoteScales {
        QuoteScales::new(
            self.price_precision,
            self.size_precision(),
            u32::from(self.quote_decimals),
        )
    }

    /// Raw base atoms per raw order-size unit.
    pub(crate) fn base_size_multiplier(&self) -> u128 {
        10u128.pow(u32::from(self.base_decimals)) / self.size_precision()
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.symbol.is_empty()
                && self
                    .symbol
                    .bytes()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit()),
            "KURU2 symbol must contain uppercase letters or digits"
        );
        validate_address(&self.address)?;
        ensure!(
            self.base_decimals <= 38 && self.quote_decimals <= 38,
            "KURU2 decimals exceed 38"
        );
        ensure!(
            self.price_precision > 0 && self.tick_size > 0,
            "KURU2 price_precision and tick_size must be positive"
        );
        let size_precision: u128 = self
            .size_precision
            .parse()
            .context("invalid KURU2 size_precision")?;
        ensure!(
            size_precision > 0 && 10u128.pow(u32::from(self.base_decimals)) % size_precision == 0,
            "KURU2 size_precision must divide 10^base_decimals"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Kuru2Config {
    pub markets: Vec<Kuru2Market>,
}

impl Kuru2Config {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read(path)
            .with_context(|| format!("failed to read KURU2 config {}", path.display()))?;
        let config: Self = serde_json::from_slice(&raw)
            .with_context(|| format!("failed to parse KURU2 config {}", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(!self.markets.is_empty(), "no KURU2 markets configured");
        let mut symbols = std::collections::HashSet::new();
        let mut addresses = std::collections::HashSet::new();
        for market in &self.markets {
            market.validate()?;
            ensure!(symbols.insert(&market.symbol), "duplicate KURU2 symbol");
            ensure!(
                addresses.insert(market.address.to_ascii_lowercase()),
                "duplicate KURU2 market address"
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
        "expected nonzero 20-byte KURU2 address"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
