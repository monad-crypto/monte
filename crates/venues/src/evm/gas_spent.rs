//! What an account's sends have spent on gas this run, summed as each
//! transaction's receipt comes in. Monad charges the gas limit, not the gas a
//! transaction used (see `fees`), so each fee is `gas_limit` times the
//! receipt's `effectiveGasPrice`, whether the transaction succeeded or reverted.

use super::hex::parse_hex_u128;
use std::sync::{Arc, Mutex};

const WEI_PER_MON: f64 = 1e18;

/// A running total shared by the threads that see receipts and the strategy
/// thread that reports it.
#[derive(Clone, Debug, Default)]
pub struct GasSpent(Arc<Mutex<u128>>);

impl GasSpent {
    /// Add the fee of a transaction sent with `gas_limit`, from its receipt's
    /// `effectiveGasPrice`. Adds nothing when the receipt has none.
    pub(crate) fn charge(&self, gas_limit: u64, effective_gas_price: Option<&str>) {
        let Some(price) = effective_gas_price.and_then(|price| parse_hex_u128(price).ok()) else {
            return;
        };
        let mut wei = self.0.lock().unwrap_or_else(|e| e.into_inner());
        *wei = wei.saturating_add(u128::from(gas_limit).saturating_mul(price));
    }

    pub fn wei(&self) -> u128 {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn mon(&self) -> f64 {
        self.wei() as f64 / WEI_PER_MON
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn charges_the_gas_limit_at_the_effective_price() {
        let gas = GasSpent::default();
        // 375,000 gas at 102 gwei.
        gas.charge(375_000, Some("0x17bfac7c00"));
        gas.clone().charge(315_000, Some("0x17bfac7c00"));
        gas.charge(315_000, None);
        assert_eq!(gas.wei(), 690_000 * 102_000_000_000);
        assert!((gas.mon() - 0.07038).abs() < 1e-12);
    }
}
