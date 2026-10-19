//! The depth a passive band displays, computed the way the contract does.
//!
//! A band at `lowPrice` shows a bid at `lowPrice` and an ask
//! `passiveSpreadTicks * tickSize` above it. Its inventory is exact, but what
//! it can settle at those prices is not: the contract floors each conversion
//! and hides a side that would settle to nothing. The formulas follow the Kuru
//! indexing reference ("Passive Liquidity").
use super::Kuru2Market;
use algo_mm_venues::kuru2::packed::PassiveBand;
use num_bigint::BigUint;
use num_traits::{ToPrimitive, Zero};

const U96_MAX: u128 = (1u128 << 96) - 1;

/// A band's displayed depth, in raw order-size units, at its two prices.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PassiveDepth {
    pub bid_price: u64,
    pub bid_size: u128,
    pub ask_price: u64,
    pub ask_size: u128,
}

/// The inverse of the shared quote conversion: what a quote amount buys. Only
/// a band needs it, so unlike the forward conversion it is not shared.
struct Scales {
    size_precision: BigUint,
    price_precision: BigUint,
    quote_scale: BigUint,
}

impl Scales {
    fn new(market: &Kuru2Market) -> Self {
        Self {
            size_precision: BigUint::from(market.size_precision()),
            price_precision: BigUint::from(market.price_precision),
            quote_scale: BigUint::from(10u32).pow(u32::from(market.quote_decimals)),
        }
    }

    /// Raw order size `quote` atoms buy at `price`, floored at both stages.
    fn base_from_quote(&self, price: u64, quote: u128) -> BigUint {
        let units = BigUint::from(quote) * &self.price_precision / &self.quote_scale;
        units * &self.size_precision / BigUint::from(price)
    }
}

pub(crate) fn passive_depth(market: &Kuru2Market, band: &PassiveBand) -> PassiveDepth {
    let scales = Scales::new(market);
    let quote = market.quote_scales();
    let bid_price = u64::from(band.low_price);
    let ask_price = bid_price + market.passive_spread_ticks * market.tick_size;
    let ref_price = (bid_price + ask_price) / 2;

    let bid_size = if band.quote_at_low == 0 || bid_price == 0 {
        0
    } else {
        let raw = scales.base_from_quote(bid_price, band.quote_at_low);
        let cap = u128::MAX / market.base_size_multiplier().max(1);
        let size = raw.to_u128().unwrap_or(u128::MAX).min(cap).min(U96_MAX);
        let edge_quote = quote.floor(bid_price, size);
        let principal_base = scales.base_from_quote(ref_price, edge_quote);
        if edge_quote == 0 || principal_base.is_zero() {
            0
        } else {
            size
        }
    };

    let ask_size = if band.base_at_high == 0 {
        0
    } else {
        let size = band.base_at_high.min(U96_MAX);
        if quote.floor(ref_price, size) == 0 {
            0
        } else {
            size
        }
    };

    PassiveDepth {
        bid_price,
        bid_size,
        ask_price,
        ask_size,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mon() -> Kuru2Market {
        Kuru2Market {
            symbol: "MONUSDC".to_owned(),
            address: "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D".to_owned(),
            base_decimals: 18,
            quote_decimals: 6,
            price_precision: 100_000_000,
            size_precision: "10000000000".to_owned(),
            tick_size: 100,
            passive_spread_ticks: 100,
        }
    }

    #[test]
    fn a_band_shows_its_bid_at_low_price_and_its_ask_one_spread_above() {
        // 10 USDC at 0.02 buys 500 MON; 250 MON for sale.
        let depth = passive_depth(
            &mon(),
            &PassiveBand {
                low_price: 2_000_000,
                base_at_high: 250 * 10_000_000_000,
                quote_at_low: 10_000_000,
                total_shares: 1,
            },
        );
        assert_eq!(
            depth,
            PassiveDepth {
                bid_price: 2_000_000,
                bid_size: 500 * 10_000_000_000,
                ask_price: 2_010_000,
                ask_size: 250 * 10_000_000_000,
            }
        );
    }

    #[test]
    fn a_side_that_settles_to_nothing_is_hidden() {
        // One size unit (1e-10 MON) is worth less than a quote atom.
        let depth = passive_depth(
            &mon(),
            &PassiveBand {
                low_price: 2_000_000,
                base_at_high: 1,
                quote_at_low: 0,
                total_shares: 1,
            },
        );
        assert_eq!((depth.bid_size, depth.ask_size), (0, 0));
    }
}
