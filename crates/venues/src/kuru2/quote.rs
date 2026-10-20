//! What a size at a price is worth in quote atoms, rounded as the OrderBook
//! rounds it.
//!
//! The contract floors a bid maker's credit in two stages and ceils an ask
//! maker's over the whole product, and it measures an order's notional with
//! the floored form. Recording and order entry both have to agree with it: the
//! archive records the notional and maker fee of every fill, order entry
//! refuses an order under the market's minimum, and a receipt splits a match's
//! taker fee by each fill's share. They read the scales from different places
//! (recording from its config, order entry from the chain) but must round
//! identically, so the arithmetic lives here with the packed codec rather than
//! once per caller.
//!
//! `price * size * 10^quote_decimals` passes what a `u128` holds for a large
//! `uint96` size, so the conversion is exact in `BigUint` and saturates only
//! at the very end.
use num_bigint::BigUint;
use num_traits::ToPrimitive;

/// The market scales a quote conversion needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuoteScales {
    price_precision: BigUint,
    size_precision: BigUint,
    quote_scale: BigUint,
}

impl QuoteScales {
    pub fn new(price_precision: u64, size_precision: u128, quote_decimals: u32) -> Self {
        Self {
            price_precision: BigUint::from(price_precision),
            size_precision: BigUint::from(size_precision),
            quote_scale: BigUint::from(10u32).pow(quote_decimals),
        }
    }

    /// Raw quote atoms for `size` at `price`, flooring both conversion stages.
    /// This is what a bid maker is credited, and what an order's notional is
    /// measured as.
    pub fn floor(&self, price: u64, size: u128) -> u128 {
        let units = BigUint::from(price) * BigUint::from(size) / &self.size_precision;
        saturate(units * &self.quote_scale / &self.price_precision)
    }

    /// The same value ceiled, over the whole product rather than per stage.
    /// This is what an ask maker is credited.
    pub fn ceil(&self, price: u64, size: u128) -> u128 {
        let denominator = &self.size_precision * &self.price_precision;
        let numerator = BigUint::from(price) * BigUint::from(size) * &self.quote_scale;
        saturate((numerator + &denominator - 1u32) / denominator)
    }

    /// Raw quote atoms one maker fill settles. An ask maker's credit is really
    /// the change in a match-wide ceiling, which this approximates per fill to
    /// within one quote atom.
    pub fn fill(&self, maker_is_buy: bool, price: u64, size: u128) -> u128 {
        match maker_is_buy {
            true => self.floor(price, size),
            false => self.ceil(price, size),
        }
    }
}

fn saturate(value: BigUint) -> u128 {
    value.to_u128().unwrap_or(u128::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// MON/USDC: 1e8 price units, 1e10 size units, 6 quote decimals.
    fn mon() -> QuoteScales {
        QuoteScales::new(100_000_000, 10_000_000_000, 6)
    }

    #[test]
    fn a_fill_rounds_toward_the_maker_it_credits() {
        // 1 MON at 0.0207 is exactly 20_700 quote atoms, so both agree.
        assert_eq!(mon().fill(true, 2_070_000, 10_000_000_000), 20_700);
        assert_eq!(mon().fill(false, 2_070_000, 10_000_000_000), 20_700);
        // A size that does not divide evenly splits the two apart by one atom.
        assert_eq!(mon().floor(2_070_001, 10_000_000_001), 20_700);
        assert_eq!(mon().ceil(2_070_001, 10_000_000_001), 20_701);
    }

    /// `price * size * 10^quote_decimals` overflows a `u128` well before a
    /// `uint96` size does, so the conversion cannot be done in `u128`.
    #[test]
    fn a_uint96_size_at_a_uint32_price_still_converts_exactly() {
        let size = (1u128 << 96) - 1;
        let price = u64::from(u32::MAX);
        // (2^32-1) * (2^96-1) / 1e10 * 1e6 / 1e8, floored at each stage.
        assert_eq!(
            mon().floor(price, size),
            340_282_366_841_710_300_949_110_269
        );
        assert_eq!(mon().ceil(price, size), 340_282_366_841_710_300_949_110_270);
    }

    #[test]
    fn a_value_below_one_atom_floors_to_nothing_and_ceils_to_one() {
        assert_eq!(mon().floor(1, 1), 0);
        assert_eq!(mon().ceil(1, 1), 1);
    }
}
