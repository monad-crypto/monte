//! Each venue's size rules, as the strategy sizes reducing orders by them,
//! from the market parameters the venue reads at startup.
//!
//! Only venues whose rules are known exactly set them. Crystal and
//! HelloTrade set none yet, which leaves their sizes as the strategy
//! computes them; Hyperliquid sets only its minimum value.

use algo_mm_strategy::OrderSizeRules;
use algo_mm_venues::kuru::KuruOrderBookParams;
use algo_mm_venues::perpl::PerplMarketParams;

/// KURU2: `size_precision` raw size units per unit of base, and the
/// market's minimum order value in quote atoms.
pub fn kuru2_order_rules(params: &KuruOrderBookParams) -> OrderSizeRules {
    OrderSizeRules {
        size_units: Some(params.size_precision as f64),
        min_notional: params.kuru2.min_quote_notional as f64
            / 10f64.powi(params.quote_asset_decimals as i32),
        min_quantity: 0.0,
    }
}

/// Perpl: whole lots of `10^-lot_decimals`. Its exchange also sets a minimum
/// amount for an order to post or settle, applied differently to orders that
/// open and close a position; both are zero today, so none is modelled
/// (see [`crate::perpl`], which warns if either is set).
pub fn perpl_order_rules(params: &PerplMarketParams) -> OrderSizeRules {
    OrderSizeRules {
        size_units: Some(10f64.powi(params.lot_decimals as i32)),
        min_notional: 0.0,
        min_quantity: 0.0,
    }
}

/// The least an order on a Hyperliquid perp may be worth, in USDC, the same
/// for every perp.
const HYPERLIQUID_MIN_NOTIONAL: f64 = 10.0;

/// Hyperliquid: an order must be worth at least 10 USDC, which the venue
/// refuses as a local check would, so a reducing order under it is not sent
/// at all. Its size grid (`10^-szDecimals`) is read at venue startup and not
/// modelled yet; the venue refuses an off-grid size before sending it.
pub fn hyperliquid_order_rules() -> OrderSizeRules {
    OrderSizeRules {
        size_units: None,
        min_notional: HYPERLIQUID_MIN_NOTIONAL,
        min_quantity: 0.0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_core::InstrumentId;

    /// The KURU2 cbBTC market: 1e8 size units and a minimum of 10,000,000
    /// quote atoms at six decimals, so 10 USDC.
    #[test]
    fn kuru2_rules_come_from_the_market_scales() {
        use algo_mm_venues::kuru::v2::{Kuru2Context, Kuru2Gas, slots::SlotBook};
        let params = KuruOrderBookParams {
            price_precision: 10,
            size_precision: 100_000_000,
            base_asset_decimals: 8,
            quote_asset_decimals: 6,
            kuru2: std::sync::Arc::new(Kuru2Context::new(
                1,
                "0x0000000000000000000000000000000000000001",
                1,
                10_000_000,
                Kuru2Gas::default(),
                SlotBook::default(),
            )),
        };
        let rules = kuru2_order_rules(&params);
        assert_eq!(rules.size_units, Some(1e8));
        assert_eq!(rules.min_notional, 10.0);
        assert!(!rules.meets_minimum(0.00000117, 61_256.0));
    }

    #[test]
    fn perpl_sizes_are_whole_lots() {
        let params = PerplMarketParams {
            instrument: InstrumentId::from("PERPL.BTCAUSDP"),
            perp_id: 1,
            price_decimals: 1,
            lot_decimals: 5,
            collateral_decimals: 6,
        };
        let rules = perpl_order_rules(&params);
        assert_eq!(rules.size_units, Some(100_000.0));
        assert_eq!(rules.on_grid(0.00009000000000000021), 0.00009);
        assert_eq!(rules.min_notional, 0.0);
    }

    /// A 0.0001 BTC position near 60,000 is worth 6 USDC, under the minimum,
    /// so the strategy sends no order to reduce it.
    #[test]
    fn hyperliquid_orders_must_be_worth_ten_usdc() {
        let rules = hyperliquid_order_rules();
        assert!(!rules.meets_minimum(0.0001, 60_000.0));
        assert!(rules.meets_minimum(0.0002, 60_000.0));
        assert_eq!(
            rules.on_grid(0.00009000000000000021),
            0.00009000000000000021
        );
    }
}
