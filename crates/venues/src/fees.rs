//! Each instrument's default fees: what a simulation charges unless its spec
//! overrides them, and what a live venue whose fills do not report their fee
//! (HelloTrade) charges unless its config does.
//!
//! A default is the venue's lowest-volume tier, with no token, referral,
//! staking, or market-maker program discount: what a new account pays. Venues
//! revise their schedules, so each entry says where it came from and when it
//! was read. Where a venue sets fees per market and this cannot tell which
//! market pays what, the default is the common case and the entry says so.
//! A venue with no fee confirmed has no default, so a simulation must give one.

use crate::{
    binance, bybit, coinbase, crystal, gate, hellotrade, hyperliquid, kraken, kuru, kuru2, lighter,
    okx, perpl,
};
use algo_mm_execution::FeeBps;

const fn bps(maker: f64, taker: f64) -> Option<FeeBps> {
    Some(FeeBps { maker, taker })
}

/// `instrument`'s default fees, or `None` where there is no fee to default
/// to: a venue that is not a trading venue (Databento), or one this does not
/// know.
pub fn default_fee_bps(instrument: &str) -> Option<FeeBps> {
    let instrument = algo_mm_core::canonical_id(instrument);
    let (venue, symbol) = instrument.split_once('.')?;
    let perp = algo_mm_core::is_perp_symbol(symbol);
    match venue {
        // binance.com/en/fee/schedule (VIP 0) and the USDⓈ-M FAQ, 2026-11.
        binance::VENUE if perp => bps(2.0, 5.0),
        binance::VENUE => bps(10.0, 10.0),
        // Bybit's non-VIP spot and USDT perpetual rates, 2026-11.
        bybit::VENUE if perp => bps(2.0, 5.5),
        bybit::VENUE => bps(10.0, 10.0),
        // Gate's VIP 0 spot and USDT perpetual rates (gate.com/fee), 2026-12.
        gate::VENUE if perp => bps(2.0, 5.0),
        gate::VENUE => bps(10.0, 10.0),
        // OKX's regular-user Lv1 rates, 2026-11.
        okx::VENUE if perp => bps(2.0, 5.0),
        okx::VENUE => bps(8.0, 10.0),
        // Coinbase Advanced's US entry tier from 2026-09-16, as reported;
        // Coinbase's own page could not be read.
        coinbase::VENUE => bps(50.0, 90.0),
        // Kraken Pro tier 1, from 2026-07-09
        // (blog.kraken.com/product/pro/new-kraken-pro-fee-tiers).
        kraken::VENUE => bps(40.0, 80.0),
        hyperliquid::VENUE => hyperliquid_fees(symbol, perp),
        // A Premium account with no LIT staked, the tier we trade on: a
        // Standard account pays nothing but waits 300 ms on every cancel and
        // takes 60 requests a minute. 2026-11.
        // https://docs.lighter.xyz/trading/trading-fees
        lighter::VENUE => bps(0.4, 2.8),
        // Tier 0 (docs.kuru.io/matching-engine/fees), 2026-11. A market may
        // cap fees lower; the account's tier sets them under the cap.
        kuru::definition::CURRENT_VENUE | kuru2::definition::VENUE => bps(1.0, 2.0),
        // Standard pairs, with a 0.5 bps maker rebate
        // (docs.crystal.exchange/spot-trading/fees.md), 2026-11. Stable
        // pairs pay 0 / 1: give those in the simulation spec.
        crystal::definition::VENUE => bps(-0.5, 3.5),
        // Tier 1, under $5M over 14 days (docs.perpl.xyz/exchange/fees),
        // 2026-11.
        perpl::definition::VENUE => bps(0.45, 3.45),
        // Tier 0, charged on every fill at execution; higher tiers are
        // rebated the next day.
        hellotrade::market::VENUE => bps(0.0, 2.0),
        _ => None,
    }
}

/// Tier 0 (hyperliquid.gitbook.io/hyperliquid-docs/trading/fees), 2026-11.
/// A builder dex's perps (`XYZ.TSLAUSDCP`) pay twice the main dex's at the
/// standard fee scale; one in growth mode pays a tenth of that, which this
/// cannot tell, so give its fees in the simulation spec.
fn hyperliquid_fees(symbol: &str, perp: bool) -> Option<FeeBps> {
    let builder_dex = symbol.contains('.');
    match (perp, builder_dex) {
        (true, true) => bps(3.0, 9.0),
        (true, false) => bps(1.5, 4.5),
        (false, _) => bps(4.0, 7.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fees(instrument: &str) -> Option<(f64, f64)> {
        default_fee_bps(instrument).map(|fees| (fees.maker, fees.taker))
    }

    /// Spot and perps on one venue pay different fees, told apart by
    /// `is_perp_symbol`, GBP-quoted spot included.
    #[test]
    fn spot_and_perps_pay_their_own_venue_s_fees() {
        for (instrument, expected) in [
            ("BINANCE.BTCUSDT", (10.0, 10.0)),
            ("BINANCE.BTCUSDTP", (2.0, 5.0)),
            ("BINANCE.BTCGBP", (10.0, 10.0)),
            ("BYBIT.BTCUSDT", (10.0, 10.0)),
            ("BYBIT.BTCUSDTP", (2.0, 5.5)),
            ("BYBIT.ETHGBP", (10.0, 10.0)),
            ("GATE.BTCUSDT", (10.0, 10.0)),
            ("GATE.BTCUSDTP", (2.0, 5.0)),
            ("OKX.BTCUSDT", (8.0, 10.0)),
            ("OKX.BTCUSDTP", (2.0, 5.0)),
            ("COINBASE.BTCUSD", (50.0, 90.0)),
            ("KRAKEN.BTCUSD", (40.0, 80.0)),
            ("HYPERLIQUID.BTCUSDCP", (1.5, 4.5)),
            ("HYPERLIQUID.HYPEUSDC", (4.0, 7.0)),
            ("HYPERLIQUID.XYZ.TSLAUSDCP", (3.0, 9.0)),
            ("LIGHTER.BTCUSDCP", (0.4, 2.8)),
            ("KURU2.MONUSDC", (1.0, 2.0)),
            ("CRYSTAL.MONUSDC", (-0.5, 3.5)),
            ("PERPL.MONAUSDP", (0.45, 3.45)),
            ("HELLOTRADE.BTCUSDCP", (0.0, 2.0)),
        ] {
            assert_eq!(fees(instrument), Some(expected), "{instrument}");
        }
    }

    /// KURU1 recordings, archived under `KURU`, still simulate.
    #[test]
    fn a_retired_venue_name_reads_as_its_current_one() {
        assert_eq!(fees("KURU.MONUSDC"), Some((1.0, 2.0)));
        assert_eq!(fees("KURU1.MONUSDC"), Some((1.0, 2.0)));
    }

    #[test]
    fn non_trading_and_unknown_venues_have_no_default() {
        for instrument in ["DB.EQUSM.AAPL", "NOWHERE.BTCUSD", "BTCUSD"] {
            assert_eq!(fees(instrument), None, "{instrument}");
        }
    }
}
