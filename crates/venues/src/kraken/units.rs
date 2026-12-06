//! Kraken spot price, quantity, and minimum-size rules for one pair.
//!
//! `AssetPairs` reports `pair_decimals`, `lot_decimals`, `tick_size`,
//! `ordermin`, and `costmin`. Prices and quantities are validated locally
//! against these rules before any order is sent, so a strategy that violates
//! them fails fast with a specific local-check [`RejectReason`].

use algo_mm_execution::RejectReason;

/// Units and order limits for one Kraken spot pair, read from `AssetPairs`.
#[derive(Clone, Debug)]
pub struct OrderUnits {
    /// WebSocket v2 pair, e.g. `BTC/USD`.
    pub pair: String,
    pub base: String,
    pub quote: String,
    /// Legacy REST altname (e.g. `XBTUSD`) and wsname (e.g. `XBT/USD`), used
    /// to recognize this pair in REST `OpenOrders` responses.
    pub altname: Option<String>,
    pub wsname: Option<String>,
    /// Canonical symbol without slash, e.g. `BTCUSD`.
    pub symbol: String,
    pub price_precision: u32,
    pub qty_precision: u32,
    /// Minimum price increment from `AssetPairs.tick_size`, or `10^-price_precision`.
    pub tick_size: f64,
    /// Minimum order quantity in base units (`ordermin`), 0 if absent.
    pub min_quantity: f64,
    /// Minimum order value in quote units (`costmin`), 0 if absent.
    pub min_notional: f64,
}

impl OrderUnits {
    /// Raw lots per unit of base (`10^qty_precision`).
    pub fn lot_scale(&self) -> f64 {
        10f64.powi(self.qty_precision as i32)
    }

    /// Check that the configured `tick_size` is positive and a whole multiple
    /// of the pair's venue tick.
    pub fn check_tick_size(&self, configured_tick: f64) -> Result<(), String> {
        if !configured_tick.is_finite() || configured_tick <= 0.0 {
            return Err(format!("tick_size {configured_tick} must be positive"));
        }
        let ratio = configured_tick / self.tick_size;
        let rounded = ratio.round();
        if rounded < 1.0 || (ratio - rounded).abs() > rounded * 1e-6 {
            return Err(format!(
                "tick_size {configured_tick} is not a whole multiple of Kraken's tick_size {} for {}",
                self.tick_size, self.pair
            ));
        }
        Ok(())
    }

    /// Validate `price` against the pair's tick and precision and format it
    /// as a clean decimal string for JSON serialization.
    pub fn format_price(&self, price: f64) -> Result<String, RejectReason> {
        if !price.is_finite() || price <= 0.0 {
            return Err(RejectReason::InvalidPrice(format!(
                "price {price} must be positive"
            )));
        }
        let ticks = price / self.tick_size;
        let rounded_ticks = ticks.round();
        if rounded_ticks < 1.0 || (ticks - rounded_ticks).abs() > rounded_ticks.max(1.0) * 1e-9 {
            return Err(RejectReason::InvalidPrice(format!(
                "price {price} is not on Kraken's tick_size {}",
                self.tick_size
            )));
        }
        let snapped = rounded_ticks * self.tick_size;
        Ok(trim_decimal(format!(
            "{:.prec$}",
            snapped,
            prec = self.price_precision as usize
        )))
    }

    /// Convert a base `quantity` to integer lots (`10^-qty_precision`), refusing
    /// non-positive, off-grid, or overflowing values.
    pub fn quantity_to_lots(&self, quantity: f64) -> Result<u64, RejectReason> {
        if !quantity.is_finite() || quantity <= 0.0 {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} must be positive"
            )));
        }
        let raw = crate::units::to_raw(quantity, self.qty_precision)
            .map_err(|error| RejectReason::InvalidSize(format!("quantity {quantity} {error}")))?;
        let lots = u64::try_from(raw).map_err(|_| {
            RejectReason::InvalidSize(format!(
                "quantity {quantity} overflows lots for qty_precision {}",
                self.qty_precision
            ))
        })?;
        if lots == 0 {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} rounds to zero at qty_precision {}",
                self.qty_precision
            )));
        }
        Ok(lots)
    }

    /// Convert a signed or unsigned balance/quantity from Kraken into signed
    /// lots (used for base balance reconciliation).
    pub fn signed_quantity_to_lots(&self, quantity: f64) -> Result<i128, String> {
        if !quantity.is_finite() {
            return Err(format!("non-finite quantity {quantity}"));
        }
        let raw = (quantity.abs() * self.lot_scale()).round();
        if !raw.is_finite() || raw > i128::MAX as f64 {
            return Err(format!("quantity {quantity} overflows lots"));
        }
        let signed = raw as i128;
        Ok(if quantity < 0.0 { -signed } else { signed })
    }

    /// Convert integer lots back to base units as `f64`.
    pub fn lots_to_f64(&self, lots: u64) -> f64 {
        lots as f64 / self.lot_scale()
    }

    /// Format integer lots as a clean decimal string for JSON serialization.
    pub fn format_lots(&self, lots: u64) -> String {
        crate::units::decimal_text(u128::from(lots), self.qty_precision)
    }

    /// Format signed lots as a human-readable base amount for error messages.
    pub fn format_signed_lots(&self, lots: i128) -> String {
        let text = crate::units::decimal_text(lots.unsigned_abs(), self.qty_precision);
        if lots < 0 { format!("-{text}") } else { text }
    }

    /// Check `lots` at `price` against `ordermin` and `costmin`.
    pub fn check_minimums(&self, lots: u64, price: f64) -> Result<(), RejectReason> {
        let qty = self.lots_to_f64(lots);
        if self.min_quantity > 0.0 && qty + 1e-12 < self.min_quantity {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {qty} is below Kraken ordermin {} for {}",
                self.min_quantity, self.pair
            )));
        }
        let notional = qty * price;
        if self.min_notional > 0.0 && notional + 1e-12 < self.min_notional {
            return Err(RejectReason::BelowMinimumValue(format!(
                "order value {notional:.6} is below Kraken costmin {} for {}",
                self.min_notional, self.pair
            )));
        }
        Ok(())
    }

    /// Whether `rest_pair` (from REST `OpenOrders` `descr.pair`, which may use
    /// `altname`, `wsname`, or the v2 pair) names this pair.
    pub fn matches_rest_pair(&self, rest_pair: &str) -> bool {
        if rest_pair.eq_ignore_ascii_case(&self.pair)
            || rest_pair.eq_ignore_ascii_case(&self.symbol)
        {
            return true;
        }
        if self
            .altname
            .as_deref()
            .is_some_and(|alt| rest_pair.eq_ignore_ascii_case(alt))
        {
            return true;
        }
        if self
            .wsname
            .as_deref()
            .is_some_and(|ws| rest_pair.eq_ignore_ascii_case(ws))
        {
            return true;
        }
        let stripped: String = rest_pair.chars().filter(|ch| *ch != '/').collect();
        stripped.eq_ignore_ascii_case(&self.symbol)
            || self
                .altname
                .as_deref()
                .is_some_and(|alt| stripped.eq_ignore_ascii_case(alt))
    }
}

fn trim_decimal(text: String) -> String {
    if !text.contains('.') {
        return text;
    }
    let trimmed = text.trim_end_matches('0').trim_end_matches('.');
    trimmed.to_owned()
}

/// Format a decimal string as a `serde_json::Number` so Kraken WS v2 receives
/// clean JSON numbers without binary-float noise.
pub(crate) fn json_number(decimal: &str) -> serde_json::Number {
    serde_json::from_str::<serde_json::Number>(decimal).expect("formatted decimal is a JSON number")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn btc_units() -> OrderUnits {
        OrderUnits {
            pair: "BTC/USD".to_owned(),
            base: "BTC".to_owned(),
            quote: "USD".to_owned(),
            altname: Some("XBTUSD".to_owned()),
            wsname: Some("XBT/USD".to_owned()),
            symbol: "BTCUSD".to_owned(),
            price_precision: 1,
            qty_precision: 8,
            tick_size: 0.1,
            min_quantity: 0.00005,
            min_notional: 0.5,
        }
    }

    #[test]
    fn tick_size_validation_accepts_multiples_and_rejects_fractions() {
        let units = btc_units();
        assert!(units.check_tick_size(0.1).is_ok());
        assert!(units.check_tick_size(0.5).is_ok());
        assert!(units.check_tick_size(1.0).is_ok());
        assert!(units.check_tick_size(0.05).is_err());
        assert!(units.check_tick_size(0.15).is_err());
        assert!(units.check_tick_size(0.0).is_err());
    }

    #[test]
    fn price_and_quantity_formatting_and_minimums() {
        let units = btc_units();
        assert_eq!(units.format_price(65_432.1).unwrap(), "65432.1");
        assert_eq!(units.format_price(65_432.0).unwrap(), "65432");
        assert!(matches!(
            units.format_price(65_432.15),
            Err(RejectReason::InvalidPrice(_))
        ));

        let lots = units.quantity_to_lots(0.00125).unwrap();
        assert_eq!(lots, 125_000);
        assert_eq!(units.format_lots(lots), "0.00125");
        assert!(units.check_minimums(lots, 65_000.0).is_ok());

        let too_small = units.quantity_to_lots(0.00001).unwrap();
        assert!(matches!(
            units.check_minimums(too_small, 65_000.0),
            Err(RejectReason::InvalidSize(_))
        ));

        let low_notional = units.quantity_to_lots(0.00005).unwrap();
        assert!(matches!(
            units.check_minimums(low_notional, 5_000.0),
            Err(RejectReason::BelowMinimumValue(_))
        ));
    }

    #[test]
    fn matches_rest_pair_handles_legacy_and_v2_spellings() {
        let units = btc_units();
        assert!(units.matches_rest_pair("BTC/USD"));
        assert!(units.matches_rest_pair("BTCUSD"));
        assert!(units.matches_rest_pair("XBTUSD"));
        assert!(units.matches_rest_pair("XBT/USD"));
        assert!(!units.matches_rest_pair("ETHUSD"));
        assert!(!units.matches_rest_pair("ETH/USD"));
    }
}
