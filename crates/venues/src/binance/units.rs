//! Exact price, quantity, and notional rules for one Binance market, built
//! from its `exchangeInfo` filters (`PRICE_FILTER`, `LOT_SIZE`, `NOTIONAL` /
//! `MIN_NOTIONAL`), reusing [`crate::units`] for exact decimal scaling and
//! formatting.

use super::MarketDefinition;
use crate::units::{decimal_text, to_raw};
use algo_mm_execution::RejectReason;

/// How Binance quantizes prices and quantities on one symbol.
#[derive(Clone, Debug)]
pub(crate) struct OrderUnits {
    /// Decimal places of `tick_size` (e.g. 2 for `"0.01"`).
    price_decimals: u32,
    /// `tick_size` in units of `10^-price_decimals` (e.g. 1 for `"0.01"`, 5 for `"0.05"`).
    tick_units: u64,
    /// `tick_size` as `f64`.
    tick_size: f64,
    /// Decimal places of `step_size` (e.g. 5 for `"0.00001"`).
    qty_decimals: u32,
    /// `step_size` in units of `10^-qty_decimals`.
    step_units: u64,
    /// `step_size` as `f64`.
    step_size: f64,
    /// Minimum quantity in steps (0 if unconstrained).
    min_qty_steps: u64,
    /// Minimum quote notional (0.0 if unconstrained).
    min_notional: f64,
}

impl OrderUnits {
    pub(crate) fn from_definition(definition: &MarketDefinition) -> Result<Self, String> {
        let (price_decimals, tick_units, tick_size) = parse_decimal_step(&definition.tick_size)
            .map_err(|e| format!("Binance {} invalid tick_size: {e}", definition.symbol))?;
        let (qty_decimals, step_units, step_size) = parse_decimal_step(&definition.step_size)
            .map_err(|e| format!("Binance {} invalid step_size: {e}", definition.symbol))?;
        let min_qty = definition
            .min_qty
            .as_deref()
            .map(|text| {
                text.parse::<f64>().map_err(|e| {
                    format!("Binance {} invalid min_qty {text:?}: {e}", definition.symbol)
                })
            })
            .transpose()?
            .unwrap_or(0.0);
        let min_qty_steps = if min_qty > 0.0 {
            (min_qty / step_size).ceil() as u64
        } else {
            0
        };
        let min_notional = definition
            .min_notional
            .as_deref()
            .map(|text| {
                text.parse::<f64>().map_err(|e| {
                    format!(
                        "Binance {} invalid min_notional {text:?}: {e}",
                        definition.symbol
                    )
                })
            })
            .transpose()?
            .unwrap_or(0.0);
        Ok(Self {
            price_decimals,
            tick_units,
            tick_size,
            qty_decimals,
            step_units,
            step_size,
            min_qty_steps,
            min_notional,
        })
    }

    /// Startup check: `configured_tick_size` must be a positive whole multiple
    /// of the venue's `PRICE_FILTER.tickSize`.
    pub(crate) fn check_tick_size(&self, configured_tick_size: f64) -> Result<(), String> {
        let raw = to_raw(configured_tick_size, self.price_decimals).map_err(|reason| {
            format!(
                "configured tick_size {configured_tick_size} does not fit Binance tickSize {} \
                 ({reason})",
                self.tick_size
            )
        })?;
        if raw == 0 || !raw.is_multiple_of(u128::from(self.tick_units)) {
            return Err(format!(
                "configured tick_size {configured_tick_size} is not a whole multiple of Binance \
                 tickSize {}",
                self.tick_size
            ));
        }
        Ok(())
    }

    /// Format a price on the venue's tick grid, or reject locally as
    /// `InvalidPrice`.
    pub(crate) fn format_price(&self, price: f64) -> Result<String, RejectReason> {
        let raw = to_raw(price, self.price_decimals).map_err(|reason| {
            RejectReason::InvalidPrice(format!("price {price} {reason}"))
        })?;
        if raw == 0 || !raw.is_multiple_of(u128::from(self.tick_units)) {
            return Err(RejectReason::InvalidPrice(format!(
                "price {price} is not a multiple of tick {}",
                self.tick_size
            )));
        }
        Ok(decimal_text(raw, self.price_decimals))
    }

    /// Quantize and validate a quantity, returning `(steps, formatted_str)`, or
    /// reject locally as `InvalidSize`.
    pub(crate) fn format_quantity(&self, quantity: f64) -> Result<(u64, String), RejectReason> {
        let raw = to_raw(quantity, self.qty_decimals).map_err(|reason| {
            RejectReason::InvalidSize(format!("quantity {quantity} {reason}"))
        })?;
        let step = u128::from(self.step_units);
        if raw == 0 || !raw.is_multiple_of(step) {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} is not a multiple of step {}",
                self.step_size
            )));
        }
        let steps = u64::try_from(raw / step)
            .map_err(|_| RejectReason::InvalidSize(format!("quantity {quantity} is too large")))?;
        if steps < self.min_qty_steps {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} is below minimum {}",
                self.qty_to_f64(self.min_qty_steps)
            )));
        }
        Ok((steps, decimal_text(raw, self.qty_decimals)))
    }

    /// Enforce `NOTIONAL` / `MIN_NOTIONAL`, rejecting locally as
    /// `BelowMinimumValue`.
    pub(crate) fn check_notional(&self, price: f64, quantity: f64) -> Result<(), RejectReason> {
        if self.min_notional > 0.0 && price * quantity + 1e-9 < self.min_notional {
            return Err(RejectReason::BelowMinimumValue(format!(
                "order value {} is below minimum {}",
                price * quantity,
                self.min_notional
            )));
        }
        Ok(())
    }

    /// Convert a decimal quantity string from Binance into integer steps.
    pub(crate) fn qty_from_str(&self, text: &str) -> Result<u64, String> {
        let value: f64 = text
            .parse()
            .map_err(|e| format!("invalid quantity {text:?}: {e}"))?;
        if !value.is_finite() || value < 0.0 {
            return Err(format!("invalid quantity {text:?}"));
        }
        Ok((value / self.step_size).round() as u64)
    }

    /// Convert a signed decimal position string from Binance into signed steps.
    pub(crate) fn signed_qty_from_str(&self, text: &str) -> Result<i128, String> {
        let value: f64 = text
            .parse()
            .map_err(|e| format!("invalid position {text:?}: {e}"))?;
        if !value.is_finite() {
            return Err(format!("invalid position {text:?}"));
        }
        Ok((value / self.step_size).round() as i128)
    }

    pub(crate) fn step_size(&self) -> f64 {
        self.step_size
    }

    pub(crate) fn qty_to_f64(&self, steps: u64) -> f64 {
        steps as f64 * self.step_size
    }

    pub(crate) fn qty_to_string(&self, steps: u64) -> String {
        let raw = u128::from(steps) * u128::from(self.step_units);
        decimal_text(raw, self.qty_decimals)
    }

    pub(crate) fn signed_qty_to_string(&self, steps: i128) -> String {
        let sign = if steps < 0 { "-" } else { "" };
        let raw = steps.unsigned_abs() * u128::from(self.step_units);
        format!("{sign}{}", decimal_text(raw, self.qty_decimals))
    }
}

/// Parse a positive decimal string like `"0.01000000"` into
/// `(trimmed_decimals, integer_units, f64_value)`.
fn parse_decimal_step(text: &str) -> Result<(u32, u64, f64), String> {
    let trimmed = text.trim();
    let value: f64 = trimmed
        .parse()
        .map_err(|e| format!("{text:?} is not a number: {e}"))?;
    if !value.is_finite() || value <= 0.0 {
        return Err(format!("{text:?} must be positive"));
    }
    let (int_part, frac_part) = match trimmed.split_once('.') {
        Some((i, f)) => (i, f.trim_end_matches('0')),
        None => (trimmed, ""),
    };
    let decimals = u32::try_from(frac_part.len()).map_err(|_| "too many decimals".to_owned())?;
    let digits = format!("{int_part}{frac_part}");
    let units: u64 = digits
        .parse()
        .map_err(|e| format!("{text:?} cannot be represented as integer units: {e}"))?;
    if units == 0 {
        return Err(format!("{text:?} is zero"));
    }
    Ok((decimals, units, value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binance::Category;

    fn def(
        tick: &str,
        step: &str,
        min_qty: Option<&str>,
        min_notional: Option<&str>,
    ) -> MarketDefinition {
        MarketDefinition {
            schema_version: 2,
            instrument: "BINANCE.BTCUSDT".into(),
            category: Category::Spot,
            symbol: "BTCUSDT".into(),
            base: "BTC".into(),
            quote: "USDT".into(),
            tick_size: tick.into(),
            step_size: step.into(),
            min_qty: min_qty.map(str::to_owned),
            min_notional: min_notional.map(str::to_owned),
        }
    }

    #[test]
    fn formats_prices_and_quantities_on_grid() {
        let units = OrderUnits::from_definition(&def(
            "0.01000000",
            "0.00001000",
            Some("0.00001000"),
            Some("5.00000000"),
        ))
        .unwrap();
        assert!(units.check_tick_size(0.01).is_ok());
        assert!(units.check_tick_size(0.1).is_ok());
        assert!(units.check_tick_size(0.005).is_err());

        assert_eq!(units.format_price(80472.29).unwrap(), "80472.29");
        assert!(matches!(
            units.format_price(80472.295),
            Err(RejectReason::InvalidPrice(_))
        ));

        let (steps, text) = units.format_quantity(0.001).unwrap();
        assert_eq!(steps, 100);
        assert_eq!(text, "0.001");
        assert_eq!(units.qty_from_str("0.00100000").unwrap(), 100);

        assert!(units.check_notional(80000.0, 0.001).is_ok());
        assert!(matches!(
            units.check_notional(100.0, 0.01),
            Err(RejectReason::BelowMinimumValue(_))
        ));
    }

    #[test]
    fn enforces_min_qty_and_non_power_of_ten_steps() {
        let units = OrderUnits::from_definition(&def("0.05", "1", Some("10"), None)).unwrap();
        assert_eq!(units.format_price(100.15).unwrap(), "100.15");
        assert!(matches!(
            units.format_price(100.12),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            units.format_quantity(5.0),
            Err(RejectReason::InvalidSize(_))
        ));
        assert_eq!(units.format_quantity(10.0).unwrap(), (10, "10".to_owned()));
        assert_eq!(units.signed_qty_to_string(-10), "-10");
    }
}
