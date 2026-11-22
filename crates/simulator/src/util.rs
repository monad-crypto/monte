use algo_mm_core::{InstrumentId, Side};
use algo_mm_execution::ExecutionError;

pub(crate) const QTY_EPSILON: f64 = 1e-9;

pub(crate) fn validate_positive_finite(
    field: &'static str,
    value: f64,
) -> Result<(), ExecutionError> {
    if value.is_finite() && value > 0.0 {
        Ok(())
    } else {
        Err(ExecutionError::new(format!(
            "{field} must be positive and finite"
        )))
    }
}

pub(crate) fn ensure_instrument(
    expected: &InstrumentId,
    actual: &InstrumentId,
) -> Result<(), ExecutionError> {
    if expected == actual {
        Ok(())
    } else {
        Err(ExecutionError::new(format!(
            "simulator instrument {expected} does not match request instrument {actual}"
        )))
    }
}

pub(crate) fn side_rank(side: Side) -> u8 {
    match side {
        Side::Buy => 0,
        Side::Sell => 1,
    }
}

pub(crate) fn opposite_side(side: Side) -> Side {
    match side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

pub(crate) fn trade_price_crosses_order(
    order_side: Side,
    trade_price: f64,
    order_price: f64,
) -> bool {
    match order_side {
        Side::Buy => trade_price < order_price,
        Side::Sell => trade_price > order_price,
    }
}

pub(crate) fn limit_price_crosses_resting(
    taker_side: Side,
    limit_price: f64,
    resting_price: f64,
) -> bool {
    match taker_side {
        Side::Buy => limit_price >= resting_price,
        Side::Sell => limit_price <= resting_price,
    }
}

pub(crate) fn option_to_string<T: ToString>(value: Option<T>) -> String {
    value.map(|value| value.to_string()).unwrap_or_default()
}
