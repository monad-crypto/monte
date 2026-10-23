//! The strategy's decimal prices and sizes in a venue's integer units, written
//! exactly or not at all.

/// `value` scaled by `10^decimals`, refusing anything that does not land on
/// an integer: rounding an order silently would trade a size or price the
/// strategy did not ask for.
pub(crate) fn to_raw(value: f64, decimals: u32) -> Result<u128, String> {
    if !value.is_finite() || value < 0.0 {
        return Err("must be a finite, non-negative number".to_owned());
    }
    let scaled = value * 10f64.powi(decimals as i32);
    // Past 2^53 an f64 cannot tell neighbouring integers apart.
    if scaled >= (1u64 << 53) as f64 {
        return Err("is too large to write exactly".to_owned());
    }
    let raw = scaled.round();
    // Scaling a decimal costs at most a few units in the last place.
    if (scaled - raw).abs() > scaled * 4.0 * f64::EPSILON {
        return Err(format!("has more than {decimals} decimal places"));
    }
    Ok(raw as u128)
}

/// `raw / 10^decimals` as a plain decimal string without trailing zeros.
pub(crate) fn decimal_text(raw: u128, decimals: u32) -> String {
    let scale = 10u128.pow(decimals);
    let whole = raw / scale;
    let fraction = raw % scale;
    if fraction == 0 {
        return whole.to_string();
    }
    let digits = format!("{fraction:0width$}", width = decimals as usize);
    format!("{whole}.{}", digits.trim_end_matches('0'))
}
