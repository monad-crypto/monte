//! Bounds on a fee written in basis points, shared by every config that
//! takes one.

/// A fee of 100 bps (1%) or more is a fraction written where bps belong, or a
/// typo: no venue we trade or simulate charges that.
pub const MAX_FEE_BPS: f64 = 100.0;

/// Whether `bps` is a usable fee: finite and below [`MAX_FEE_BPS`] in
/// magnitude. Negative is a rebate.
pub fn valid_fee_bps(bps: f64) -> bool {
    bps.is_finite() && bps.abs() < MAX_FEE_BPS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fee_must_be_finite_and_below_one_percent() {
        for bps in [0.0, -1.0, 2.5, 99.9] {
            assert!(valid_fee_bps(bps), "{bps}");
        }
        for bps in [100.0, -100.0, f64::NAN, f64::INFINITY] {
            assert!(!valid_fee_bps(bps), "{bps}");
        }
    }
}
