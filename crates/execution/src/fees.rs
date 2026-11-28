use crate::FillLiquidity;

/// Maker and taker fees in basis points of a fill's notional (2.5 is
/// 0.025%). Negative is a rebate.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FeeBps {
    pub maker: f64,
    pub taker: f64,
}

impl FeeBps {
    pub const ZERO: Self = Self {
        maker: 0.0,
        taker: 0.0,
    };

    /// The fee, in quote, of a fill of `notional` quote: the maker fee for a
    /// passive fill, the taker fee otherwise, since an unknown side most
    /// likely took.
    pub fn fee_quote(self, liquidity: FillLiquidity, notional: f64) -> f64 {
        let bps = match liquidity {
            FillLiquidity::Passive => self.maker,
            FillLiquidity::Aggressive | FillLiquidity::Unknown => self.taker,
        };
        notional * bps / 10_000.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fill_pays_its_side_s_fee_on_its_notional() {
        let fees = FeeBps {
            maker: -0.5,
            taker: 2.5,
        };
        assert_eq!(fees.fee_quote(FillLiquidity::Passive, 10_000.0), -0.5);
        assert_eq!(fees.fee_quote(FillLiquidity::Aggressive, 10_000.0), 2.5);
        assert_eq!(fees.fee_quote(FillLiquidity::Unknown, 10_000.0), 2.5);
    }
}
