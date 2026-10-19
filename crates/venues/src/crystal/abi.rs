use super::{Result, error};
use algo_mm_core::{InstrumentId, Side};
use num_bigint::BigUint;
use num_traits::{ToPrimitive, Zero};
use sha3::{Digest, Keccak256};

pub(crate) type Word = [u8; 32];
pub(crate) fn uint(value: u128) -> Word {
    let mut word = [0; 32];
    word[16..].copy_from_slice(&value.to_be_bytes());
    word
}
pub(crate) fn address(value: &str) -> Result<Word> {
    let raw = hex::decode(
        value
            .strip_prefix("0x")
            .ok_or_else(|| error("address needs 0x prefix"))?,
    )
    .map_err(|_| error("invalid address hex"))?;
    if raw.len() != 20 || raw.iter().all(|b| *b == 0) {
        return Err(error("expected nonzero 20-byte address"));
    }
    let mut word = [0; 32];
    word[12..].copy_from_slice(&raw);
    Ok(word)
}
pub(crate) fn signature(value: &str) -> Word {
    Keccak256::digest(value.as_bytes()).into()
}
pub(crate) fn call(signature_text: &str, words: &[Word]) -> Vec<u8> {
    let mut output = signature(signature_text)[..4].to_vec();
    for word in words {
        output.extend_from_slice(word);
    }
    output
}
pub(crate) fn read_uint(word: &[u8]) -> Result<u128> {
    if word.len() != 32 || word[..16].iter().any(|v| *v != 0) {
        return Err(error("ABI integer exceeds u128"));
    }
    Ok(u128::from_be_bytes(word[16..].try_into().unwrap()))
}

#[derive(Clone, Debug)]
pub struct CrystalMarketParams {
    pub instrument: InstrumentId,
    pub market_address: String,
    pub base_decimals: u8,
    pub quote_decimals: u8,
    pub scale_factor: u128,
    pub tick_size: u128,
    pub max_price: u128,
    /// Minimum quote-token collateral in smallest units.
    pub min_size: u128,
    pub market_type: u64,
}

impl CrystalMarketParams {
    pub fn validate(&self) -> Result<()> {
        address(&self.market_address)?;
        if !self.instrument.as_str().starts_with("CRYSTAL.")
            || self.base_decimals > 38
            || self.quote_decimals > 38
            || self.scale_factor == 0
            || self.tick_size == 0
            || self.max_price == 0
            || self.max_price >= (1u128 << 80)
        {
            return Err(error("invalid Crystal market parameters"));
        }
        Ok(())
    }

    pub fn raw_price(&self, price: f64) -> Result<u128> {
        self.validate()?;
        let raw = scaled(
            price,
            BigUint::from(self.scale_factor) * ten(self.quote_decimals),
            ten(self.base_decimals),
        )?;
        if raw == 0 || raw >= self.max_price || raw % self.tick_size != 0 {
            return Err(error("Crystal price is outside bounds or off tick"));
        }
        if self.market_type != 0 {
            let ticks = raw / self.tick_size;
            let digits = ticks.to_string().len();
            if digits > 5 && ticks % 10u128.pow((digits - 5) as u32) != 0 {
                return Err(error("Crystal price exceeds five significant figures"));
            }
        }
        Ok(raw)
    }

    pub fn raw_base(&self, quantity: f64) -> Result<u128> {
        self.validate()?;
        let value = scaled(quantity, ten(self.base_decimals), BigUint::from(1u8))?;
        if value == 0 || value >= (1u128 << 112) {
            return Err(error("Crystal size exceeds uint112 or is zero"));
        }
        Ok(value)
    }

    pub fn resting_size(&self, side: Side, price: u128, base: u128) -> Result<u128> {
        let numerator = BigUint::from(base) * BigUint::from(price);
        let scale = BigUint::from(self.scale_factor);
        let quote = (&numerator / &scale)
            .to_u128()
            .ok_or_else(|| error("quote size overflow"))?;
        if quote < self.min_size {
            return Err(error("Crystal order is below minimum quote size"));
        }
        if side == Side::Buy && !(&numerator % scale).is_zero() {
            return Err(error(
                "buy quantity is not representable in quote collateral units",
            ));
        }
        let size = if side == Side::Buy { quote } else { base };
        if size == 0 || size >= (1u128 << 112) {
            return Err(error("Crystal collateral exceeds uint112"));
        }
        Ok(size)
    }

    pub(crate) fn price(&self, raw: u128) -> f64 {
        raw as f64 / self.scale_factor as f64
            * 10f64.powi(self.base_decimals as i32 - self.quote_decimals as i32)
    }
    pub(crate) fn base(&self, raw: u128) -> f64 {
        raw as f64 / 10f64.powi(self.base_decimals as i32)
    }
    pub(crate) fn quote(&self, raw: u128) -> f64 {
        raw as f64 / 10f64.powi(self.quote_decimals as i32)
    }
}

fn ten(decimals: u8) -> BigUint {
    BigUint::from(10u8).pow(decimals as u32)
}

// Convert the decimal at 15 significant digits, not a rounded f64 product.
// Arithmetic such as rounding to a tick leaves noise past that point
// (0.020854 arrives as 0.020853999999999998), which the shortest decimal
// representation keeps; 15 digits drops it without changing any value an f64
// can carry exactly. Reject fractional raw units instead of silently changing
// order intent.
fn scaled(value: f64, numerator: BigUint, denominator: BigUint) -> Result<u128> {
    if !value.is_finite() || value <= 0.0 {
        return Err(error("price and quantity must be positive and finite"));
    }
    let text = format!("{value:.14e}");
    let (mantissa, exponent) = text
        .split_once(['e', 'E'])
        .map_or((text.as_str(), 0), |(m, e)| (m, e.parse::<i32>().unwrap()));
    let fractional = mantissa.split_once('.').map_or(0, |(_, f)| f.len() as i32);
    let digits = mantissa.replace('.', "");
    let mut top = digits
        .parse::<BigUint>()
        .map_err(|_| error("invalid decimal"))?
        * numerator;
    let mut bottom = denominator;
    let shift = exponent - fractional;
    if shift >= 0 {
        top *= BigUint::from(10u8).pow(shift as u32);
    } else {
        bottom *= BigUint::from(10u8).pow((-shift) as u32);
    }
    if !(&top % &bottom).is_zero() {
        return Err(error("value is not an exact token or price unit"));
    }
    (top / bottom)
        .to_u128()
        .ok_or_else(|| error("raw value exceeds u128"))
}

/// Explicit raw-unit contract calls. user=0 acts as the signing account.
/// Only deposited balances or wallet balances are used; never router slot 0.
pub enum CrystalCall {
    Limit {
        side: Side,
        price: u128,
        size: u128,
        cloid: u16,
    },
    Ioc {
        side: Side,
        price: u128,
        base_size: u128,
    },
    Cancel {
        cloid: u16,
    },
    Replace {
        cloid: u16,
        price: u128,
        size: u128,
    },
}

impl CrystalCall {
    pub fn encode(&self, market: &str, deposited_balances: bool) -> Result<Vec<u8>> {
        let market = address(market)?;
        let internal = u128::from(deposited_balances);
        let zero = uint(0);
        let check_cloid = |id: u16| {
            if (1..=1023).contains(&id) {
                Ok(id as u128)
            } else {
                Err(error("cloid must be 1..1023"))
            }
        };
        Ok(match *self {
            Self::Limit {
                side,
                price,
                size,
                cloid,
            } => call(
                "limitOrder(address,bool,uint256,uint256,uint256,address)",
                &[
                    market,
                    uint(u128::from(side == Side::Buy)),
                    uint((check_cloid(cloid)? << 44) | (internal << 60)),
                    uint(price),
                    uint(size),
                    zero,
                ],
            ),
            Self::Ioc {
                side,
                price,
                base_size,
            } => call(
                "marketOrder(address,bool,bool,uint256,uint256,uint256,uint256,address,address)",
                // Exact output for buys, exact input for sells: size is always base.
                // STP=2 cancels the taker; it cannot cancel another tracked maker.
                &[
                    market,
                    uint(u128::from(side == Side::Buy)),
                    uint(u128::from(side == Side::Sell)),
                    uint((2u128 << 56) | (internal << 68)),
                    zero,
                    uint(base_size),
                    uint(price),
                    zero,
                    zero,
                ],
            ),
            Self::Cancel { cloid } => call(
                "cancelOrder(address,uint256,uint256,uint256,address)",
                &[
                    market,
                    uint(internal << 48),
                    zero,
                    uint(check_cloid(cloid)?),
                    zero,
                ],
            ),
            Self::Replace { cloid, price, size } => call(
                "replaceOrder(address,uint256,uint256,uint256,uint256,uint256,address,address)",
                &[
                    market,
                    uint(internal << 60),
                    zero,
                    uint(check_cloid(cloid)?),
                    uint(price),
                    uint(size),
                    zero,
                    zero,
                ],
            ),
        })
    }
}
