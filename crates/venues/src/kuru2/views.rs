//! The OrderBook views both halves of KURU2 read, and what their return data
//! means.
//!
//! Recording reads them to check its configured scales against the chain; order
//! entry reads them to learn the scales in the first place. The two use
//! different RPC clients (one async, one blocking), so the call itself cannot
//! be shared — but the signatures and the word layout they return can, and
//! must be: a field read from the wrong slot gives a plausible-looking scale
//! that silently misprices every order and every archived row.

/// `getMarketParams()`; [`MarketParams`] names the four words it returns.
pub const GET_MARKET_PARAMS: &str = "getMarketParams()";
pub const QUOTE_TOKEN_DECIMALS: &str = "quoteTokenDecimals()";
pub const BASE_SIZE_MULTIPLIER: &str = "baseSizeMultiplier()";
pub const PASSIVE_SPREAD_TICKS: &str = "passiveSpreadTicks()";
pub const MARKET_STATE: &str = "marketState()";
pub const ACCOUNT_CORE: &str = "accountCore()";
pub const GET_ORDER_ID: &str = "getOrderId(uint40,uint8)";
pub const GET_L2_BOOK: &str = "getL2Book(uint256)";

/// A market's scales, as `getMarketParams()` reports them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MarketParams {
    pub price_precision: u128,
    pub size_precision: u128,
    pub tick_size: u128,
    pub min_quote_notional: u128,
}

impl MarketParams {
    /// Decode `getMarketParams()`'s return data, given a reader for one word.
    /// The caller supplies the reader because each crate already has one that
    /// reports errors its own way.
    pub fn decode<E>(mut word: impl FnMut(usize) -> Result<u128, E>) -> Result<Self, E> {
        Ok(Self {
            price_precision: word(0)?,
            size_precision: word(1)?,
            tick_size: word(2)?,
            min_quote_notional: word(3)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The layout is positional, so pin it: a reordering here would misprice
    /// every order and every archived row without any other symptom.
    #[test]
    fn market_params_read_their_words_in_order() {
        let params = MarketParams::decode(|index| Ok::<_, ()>(index as u128 * 10)).unwrap();
        assert_eq!(
            params,
            MarketParams {
                price_precision: 0,
                size_precision: 10,
                tick_size: 20,
                min_quote_notional: 30,
            }
        );
    }
}
