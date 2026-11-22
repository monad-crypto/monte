//! KURU (v1) market definitions: what an OrderBook trades, read from its
//! `getMarketParams()` view, and the instrument ID every installation gives
//! it.
//!
//! A host names a market by its OrderBook address. Everything else is read
//! from the chain: the scales, the base and quote token addresses and
//! decimals from `getMarketParams()`, and each token's own `symbol()`.
//!
//! The naming rule is KURU2's: base token symbol, quote token symbol, each
//! uppercased with only ASCII letters and digits kept, so `XAUt0`/`USDC` is
//! `XAUT0USDC`. The zero base token is the chain's native token, `MON`. A
//! test pins that it reproduces every market recorded before the rule
//! existed.
//!
//! Recorded sizes are `sizeRaw / sizePrecision`, which order entry treats as
//! base units (it scales a sell's size by `sizePrecision` and its minimum
//! proceeds by the quote token's decimals), so a KURU market has no quantity
//! multiplier.

use crate::evm::hex::{address_hex, parse_contract_address};
use crate::evm::market_definition::{
    MarketKind, Token, ViewCall, fetch_token, symbol_part, view, word_address, word_u128,
};
use serde::{Deserialize, Serialize};

/// The instrument ID prefix the naming rule writes, as the archive holds it.
pub const VENUE: &str = "KURU";
/// The venue ID in code and output. Archived `KURU` names read as `KURU1`;
/// see `algo_mm_core::RENAMED_VENUES`.
pub const CURRENT_VENUE: &str = "KURU1";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;
pub const GET_MARKET_PARAMS: &str = "getMarketParams()";

/// Everything needed to read one KURU market's recording, as the chain
/// described it when the market was resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `KURU.<symbol>`.
    pub instrument: String,
    /// The OrderBook, lowercase hex.
    pub market_address: String,
    pub kind: MarketKind,
    /// The base token's symbol as it spells it, or `MON`.
    pub base: String,
    /// The base token's address; zero for the native token.
    pub base_token: String,
    pub quote: String,
    pub quote_token: String,
    pub base_decimals: u32,
    pub quote_decimals: u32,
    /// Raw price units per quote unit per base unit.
    pub price_precision: u64,
    /// Raw size units per base unit. Decimal string: it is a `uint96`.
    pub size_precision: String,
    /// Raw price units per tick.
    pub tick_size: u64,
    /// The least and most raw size units an order may be. Decimal strings.
    /// Absent from segments recorded before they were written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_size: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_size: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// A market's `getMarketParams()`: the words recording and naming read, of
/// the eleven it returns; not the two fee rates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MarketParams {
    pub price_precision: u128,
    pub size_precision: u128,
    pub base_token: [u8; 20],
    pub base_decimals: u128,
    pub quote_token: [u8; 20],
    pub quote_decimals: u128,
    pub tick_size: u128,
    pub min_size: u128,
    pub max_size: u128,
}

impl MarketParams {
    /// Decode `getMarketParams()`'s return data: `pricePrecision`,
    /// `sizePrecision`, `baseAssetAddress`, `baseAssetDecimals`,
    /// `quoteAssetAddress`, `quoteAssetDecimals`, `tickSize`, then the
    /// minimum and maximum sizes and the two fee rates.
    pub fn decode(data: &[u8]) -> Result<Self, String> {
        if data.len() < 11 * 32 {
            return Err(format!(
                "getMarketParams returned {} bytes, not 11 words",
                data.len()
            ));
        }
        let word = |index, field| word_u128(data, index, field);
        Ok(Self {
            price_precision: word(0, "pricePrecision")?,
            size_precision: word(1, "sizePrecision")?,
            base_token: word_address(data, 2, "baseAssetAddress")?,
            base_decimals: word(3, "baseAssetDecimals")?,
            quote_token: word_address(data, 4, "quoteAssetAddress")?,
            quote_decimals: word(5, "quoteAssetDecimals")?,
            tick_size: word(6, "tickSize")?,
            min_size: word(7, "minSize")?,
            max_size: word(8, "maxSize")?,
        })
    }
}

/// What the chain reports for one market.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainMarket {
    pub params: MarketParams,
    pub base: Token,
    pub quote: Token,
}

/// The definition of the market at `market_address` from what the chain
/// reports for it.
pub fn resolve(market_address: &str, chain: &ChainMarket) -> Result<MarketDefinition, String> {
    let address = address_hex(
        &parse_contract_address(market_address)
            .map_err(|error| format!("KURU market address {market_address:?}: {error}"))?,
    );
    let params = &chain.params;
    // The OrderBook's own view of its tokens must agree with the tokens.
    for (side, token, decimals) in [
        ("base", &chain.base, params.base_decimals),
        ("quote", &chain.quote, params.quote_decimals),
    ] {
        if decimals != u128::from(token.decimals) {
            return Err(format!(
                "KURU {address}: {side} decimals {decimals} but {} has {}",
                token.symbol, token.decimals
            ));
        }
    }
    let price_precision = u64::try_from(params.price_precision)
        .ok()
        .filter(|precision| *precision > 0)
        .ok_or_else(|| {
            format!(
                "KURU {address} has price precision {}",
                params.price_precision
            )
        })?;
    let tick_size = u64::try_from(params.tick_size)
        .ok()
        .filter(|tick| *tick > 0)
        .ok_or_else(|| format!("KURU {address} has tick size {}", params.tick_size))?;
    // A raw size unit must be a whole number of base atoms.
    let base_atoms = 10u128
        .checked_pow(chain.base.decimals)
        .ok_or_else(|| format!("KURU {address} base has too many decimals"))?;
    if params.size_precision == 0 || base_atoms % params.size_precision != 0 {
        return Err(format!(
            "KURU {address}: size precision {} does not divide 10^{}",
            params.size_precision, chain.base.decimals
        ));
    }
    let symbol = format!(
        "{}{}",
        symbol_part(VENUE, &chain.base.symbol)?,
        symbol_part(VENUE, &chain.quote.symbol)?
    );
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{VENUE}.{symbol}"),
        market_address: address,
        kind: MarketKind::Spot,
        base: chain.base.symbol.clone(),
        base_token: chain.base.address.clone(),
        quote: chain.quote.symbol.clone(),
        quote_token: chain.quote.address.clone(),
        base_decimals: chain.base.decimals,
        quote_decimals: chain.quote.decimals,
        price_precision,
        size_precision: params.size_precision.to_string(),
        tick_size,
        min_size: Some(params.min_size.to_string()),
        max_size: Some(params.max_size.to_string()),
    })
}

/// Read what the chain reports for the market at `market_address`. An
/// address with no OrderBook (none deployed, or not yet at the block `call`
/// reads) is refused.
pub async fn fetch_chain_market(
    call: &impl ViewCall,
    market_address: &str,
) -> Result<ChainMarket, String> {
    let data = view(call, market_address, GET_MARKET_PARAMS, &[]).await?;
    if data.is_empty() {
        return Err(format!("no KURU OrderBook at {market_address}"));
    }
    let params = MarketParams::decode(&data)?;
    Ok(ChainMarket {
        base: fetch_token(call, params.base_token).await?,
        quote: fetch_token(call, params.quote_token).await?,
        params,
    })
}

/// Look the market at `market_address` up and resolve it.
pub async fn fetch_definition(
    call: &impl ViewCall,
    market_address: &str,
) -> Result<MarketDefinition, String> {
    resolve(
        market_address,
        &fetch_chain_market(call, market_address).await?,
    )
}

#[cfg(test)]
#[path = "definition_tests.rs"]
mod tests;
