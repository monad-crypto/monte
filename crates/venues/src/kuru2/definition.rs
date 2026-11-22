//! KURU2 market definitions: what an OrderBook proxy trades, read from its
//! views, and the instrument ID every installation gives it.
//!
//! A host names a market by its OrderBook address. Everything else is read
//! from the chain: the scales and minimum order value from
//! `getMarketParams`, `baseSizeMultiplier`, and `passiveSpreadTicks`, and the
//! tokens from `baseToken` and `quoteToken`, with their own `symbol()` and
//! `decimals()`.
//!
//! The naming rule is base token symbol, quote token symbol, each uppercased
//! with only ASCII letters and digits kept: `XAUt0`/`USDC` is `XAUT0USDC`.
//! The zero base token is the chain's native token, `MON`. Token symbols are
//! chosen by whoever deploys the token, so the rule names markets the way
//! the venue's own tokens do; a test pins that it reproduces every market
//! recorded before the rule existed.

use crate::evm::hex::{address_hex, parse_contract_address};
use crate::evm::market_definition::{
    MarketKind, Token, ViewCall, fetch_token, symbol_part, view, word_address, word_u128,
};
use crate::kuru2::views::{self, MarketParams};
use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "KURU2";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Everything needed to read one KURU2 market's recording, as the chain
/// described it when the market was resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `KURU2.<symbol>`.
    pub instrument: String,
    /// The OrderBook proxy, lowercase hex.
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
    /// Ticks between a passive band's bid and ask.
    pub passive_spread_ticks: u64,
    /// Quote atoms an order must be worth at least. Decimal string: it is a
    /// `uint256`. Absent from segments recorded before it was written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_quote_notional: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// What the chain reports for one market.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainMarket {
    pub params: MarketParams,
    pub base_size_multiplier: u128,
    pub passive_spread_ticks: u128,
    pub base: Token,
    pub quote: Token,
}

/// The definition of the market at `market_address` from what the chain
/// reports for it.
pub fn resolve(market_address: &str, chain: &ChainMarket) -> Result<MarketDefinition, String> {
    let address = address_hex(
        &parse_contract_address(market_address)
            .map_err(|error| format!("KURU2 market address {market_address:?}: {error}"))?,
    );
    let params = &chain.params;
    let price_precision = u64::try_from(params.price_precision)
        .ok()
        .filter(|precision| *precision > 0)
        .ok_or_else(|| {
            format!(
                "KURU2 {address} has price precision {}",
                params.price_precision
            )
        })?;
    let tick_size = u64::try_from(params.tick_size)
        .ok()
        .filter(|tick| *tick > 0)
        .ok_or_else(|| format!("KURU2 {address} has tick size {}", params.tick_size))?;
    let passive_spread_ticks = u64::try_from(chain.passive_spread_ticks)
        .map_err(|_| format!("KURU2 {address} passive spread is too large"))?;
    // A raw size unit is `baseSizeMultiplier` base atoms, so a base unit is
    // `size_precision` raw units only if the two multiply to 10^decimals.
    let base_atoms = 10u128
        .checked_pow(chain.base.decimals)
        .ok_or_else(|| format!("KURU2 {address} base has too many decimals"))?;
    if params.size_precision == 0
        || chain
            .base_size_multiplier
            .checked_mul(params.size_precision)
            != Some(base_atoms)
    {
        return Err(format!(
            "KURU2 {address}: size precision {} times base size multiplier {} is not \
             10^{} base atoms",
            params.size_precision, chain.base_size_multiplier, chain.base.decimals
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
        passive_spread_ticks,
        min_quote_notional: Some(params.min_quote_notional.to_string()),
    })
}

/// Read what the chain reports for the market at `market_address`. A market
/// with no OrderBook there (none deployed, or not yet at the block `call`
/// reads) is refused.
pub async fn fetch_chain_market(
    call: &impl ViewCall,
    market_address: &str,
) -> Result<ChainMarket, String> {
    let to = market_address;
    let read = |signature: &'static str| view(call, to, signature, &[]);
    let data = read(views::GET_MARKET_PARAMS).await?;
    if data.is_empty() {
        return Err(format!("no KURU2 OrderBook at {market_address}"));
    }
    let params = MarketParams::decode(|index| word_u128(&data, index, "getMarketParams"))?;
    let base_size_multiplier = word_u128(
        &read(views::BASE_SIZE_MULTIPLIER).await?,
        0,
        "baseSizeMultiplier",
    )?;
    let passive_spread_ticks = word_u128(
        &read(views::PASSIVE_SPREAD_TICKS).await?,
        0,
        "passiveSpreadTicks",
    )?;
    let base = word_address(&read("baseToken()").await?, 0, "baseToken")?;
    let quote = word_address(&read("quoteToken()").await?, 0, "quoteToken")?;
    let quote = fetch_token(call, quote).await?;
    // The OrderBook's own view of its quote token's decimals must agree.
    let quote_decimals = word_u128(
        &read(views::QUOTE_TOKEN_DECIMALS).await?,
        0,
        "quoteTokenDecimals",
    )?;
    if quote_decimals != u128::from(quote.decimals) {
        return Err(format!(
            "KURU2 {market_address}: quoteTokenDecimals {quote_decimals} but {} has {}",
            quote.symbol, quote.decimals
        ));
    }
    Ok(ChainMarket {
        params,
        base_size_multiplier,
        passive_spread_ticks,
        base: fetch_token(call, base).await?,
        quote,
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
