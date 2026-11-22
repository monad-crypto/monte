//! Perpl market definitions: what a perpetual is, read from the exchange's
//! `getPerpetualInfo` and `getExchangeInfo`, and the instrument ID every
//! installation gives it.
//!
//! A host names a perpetual by its market ID (`perpId`). The exchange reports
//! its symbol, units, and status, and the collateral token every perpetual
//! settles in.
//!
//! The naming rule is the perpetual's base, the collateral token's symbol,
//! `P`: `MON` with AUSD collateral is `MONAUSDP`. Perpl lists an asset again
//! as a new perpetual when it changes the market's units, and keeps symbols
//! unique by suffixing the listing's version (`SOL_v2`). The version is not
//! part of the name: `SOL_v2` is `SOLAUSDP`, so a relisting keeps the name
//! its asset has always traded under. The listing it replaces is paused, and
//! a paused perpetual is refused, so it never takes the name; two live
//! listings of one asset are refused by the recorder as two markets with one
//! name. Parts keep only ASCII letters and digits, uppercased. A test pins
//! every market recorded before definitions.

use crate::evm::abi::uint_word;
use crate::evm::market_definition::{
    MarketKind, ViewCall, decode_string, fetch_token, symbol_part, view, word_address,
};
use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "PERPL";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;
/// `PerpStatusEnum`'s paused state, in which the exchange takes no orders.
pub const PAUSED: u64 = 0;
/// The `getPerpetualInfo` tuple field holding the `PerpStatusEnum`.
const STATUS_FIELD: usize = 22;
/// `getPerpetualInfo(perpId)`; [`decode_perpetual_info`] reads its return.
pub const GET_PERPETUAL_INFO: &str = "getPerpetualInfo(uint256)";
/// `getExchangeInfo()`, whose return data holds the collateral token's
/// decimals and address at these words.
pub const GET_EXCHANGE_INFO: &str = "getExchangeInfo()";
pub const EXCHANGE_INFO_COLLATERAL_DECIMALS: usize = 3;
pub const EXCHANGE_INFO_COLLATERAL_TOKEN: usize = 4;

/// Everything needed to read one Perpl market's recording, as the exchange
/// described it when the market was resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `PERPL.<symbol>`.
    pub instrument: String,
    /// The exchange's `perpId`.
    pub market_id: u64,
    pub kind: MarketKind,
    /// The perpetual's symbol as the exchange spells it, `SOL_v2`.
    pub perpetual_symbol: String,
    /// The asset, without the listing version: `SOL`.
    pub base: String,
    /// The collateral token's symbol.
    pub quote: String,
    /// Decimals of a price on the wire.
    pub price_decimals: u32,
    /// Decimals of a size (the lot) on the wire.
    pub size_decimals: u32,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// What the exchange reports for one perpetual.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainPerpetual {
    pub symbol: String,
    pub price_decimals: u32,
    pub lot_decimals: u32,
    /// The `PerpStatusEnum`; [`PAUSED`] takes no orders.
    pub status: u64,
}

/// The asset and listing version a perpetual symbol names: `SOL_v2` is
/// `("SOL", Some(2))`, `BTC` is `("BTC", None)`.
pub fn split_version(symbol: &str) -> (&str, Option<u32>) {
    symbol
        .rsplit_once('_')
        .and_then(|(base, suffix)| {
            let digits = suffix.strip_prefix(['v', 'V'])?;
            let version = digits.parse().ok()?;
            (!base.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
                .then_some((base, Some(version)))
        })
        .unwrap_or((symbol, None))
}

/// The definition of perpetual `market_id`, settled in `collateral`. A
/// paused perpetual is refused: it takes no orders, and naming it could give
/// a retired listing the name of the asset's live one.
pub fn resolve(
    market_id: u64,
    perpetual: &ChainPerpetual,
    collateral: &str,
) -> Result<MarketDefinition, String> {
    if perpetual.symbol.is_empty() {
        return Err(format!("Perpl lists no market {market_id}"));
    }
    if perpetual.status == PAUSED {
        return Err(format!(
            "Perpl market {market_id} ({}) is paused; a paused market is not recorded",
            perpetual.symbol
        ));
    }
    let (base, _version) = split_version(&perpetual.symbol);
    let symbol = format!(
        "{}{}P",
        symbol_part(VENUE, base)?,
        symbol_part(VENUE, collateral)?
    );
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{VENUE}.{symbol}"),
        market_id,
        kind: MarketKind::Perp,
        perpetual_symbol: perpetual.symbol.clone(),
        base: base.to_owned(),
        quote: collateral.to_owned(),
        price_decimals: perpetual.price_decimals,
        size_decimals: perpetual.lot_decimals,
    })
}

/// Decode `getPerpetualInfo`'s return: an offset to one tuple whose head
/// holds the name's and the symbol's offsets, then the fields in order, the
/// status among them.
pub fn decode_perpetual_info(data: &[u8]) -> Result<ChainPerpetual, String> {
    let at = |offset: usize, field: &str| -> Result<usize, String> {
        data.get(offset..offset + 32)
            .and_then(crate::evm::abi::word_to_u64)
            .and_then(|value| usize::try_from(value).ok())
            .ok_or_else(|| format!("getPerpetualInfo {field} is missing"))
    };
    let tuple = at(0, "tuple offset")?;
    let symbol_at = tuple + at(tuple + 32, "symbol offset")?;
    // The symbol is an ABI string at its offset within the tuple.
    let symbol = decode_string(
        &[
            &uint_word(32)[..],
            data.get(symbol_at..)
                .ok_or_else(|| "getPerpetualInfo symbol is missing".to_owned())?,
        ]
        .concat(),
    )?;
    let decimals = |index: usize, field: &str| -> Result<u32, String> {
        u32::try_from(at(tuple + 32 * index, field)?)
            .map_err(|_| format!("getPerpetualInfo {field} is too large"))
    };
    Ok(ChainPerpetual {
        symbol,
        price_decimals: decimals(2, "price decimals")?,
        lot_decimals: decimals(3, "lot decimals")?,
        status: data
            .get(tuple + 32 * STATUS_FIELD..tuple + 32 * (STATUS_FIELD + 1))
            .and_then(crate::evm::abi::word_to_u64)
            .ok_or_else(|| "getPerpetualInfo status is missing".to_owned())?,
    })
}

/// The collateral token's symbol, from `getExchangeInfo`'s token (word 4).
pub async fn fetch_collateral(call: &impl ViewCall, exchange: &str) -> Result<String, String> {
    let info = view(call, exchange, GET_EXCHANGE_INFO, &[]).await?;
    let token = word_address(
        &info,
        EXCHANGE_INFO_COLLATERAL_TOKEN,
        "getExchangeInfo collateral token",
    )
    .map_err(|error| format!("no Perpl exchange at {exchange}: {error}"))?;
    Ok(fetch_token(call, token).await?.symbol)
}

/// Read perpetual `market_id` from `exchange`. A market ID the exchange has
/// not listed reverts or reports an empty symbol, which is refused.
pub async fn fetch_perpetual(
    call: &impl ViewCall,
    exchange: &str,
    market_id: u64,
) -> Result<ChainPerpetual, String> {
    let data = view(
        call,
        exchange,
        GET_PERPETUAL_INFO,
        &[uint_word(u128::from(market_id))],
    )
    .await
    .map_err(|error| format!("Perpl lists no market {market_id}: {error}"))?;
    if data.is_empty() {
        return Err(format!("Perpl lists no market {market_id}"));
    }
    decode_perpetual_info(&data)
}

/// Look perpetual `market_id` up on `exchange`, whose collateral token is
/// `collateral`, and resolve it.
pub async fn fetch_definition(
    call: &impl ViewCall,
    exchange: &str,
    collateral: &str,
    market_id: u64,
) -> Result<MarketDefinition, String> {
    resolve(
        market_id,
        &fetch_perpetual(call, exchange, market_id).await?,
        collateral,
    )
}

/// [`fetch_definition`], except that a paused perpetual is `None` rather than
/// an error. A recorder skips it: one market paused for maintenance must not
/// stop the venue's other markets from recording, and skipping it still keeps
/// a retired, paused listing from taking its asset's name.
pub async fn fetch_definition_unless_paused(
    call: &impl ViewCall,
    exchange: &str,
    collateral: &str,
    market_id: u64,
) -> Result<Option<MarketDefinition>, String> {
    let perpetual = fetch_perpetual(call, exchange, market_id).await?;
    if perpetual.status == PAUSED && !perpetual.symbol.is_empty() {
        return Ok(None);
    }
    resolve(market_id, &perpetual, collateral).map(Some)
}

#[cfg(test)]
#[path = "definition_tests.rs"]
mod tests;
