//! Shared concentrated-liquidity (Uniswap v3 and v4) naming, math, ABI, and
//! on-chain order entry on Monad.
//!
//! Naming rule: `<VENUE>.<chain ID>.<BASE><QUOTE>_<fee>`. Quote priority has
//! two tiers: USD stables (`USDC`, `AUSD`, `USDT`, `USDT0`) above `MON`
//! (native and WMON), above everything else. When `currency0` has strictly
//! higher quote priority than `currency1`, `currency1` is named first as the
//! base and both the book and order entry invert the pool's price.

pub mod abi;
pub mod balances;
pub mod live;
pub mod math;
mod reconcile;
pub mod venue;

#[cfg(test)]
mod tests;

use crate::evm::market_definition::{NATIVE_SYMBOL, Token, symbol_part};

/// Monad mainnet's chain ID.
pub const MONAD_CHAIN_ID: u64 = 143;

/// The chain's wrapped native token, WMON, named for the native token, as
/// Crystal names it: a WMON pool and a native MON pool trade the same thing.
pub const MONAD_WRAPPED_NATIVE: &str = "0x3bd359c1119da7da1d913d1c4d2b7c461115433a";

/// Refuse a chain whose tokens this rule cannot name. Naming knows Monad's
/// native token (`MON`, the zero address and WMON) and nothing else's, so a
/// pool on another chain would name its native token wrongly.
pub fn ensure_known_chain(venue: &str, chain_id: u64) -> Result<(), String> {
    if chain_id == MONAD_CHAIN_ID {
        return Ok(());
    }
    Err(format!(
        "{venue} on chain {chain_id} is not supported: only Monad ({MONAD_CHAIN_ID}) has its \
         native token and deployments known"
    ))
}

/// Highest-priority quote currencies (USD stables).
const STABLE_QUOTE_CURRENCIES: &[&str] = &["USDC", "AUSD", "USDT", "USDT0"];

/// Quote currency priority tier:
/// - Tier 2: USD stablecoins (`USDC`, `AUSD`, `USDT`, `USDT0`)
/// - Tier 1: chain native (`MON`, including `WMON`)
/// - Tier 0: everything else
///
/// A pool is inverted when `currency0` has strictly higher quote priority than
/// `currency1`, so `MON/USDC` stays `MONUSDC`, `USDC/MON` inverts to `MONUSDC`,
/// `MON/MEME` inverts to `MEMEMON`, and same-tier pairs (`USDC/USDT0`) stay in
/// pool key order.
fn quote_priority(part: &str) -> u8 {
    if STABLE_QUOTE_CURRENCIES.contains(&part) {
        2
    } else if part == NATIVE_SYMBOL {
        1
    } else {
        0
    }
}

/// What a pool's two currencies are called.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PairName {
    /// The base's display name: its symbol, or `MON`.
    pub base: String,
    pub quote: String,
    /// The instrument ID: `<venue>.<chain ID>.<BASE><QUOTE>_<fee>`.
    pub instrument: String,
    /// `currency0` has higher quote priority than `currency1`, so `currency1`
    /// is the named base. The pool's own price is then base per quote, so the
    /// book and order entry invert it.
    pub inverted: bool,
}

/// The name a token goes by.
fn display_symbol(address: &str, symbol: &str) -> String {
    if address.eq_ignore_ascii_case(MONAD_WRAPPED_NATIVE) {
        NATIVE_SYMBOL.to_owned()
    } else {
        symbol.to_owned()
    }
}

/// The name a token goes by.
fn display(token: &Token) -> String {
    display_symbol(&token.address, &token.symbol)
}

/// Whether a pair of tokens in pool key order `(token0, token1)` is inverted
/// by the 2-tier quote priority rule.
pub(crate) fn is_inverted_symbols(
    venue: &str,
    addr0: &str,
    sym0: &str,
    addr1: &str,
    sym1: &str,
) -> Result<bool, String> {
    let left = display_symbol(addr0, sym0);
    let right = display_symbol(addr1, sym1);
    let left_part = symbol_part(venue, &left)?;
    let right_part = symbol_part(venue, &right)?;
    Ok(quote_priority(&left_part) > quote_priority(&right_part))
}

/// The name of `pool` on `venue` on chain `chain_id`, trading `currency0`
/// against `currency1` at `fee` pips.
///
/// Uniswap v3 still refuses an inverted pool: its recorder has not been
/// taught to flip the book. Uniswap v4 uses [`orient_pair`].
pub fn pair_name(
    venue: &str,
    chain_id: u64,
    pool: &str,
    currency0: &Token,
    currency1: &Token,
    fee: u32,
) -> Result<PairName, String> {
    let name = orient_pair(venue, chain_id, currency0, currency1, fee)?;
    if name.inverted {
        let base = &name.base;
        let quote = &name.quote;
        return Err(format!(
            "{venue} pool {pool} trades {base} for {quote}, which would name it the wrong \
             way round; a pool whose base would be currency1 is not recorded"
        ));
    }
    Ok(name)
}

/// The same name as [`pair_name`], including a pool whose base is `currency1`.
pub fn orient_pair(
    venue: &str,
    chain_id: u64,
    currency0: &Token,
    currency1: &Token,
    fee: u32,
) -> Result<PairName, String> {
    ensure_known_chain(venue, chain_id)?;
    let left = display(currency0);
    let right = display(currency1);
    let left_part = symbol_part(venue, &left)?;
    let right_part = symbol_part(venue, &right)?;
    let inverted = quote_priority(&left_part) > quote_priority(&right_part);
    let (base, quote, base_part, quote_part) = if inverted {
        (right, left, right_part, left_part)
    } else {
        (left, right, left_part, right_part)
    };
    Ok(PairName {
        instrument: format!("{venue}.{chain_id}.{base_part}{quote_part}_{fee}"),
        base,
        quote,
        inverted,
    })
}
