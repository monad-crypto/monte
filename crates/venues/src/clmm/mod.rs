//! Shared concentrated-liquidity (Uniswap v3 and v4) naming, math, ABI, and
//! on-chain order entry on Monad.
//!
//! Naming rule: `<VENUE>.<chain ID>.<BASE><QUOTE>_<fee>`. The base is the
//! non-quote currency. When that currency is `currency1`, the name still
//! puts it first and the book inverts the pool's price.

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

/// Currencies a pair is quoted in. A pool with one of these as `currency0`
/// and a non-quote as `currency1` is named with the non-quote as the base.
const QUOTE_CURRENCIES: &[&str] = &["USDC", "AUSD", "USDT", "USDT0"];

/// What a pool's two currencies are called.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PairName {
    /// The base's display name: its symbol, or `MON`.
    pub base: String,
    pub quote: String,
    /// The instrument ID: `<venue>.<chain ID>.<BASE><QUOTE>_<fee>`.
    pub instrument: String,
    /// `currency0` is a quote currency and `currency1` is the base. The pool's
    /// own price is then base per quote, so the book inverts it.
    pub inverted: bool,
}

/// The name a token goes by.
fn display(token: &Token) -> String {
    if token.address.eq_ignore_ascii_case(MONAD_WRAPPED_NATIVE) {
        NATIVE_SYMBOL.to_owned()
    } else {
        token.symbol.clone()
    }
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
    let inverted = QUOTE_CURRENCIES.contains(&left_part.as_str())
        && !QUOTE_CURRENCIES.contains(&right_part.as_str());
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
