//! The signing key a live strategy trades with.
//!
//! Every strategy gets its own key, named the same on every venue, in its own
//! `--secrets-env` file. There is no fallback to a shared or venue-wide key:
//! two strategies on one wallet race for nonces and net their positions into
//! one balance, so neither knows what it holds.

use crate::evm::signer::EvmLocalSigner;
use std::env;

pub const STRATEGY_PRIVATE_KEY: &str = "STRATEGY_PRIVATE_KEY";

/// This strategy's private key, from `STRATEGY_PRIVATE_KEY`.
pub fn from_env() -> Result<String, String> {
    env::var(STRATEGY_PRIVATE_KEY)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            format!(
                "{STRATEGY_PRIVATE_KEY} is not set; put this strategy's own key in its \
                 --secrets-env file"
            )
        })
}

/// The `0x`-prefixed, lowercase address a private key signs as.
pub fn address(private_key_hex: &str) -> Result<String, String> {
    EvmLocalSigner::from_private_key_hex(private_key_hex)
        .map(|signer| signer.address_hex())
        .map_err(|error| error.to_string())
}
