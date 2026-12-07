//! The signing key a live strategy trades with.
//!
//! Every strategy gets its own key, named the same on every venue, in its own
//! `--secrets-env` file. There is no fallback to a shared or venue-wide key:
//! two strategies on one wallet race for nonces and net their positions into
//! one balance, so neither knows what it holds. A strategy trading several
//! venues has one key per venue, each named by the venue's `private_key_env`,
//! for the same reason.

use crate::evm::signer::EvmLocalSigner;
use sha2::{Digest, Sha256};
use std::env;

pub const STRATEGY_PRIVATE_KEY: &str = "STRATEGY_PRIVATE_KEY";

/// This strategy's private key, from `STRATEGY_PRIVATE_KEY`.
pub fn from_env() -> Result<String, String> {
    from_env_named(STRATEGY_PRIVATE_KEY)
}

/// A venue's private key, from the environment variable `name`: the venue's
/// `private_key_env`, which a strategy trading several venues sets on each.
pub fn from_env_named(name: &str) -> Result<String, String> {
    env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            format!("{name} is not set; put this strategy's own key in its --secrets-env file")
        })
}

/// The `0x`-prefixed, lowercase address a private key signs as.
pub fn address(private_key_hex: &str) -> Result<String, String> {
    EvmLocalSigner::from_private_key_hex(private_key_hex)
        .map(|signer| signer.address_hex())
        .map_err(|error| error.to_string())
}

/// Deterministic, non-secret 16-hex-char SHA-256 fingerprint of an exchange API
/// key, safe to use in wallet lock filenames and telemetry labels.
pub fn api_key_fingerprint(api_key: &str) -> String {
    let digest = Sha256::digest(api_key.trim().as_bytes());
    hex::encode(&digest[..8])
}
