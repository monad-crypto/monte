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
use zeroize::Zeroize;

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

/// RFC 2104 HMAC-SHA256 using `sha2::Sha256`, zeroizing key material before
/// returning. Shared by HMAC-SHA256 exchange signers (Binance, OKX).
pub(crate) fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut padded_key = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let digest = Sha256::digest(key);
        padded_key[..32].copy_from_slice(&digest);
    } else {
        padded_key[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= padded_key[i];
        opad[i] ^= padded_key[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(message);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let result: [u8; 32] = outer.finalize().into();
    padded_key.zeroize();
    ipad.zeroize();
    opad.zeroize();
    result
}
