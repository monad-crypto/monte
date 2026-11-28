//! What the on-chain worker venues (Crystal, Perpl) take from the environment
//! (the `--secrets-env` file):
//!
//! - `RPC_URL`
//! - `STRATEGY_PRIVATE_KEY`, or the venue's `private_key_env`: this
//!   strategy's own key. The venue stops if the
//!   account's nonce moves under it, and startup refuses a wallet another live
//!   strategy holds.
//! - Optional `MAX_FEE_PER_GAS_WEI` and `MAX_PRIORITY_FEE_PER_GAS_WEI`; an unset
//!   one follows the network gas price (see `algo_mm_venues::evm::fees`).

use crate::RuntimeBuildError;
use algo_mm_venues::evm::fees::{self, FeeCaps};
use algo_mm_venues::strategy_key;
use std::time::Duration;

/// How long a sent transaction may go unconfirmed before the venue stops.
pub(crate) const DEFAULT_PENDING_TIMEOUT: Duration = Duration::from_secs(30);
/// A cancel whose send got no receipt can take up to the pending timeout to
/// resolve, so graceful shutdown waits that long.
pub(crate) const DEFAULT_SHUTDOWN_GRACE: Duration = DEFAULT_PENDING_TIMEOUT;

/// Deliberately no `Debug`: it holds the signing key.
pub(crate) struct OnchainSecrets {
    pub(crate) rpc_url: String,
    pub(crate) private_key_hex: String,
    pub(crate) fees: FeeCaps,
}

impl OnchainSecrets {
    /// Read the secrets, with the key from `key_env`, and claim the key's
    /// wallet for this strategy. `venue` names the venue in errors.
    pub(crate) fn claim(venue: &str, key_env: &str) -> Result<Self, RuntimeBuildError> {
        let secret_error = |error: String| RuntimeBuildError::Venue(format!("{venue}: {error}"));
        let secrets = Self {
            rpc_url: fees::rpc_url_from_env(venue)
                .map_err(|error| secret_error(error.to_string()))?,
            private_key_hex: strategy_key::from_env_named(key_env).map_err(secret_error)?,
            fees: FeeCaps::from_env(venue).map_err(|error| secret_error(error.to_string()))?,
        };
        let address = strategy_key::address(&secrets.private_key_hex).map_err(secret_error)?;
        crate::wallet_lock::claim(&address)?;
        Ok(secrets)
    }
}

pub(crate) fn pending_timeout(secs: Option<u64>) -> Duration {
    secs.map_or(DEFAULT_PENDING_TIMEOUT, Duration::from_secs)
}

pub(crate) fn shutdown_grace(secs: Option<u64>) -> Duration {
    secs.map_or(DEFAULT_SHUTDOWN_GRACE, Duration::from_secs)
}
