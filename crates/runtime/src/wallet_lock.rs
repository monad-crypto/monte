//! One live strategy per wallet.
//!
//! Each strategy trades with its own key (`STRATEGY_PRIVATE_KEY`). A second
//! strategy started with the same key would race the first for nonces and net
//! both positions into one balance, so a live venue claims an exclusive lock on
//! its signer address before it trades, and refuses to start if another
//! process holds it.

use crate::RuntimeBuildError;
use algo_mm_market_data::process_lock::{self, LockError};
use std::{
    env, fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

/// Overrides where wallet locks live.
pub const WALLET_LOCK_DIR_ENV: &str = "ALGO_MM_WALLET_LOCK_DIR";
const DEFAULT_WALLET_LOCK_DIR: &str = "/run/lock/algo-mm-wallets";

/// Claim `address` for this process until it exits.
///
/// Call once per process, when the live venue is built: a second claim from
/// this process conflicts with its own lock.
pub fn claim(address: &str) -> Result<(), RuntimeBuildError> {
    let dir = env::var_os(WALLET_LOCK_DIR_ENV)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_WALLET_LOCK_DIR));
    let file = acquire(&dir, address)?;
    process_lock::hold_for_process(file)
        .map_err(|error| RuntimeBuildError::Venue(format!("wallet lock: {error:#}")))
}

fn acquire(dir: &Path, address: &str) -> Result<fs::File, RuntimeBuildError> {
    if !dir.exists() {
        fs::create_dir_all(dir).map_err(|error| {
            RuntimeBuildError::Venue(format!(
                "wallet lock: failed to create {}: {error}",
                dir.display()
            ))
        })?;
        // Strategy services run as different users; let each create its own
        // lock files, as /run/lock itself does.
        let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o1777));
    }
    let address = address.to_ascii_lowercase();
    match process_lock::try_exclusive(&dir.join(format!("{address}.lock"))) {
        Ok(file) => Ok(file),
        Err(LockError::Other(error)) => {
            Err(RuntimeBuildError::Venue(format!("wallet lock: {error:#}")))
        }
        Err(LockError::Held { holder }) => Err(RuntimeBuildError::Venue(format!(
            "wallet {address} is already trading under {holder}. Each strategy needs its own \
             STRATEGY_PRIVATE_KEY; give this one a separate wallet or stop the other first."
        ))),
    }
}
