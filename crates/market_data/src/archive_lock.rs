//! One writer per archive tree.
//!
//! Recording and a backfill that both point `MARKET_DATA_ROOT` at the same venue
//! race: they publish the same windows, and the loser reports "the existing
//! file has different rows" long after the real mistake, which reads like
//! corrupted data rather than a second process. The sanctioned backfill path
//! avoids this by writing to its own staging root and promoting afterwards,
//! but nothing enforced that -- a binary pointed at the live tree simply wrote
//! there.
//!
//! An exclusive `flock` on the venue directory makes the discipline binding.
//! It also covers what staging cannot: a duplicate recording of one venue, which
//! shares the live tree by definition.
use crate::process_lock::{self, LockError};
use anyhow::{Context, Result, bail};
use std::{
    fs::{self, File},
    path::Path,
};

const LOCK_FILE: &str = ".writer.lock";

/// Claim `dir` for this process, failing if another writer already holds it.
///
/// Call once at startup, after the archive root is resolved, and never from a
/// path that runs again (such as a config reload): a second claim from this
/// process conflicts with its own lock. Readers and replay never call this:
/// the lock is about who may publish.
pub fn claim(dir: &Path) -> Result<()> {
    process_lock::hold_for_process(acquire(dir)?)
}

/// Claim one category of a venue that records each category in its own
/// process, such as Binance spot beside Binance USD-M.
///
/// Takes the venue lock shared, so category writers coexist while a
/// whole-venue writer ([`claim`]) still conflicts with all of them, and the
/// category directory exclusively, so a second writer of the category fails.
/// Call once at startup per category this process records.
pub fn claim_category(venue_dir: &Path, category: &str) -> Result<()> {
    process_lock::hold_for_process(acquire_shared(venue_dir)?)?;
    process_lock::hold_for_process(acquire(&venue_dir.join(category))?)
}

fn acquire_shared(dir: &Path) -> Result<File> {
    fs::create_dir_all(dir).with_context(|| format!("failed to create {}", dir.display()))?;
    match process_lock::try_shared(&dir.join(LOCK_FILE)) {
        Ok(file) => Ok(file),
        Err(LockError::Other(error)) => Err(error),
        Err(LockError::Held { holder }) => bail!(
            "{} is being written whole by {holder}, so no category of it can be recorded \
             beside it. Stop that writer first.",
            dir.display(),
        ),
    }
}

/// Take the lock and return the open file. The caller decides how long it
/// lives; [`claim`] keeps it for the process.
fn acquire(dir: &Path) -> Result<File> {
    fs::create_dir_all(dir).with_context(|| format!("failed to create {}", dir.display()))?;
    match process_lock::try_exclusive(&dir.join(LOCK_FILE)) {
        Ok(file) => Ok(file),
        Err(LockError::Other(error)) => Err(error),
        Err(LockError::Held { holder }) => bail!(
            "{} is already being written by {holder}. Two writers on one archive publish the \
             same windows and corrupt each other. Run a backfill against its own staging root \
             and promote it afterwards, or stop the other writer first.",
            dir.display(),
        ),
    }
}

#[cfg(test)]
#[path = "archive_lock_tests.rs"]
mod tests;
