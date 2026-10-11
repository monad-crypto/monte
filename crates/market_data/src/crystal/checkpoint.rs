//! Follow-mode resume point for each Crystal market.
//!
//! Stored as `{root}/crystal/checkpoint/{market_address}.json`, outside the
//! dated `.avro` layout so catalog scans and uploads ignore it. It records the
//! last block whose events are fully published, which can be far past the
//! newest snapshot now that snapshots follow `CRYSTAL_SNAPSHOT_INTERVAL_BLOCKS`.
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Checkpoint {
    last_published_block: u64,
}

fn checkpoint_path(root: &Path, market_address: &str) -> PathBuf {
    root.join("crystal")
        .join("checkpoint")
        .join(format!("{market_address}.json"))
}

/// Last fully published block for a market, or `None` before the first save.
pub(crate) fn load(root: &Path, market_address: &str) -> Result<Option<u64>> {
    let path = checkpoint_path(root, market_address);
    if !path.exists() {
        return Ok(None);
    }
    let raw = fs::read(&path).with_context(|| format!("failed to read {}", path.display()))?;
    let checkpoint: Checkpoint = serde_json::from_slice(&raw)
        .with_context(|| format!("failed to decode {}", path.display()))?;
    Ok(Some(checkpoint.last_published_block))
}

/// Atomically record that every event through `block` has been published.
pub(crate) fn save(root: &Path, market_address: &str, block: u64) -> Result<()> {
    let path = checkpoint_path(root, market_address);
    let parent = path.parent().context("checkpoint path has no parent")?;
    fs::create_dir_all(parent).with_context(|| format!("failed to create {}", parent.display()))?;
    let tmp = path.with_extension("json.tmp");
    let payload = serde_json::to_vec(&Checkpoint {
        last_published_block: block,
    })?;
    fs::write(&tmp, payload).with_context(|| format!("failed to write {}", tmp.display()))?;
    fs::rename(&tmp, &path)
        .with_context(|| format!("failed to rename {} -> {}", tmp.display(), path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_round_trips_per_market() {
        let root = std::env::temp_dir().join(format!("crystal_checkpoint_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        assert_eq!(load(&root, "0xabc").unwrap(), None);
        save(&root, "0xabc", 10).unwrap();
        save(&root, "0xabc", 12).unwrap();
        save(&root, "0xdef", 7).unwrap();
        assert_eq!(load(&root, "0xabc").unwrap(), Some(12));
        assert_eq!(load(&root, "0xdef").unwrap(), Some(7));
        let _ = fs::remove_dir_all(&root);
    }
}
