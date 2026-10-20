use super::Kuru2Config;
use super::chain::check_market;
use super::store::ROOT_DIR;
use super::venue::Kuru2Venue;
use crate::clickhouse::ClickHouseClient;
use crate::evm_rpc::EvmRpcClient;
use crate::onchain::run::{RunConfig, run, run_with_source};
use crate::onchain::source::ClickHouseLogSource;
use anyhow::{Context, Result, bail};
use std::{
    env,
    path::{Path, PathBuf},
};

const RPC_TIMEOUT_SECS: u64 = 30;
/// Every configured market was deployed after this block (blocks
/// 113639072-113639202, 2026-10-15), so a book is empty here by definition.
pub(crate) const DEPLOYMENT_BLOCK: u64 = 113_639_000;

/// Whether any snapshot is archived under `root`, to seed from.
fn has_snapshot(dir: &Path) -> Result<bool> {
    if !dir.exists() {
        return Ok(false);
    }
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            if has_snapshot(&path)? {
                return Ok(true);
            }
        } else if path.extension().is_some_and(|ext| ext == "avro") {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The chain has no per-order book to read, so with nothing archived to seed
/// from, a book is only right if recording starts before the markets existed.
/// Anywhere later it would silently report resting orders as absent.
fn ensure_seedable(run_config: &RunConfig) -> Result<()> {
    let snapshots = run_config.root.join(ROOT_DIR).join("snapshot");
    if has_snapshot(&snapshots)?
        || run_config
            .start
            .is_some_and(|start| start <= DEPLOYMENT_BLOCK)
    {
        return Ok(());
    }
    if env::var("ALLOW_EMPTY_BOOK_START")
        .is_ok_and(|value| value.trim().eq_ignore_ascii_case("true"))
    {
        eprintln!("KURU2: starting from an empty book on request; resting orders will be missing");
        return Ok(());
    }
    bail!(
        "KURU2: nothing archived under {} to seed from, and START_BLOCK {:?} is after the \
         markets' deployment. Start at or before block {DEPLOYMENT_BLOCK} (a ClickHouse-backed \
         bounded backfill is fastest), or set ALLOW_EMPTY_BOOK_START=true to start empty on purpose.",
        snapshots.display(),
        run_config.start
    )
}

/// Record KURU2 through the shared on-chain engine: a bounded backfill with
/// `END_BLOCK`, or finalized-block follow mode without it.
///
/// A fresh archive has no snapshot to seed from, and the chain has no
/// per-order book to read, so its first run must start at or before the
/// markets' deployment (`START_BLOCK`), where an empty book is the truth.
pub async fn run_from_env() -> Result<()> {
    dotenvy::dotenv().ok();
    let path = env::var("KURU2_MARKET_DATA_CONFIG")
        .or_else(|_| env::var("MARKET_DATA_CONFIG"))
        .context("KURU2_MARKET_DATA_CONFIG or MARKET_DATA_CONFIG is required")?;
    let config = Kuru2Config::load(&PathBuf::from(path))?;
    let rpc = EvmRpcClient::new(
        env::var("KURU2_RPC_HTTP_URL")
            .or_else(|_| env::var("RPC_URL"))
            .unwrap_or_else(|_| "https://rpc.monad.xyz".to_owned()),
        env::var("KURU2_RPC_WS_URL")
            .or_else(|_| env::var("RPC_WEBSOCKET_URL"))
            .ok(),
        RPC_TIMEOUT_SECS,
    )?;
    for market in &config.markets {
        check_market(&rpc, market).await?;
    }
    let run_config = RunConfig::from_env()?;
    ensure_seedable(&run_config)?;
    let venue = Kuru2Venue::new(config, rpc.clone());
    let publisher = "kuru2-market-data-writer";

    // A bounded backfill reads logs from the ClickHouse mirror, which has no
    // `eth_getLogs` block-range cap. An empty value opts out.
    let clickhouse_url = env::var("CLICKHOUSE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty());
    match (clickhouse_url, run_config.end) {
        (Some(url), Some(_)) => {
            eprintln!("KURU2: reading backfill logs from the ClickHouse mirror");
            let source = ClickHouseLogSource::new(
                ClickHouseClient::new(&url, RPC_TIMEOUT_SECS)?,
                rpc.clone(),
            );
            run_with_source(venue, &source, rpc, &run_config, publisher).await
        }
        _ => run(venue, rpc, &run_config, publisher).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_env::with_env;

    fn check(root: &Path, start: Option<&str>, allow: Option<&str>) -> Result<()> {
        let root = root.to_str().unwrap().to_owned();
        let mut result = Ok(());
        with_env(
            &[
                ("MARKET_DATA_ROOT", Some(&root)),
                ("START_BLOCK", start),
                ("END_BLOCK", None),
                ("FOLLOW", None),
                ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
                ("ALLOW_EMPTY_BOOK_START", allow),
            ],
            || result = ensure_seedable(&RunConfig::from_env().unwrap()),
        );
        result
    }

    /// Without a snapshot, only a start before deployment gives a true book.
    #[test]
    fn an_empty_archive_must_start_before_deployment() {
        let root = std::env::temp_dir().join(format!("kuru2-seedable-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        assert!(check(&root, Some("113639000"), None).is_ok());
        let error = check(&root, Some("113700000"), None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("after the markets' deployment"), "{error}");
        assert!(
            check(&root, None, None).is_err(),
            "the head is after deployment"
        );
        assert!(check(&root, None, Some("true")).is_ok());

        let snapshot = root.join("kuru2/snapshot/0xmarket/2026/10/19");
        std::fs::create_dir_all(&snapshot).unwrap();
        std::fs::write(snapshot.join("1_2.avro"), b"").unwrap();
        assert!(check(&root, Some("113700000"), None).is_ok());
        let _ = std::fs::remove_dir_all(&root);
    }
}
