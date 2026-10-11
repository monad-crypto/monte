use super::CrystalConfig;
use crate::evm_rpc::EvmRpcClient;
use anyhow::{Context, Result, ensure};
use std::{
    env,
    path::{Path, PathBuf},
};

fn env_u64(name: &str, default: Option<u64>) -> Result<u64> {
    match env::var(name) {
        Ok(value) => value.parse().with_context(|| format!("invalid {name}")),
        Err(_) => default.with_context(|| format!("{name} is required")),
    }
}

/// Read-only, block-pinned capture. Each published file is a complete batch.
pub async fn run_from_env() -> Result<()> {
    dotenvy::dotenv().ok();
    let config = CrystalConfig::load(Path::new(
        &env::var("CRYSTAL_MARKET_DATA_CONFIG")
            .context("CRYSTAL_MARKET_DATA_CONFIG is required")?,
    ))?;
    let rpc = EvmRpcClient::new(
        env::var("CRYSTAL_RPC_HTTP_URL").context("CRYSTAL_RPC_HTTP_URL is required")?,
        None,
        30,
    )?;
    let root = PathBuf::from(env::var("MARKET_DATA_ROOT").context("MARKET_DATA_ROOT is required")?);
    let next = env_u64("START_BLOCK", None)?;
    let end = env::var("END_BLOCK")
        .ok()
        .map(|v| v.parse::<u64>())
        .transpose()?;
    let follow = match env::var("FOLLOW").as_deref().unwrap_or("false") {
        "true" => true,
        "false" => false,
        _ => anyhow::bail!("FOLLOW must be true or false"),
    };
    ensure!(follow || end.is_some(), "set END_BLOCK or FOLLOW=true");
    ensure!(
        end.is_none_or(|end| end >= next),
        "END_BLOCK precedes START_BLOCK"
    );
    let confirmations = env_u64("CONFIRMATIONS", Some(10))?;
    let batch = env_u64("BATCH_BLOCKS", Some(100))?;
    ensure!(
        (1..=10_000).contains(&batch),
        "BATCH_BLOCKS must be 1..10000"
    );
    let snapshot_interval = env_u64("CRYSTAL_SNAPSHOT_INTERVAL_BLOCKS", Some(500))?;
    ensure!(snapshot_interval >= 1, "CRYSTAL_SNAPSHOT_INTERVAL_BLOCKS >= 1");
    let spool = crate::avro_files::segment_spool_from_env();

    if follow {
        // Resume after the newest snapshot already on disk so a restarted
        // service continues instead of re-capturing from START_BLOCK (and
        // colliding on existing files). Use the least-advanced market so no
        // market is skipped; idempotent writes absorb any re-processing.
        let mut resume = None;
        for market in &config.markets {
            let address = market.address.to_ascii_lowercase();
            if let Some(block) = super::store::latest_snapshot_block(&root, &address)? {
                resume = Some(resume.map_or(block, |current: u64| current.min(block)));
            }
        }
        let mut next = match resume {
            Some(block) if block + 1 > next => block + 1,
            _ => next,
        };
        eprintln!("Crystal follow capture starting at block {next}");
        loop {
            let safe = rpc.block_number().await?.saturating_sub(confirmations);
            if safe >= next {
                super::capture::capture_range(
                    &rpc,
                    &config,
                    &root,
                    next,
                    safe,
                    batch,
                    snapshot_interval,
                    spool.as_deref(),
                )
                .await?;
                next = safe + 1;
            }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
    }

    let end = end.context("END_BLOCK is required when FOLLOW is not set")?;
    let head = rpc.block_number().await?;
    ensure!(
        head.checked_sub(confirmations)
            .is_some_and(|confirmed| end <= confirmed),
        "requested blocks are not confirmed yet"
    );
    super::capture::capture_range(
        &rpc,
        &config,
        &root,
        next,
        end,
        batch,
        snapshot_interval,
        spool.as_deref(),
    )
    .await
}
