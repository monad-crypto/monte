use super::CrystalConfig;
use super::capture::{CaptureMode, CaptureSettings, MarketCapture};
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
    let start = env_u64("START_BLOCK", None)?;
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
        end.is_none_or(|end| end >= start),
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

    let settings = CaptureSettings {
        rpc: &rpc,
        config: &config,
        root: &root,
        batch,
        snapshot_interval,
        spool: spool.as_deref(),
        mode: if follow {
            CaptureMode::Follow
        } else {
            CaptureMode::Bounded
        },
    };

    if follow {
        // Each market resumes after its own checkpoint, so a restart continues
        // where publication stopped instead of re-capturing from START_BLOCK.
        let mut markets = config
            .markets
            .iter()
            .map(|market| MarketCapture::resume(&root, market, start))
            .collect::<Result<Vec<_>>>()?;
        for market in &markets {
            eprintln!(
                "Crystal follow capture for {} starting at block {}",
                market.symbol(),
                market.next_block()
            );
        }
        loop {
            let safe = rpc.block_number().await?.saturating_sub(confirmations);
            for market in &mut markets {
                if safe >= market.next_block() {
                    market.capture_to(&settings, safe).await?;
                }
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
    for market in &config.markets {
        MarketCapture::starting_at(market, start)
            .capture_to(&settings, end)
            .await?;
    }
    Ok(())
}
