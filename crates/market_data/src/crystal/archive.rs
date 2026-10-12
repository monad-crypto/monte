use super::CrystalConfig;
use super::capture::{CaptureMode, CaptureSettings, MarketCapture, RpcMarketChain};
use crate::evm_rpc::EvmRpcClient;
use crate::monad_blocks::MonadBlockTracker;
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
        env::var("CRYSTAL_RPC_HTTP_URL")
            .or_else(|_| env::var("RPC_URL"))
            .context("CRYSTAL_RPC_HTTP_URL or RPC_URL is required")?,
        env::var("CRYSTAL_RPC_WS_URL")
            .or_else(|_| env::var("RPC_WEBSOCKET_URL"))
            .ok(),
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
    if env::var_os("CONFIRMATIONS").is_some() {
        eprintln!("CONFIRMATIONS is ignored; Crystal captures only finalized blocks");
    }
    let batch = env_u64("BATCH_BLOCKS", Some(100))?;
    ensure!(
        (1..=10_000).contains(&batch),
        "BATCH_BLOCKS must be 1..10000"
    );
    // One file and one snapshot per UTC-aligned window, like the other writers.
    let segment_seconds = env_u64("SEGMENT_SECONDS", Some(900))?;
    ensure!(
        segment_seconds > 0 && 86_400 % segment_seconds == 0,
        "SEGMENT_SECONDS must divide a UTC day"
    );
    if env::var_os("CRYSTAL_SNAPSHOT_INTERVAL_BLOCKS").is_some() {
        eprintln!("CRYSTAL_SNAPSHOT_INTERVAL_BLOCKS is ignored; snapshots follow SEGMENT_SECONDS");
    }
    let spool = crate::avro_files::segment_spool_from_env();

    let settings = CaptureSettings {
        root: &root,
        batch,
        window_ns: segment_seconds as i64 * 1_000_000_000,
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
        // Capture each block once it is finalized, so the archive never holds
        // a block that could be reorganized away.
        let mut tracker = MonadBlockTracker::new(rpc.clone(), "Crystal");
        loop {
            let next = markets.iter().map(MarketCapture::next_block).min();
            let finalized = tracker
                .finalized_after(next.unwrap_or(0).saturating_sub(1))
                .await?;
            for (market, capture) in config.markets.iter().zip(&mut markets) {
                if finalized >= capture.next_block() {
                    let chain = RpcMarketChain {
                        rpc: &rpc,
                        config: &config,
                        market,
                    };
                    capture.capture_to(&chain, &settings, finalized).await?;
                }
            }
        }
    }

    let end = end.context("END_BLOCK is required when FOLLOW is not set")?;
    let (finalized, _) = rpc.finalized_head().await?;
    ensure!(
        end <= finalized,
        "END_BLOCK {end} is not finalized yet (finalized: {finalized})"
    );
    for market in &config.markets {
        let chain = RpcMarketChain {
            rpc: &rpc,
            config: &config,
            market,
        };
        MarketCapture::starting_at(market, start)
            .capture_to(&chain, &settings, end)
            .await?;
    }
    Ok(())
}
