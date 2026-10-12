use super::CrystalConfig;
use super::venue::CrystalVenue;
use crate::evm_rpc::EvmRpcClient;
use crate::onchain::run::{RunConfig, run};
use anyhow::{Context, Result};
use std::{env, path::Path};

/// Capture Crystal through the shared on-chain engine: a bounded backfill with
/// `END_BLOCK`, or finalized-block follow mode with `FOLLOW=true`.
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
    let run_config = RunConfig::from_env()?;
    let venue = CrystalVenue::new(config, rpc.clone());
    run(venue, rpc, &run_config, "crystal-market-data-writer").await
}
