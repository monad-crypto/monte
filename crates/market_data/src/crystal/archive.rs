use super::CrystalConfig;
use super::venue::CrystalVenue;
use crate::clickhouse::ClickHouseClient;
use crate::evm_rpc::EvmRpcClient;
use crate::onchain::run::{RunConfig, run, run_with_source};
use crate::onchain::source::ClickHouseLogSource;
use anyhow::{Context, Result};
use std::{env, path::Path};

const RPC_TIMEOUT_SECS: u64 = 30;

/// Recording Crystal through the shared on-chain engine: a bounded backfill with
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
        RPC_TIMEOUT_SECS,
    )?;
    let run_config = RunConfig::from_env()?;
    let venue = CrystalVenue::new(config, rpc.clone());
    let publisher = "crystal-market-data-writer";

    // A bounded backfill reads its logs from the ClickHouse mirror, which has
    // no `eth_getLogs` block-range cap and so lets `BATCH_BLOCKS` rise well
    // above the 100 Monad's public RPC allows.
    //
    // Expect a modest gain, not a transformed one: only the logs move. Headers
    // and finality still come from the RPC, and so does every `eth_call` of
    // the per-window book walk, which is where a long Crystal backfill spends
    // most of its time. Measured over 50k blocks, ClickHouse with
    // `BATCH_BLOCKS=4000` ran 132 s against 143 s for the RPC source, for
    // byte-identical output.
    //
    // ClickHouse indexes topic0 only, so it cannot push down the per-market
    // topic1 the RPC filter carries and returns every market on the router.
    // `CrystalVenue::apply_logs` drops logs whose topic1 is not a configured
    // market, so both sources still produce the same archive.
    //
    // An empty value means "not configured", so a run can opt out of the
    // mirror with `CLICKHOUSE_URL=` without editing the environment file
    // `dotenvy` just loaded.
    let clickhouse_url = env::var("CLICKHOUSE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty());
    match (clickhouse_url, run_config.end) {
        (Some(url), Some(_)) => {
            eprintln!("CRYSTAL: reading backfill logs from the ClickHouse mirror");
            let source = ClickHouseLogSource::new(
                ClickHouseClient::new(&url, RPC_TIMEOUT_SECS)?,
                rpc.clone(),
            );
            run_with_source(venue, &source, rpc, &run_config, publisher).await
        }
        _ => run(venue, rpc, &run_config, publisher).await,
    }
}
