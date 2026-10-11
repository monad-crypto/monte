//! Order-by-order Crystal capture.
//!
//! Writes the typed [`super::store`] datasets: per-order incremental events
//! decoded from `OrdersUpdated`/`Fill` logs, plus periodic full-book snapshots
//! reconstructed by the on-chain FIFO walk ([`super::seed`]). The aggregate
//! `Trade` log is intentionally dropped; per-`Fill` trades carry the same volume
//! order-by-order.
use super::decode::address_topic;
use super::event_book::{fill_topic, orders_topic};
use super::normalize::CrystalBlockContext;
use super::order_events::decode_log;
use super::seed::{SeedOrder, seed_orders};
use super::store::{
    StoredSide, StoredSnapshot, StoredSnapshotOrder, to_stored_event, write_incrementals,
    write_snapshot,
};
use super::{CrystalConfig, CrystalMarket};
use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64, to_hex_quantity};
use algo_mm_core::Side;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

/// Hash and nanosecond timestamp of a block.
struct BlockRef {
    hash: String,
    timestamp_ns: u64,
}

async fn block_ref(rpc: &EvmRpcClient, number: u64) -> Result<BlockRef> {
    let block: Value = rpc
        .rpc("eth_getBlockByNumber", json!([to_hex_quantity(number), false]))
        .await?;
    let hash = block["hash"]
        .as_str()
        .context("missing block hash")?
        .to_owned();
    let seconds = parse_hex_u64(block["timestamp"].as_str().context("missing block timestamp")?)?;
    Ok(BlockRef {
        hash,
        timestamp_ns: seconds
            .checked_mul(1_000_000_000)
            .context("block timestamp overflow")?,
    })
}

/// Fetch `OrdersUpdated`/`Fill` logs for one market over a block range.
async fn market_logs(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    from: u64,
    to: u64,
) -> Result<Vec<RpcLog>> {
    let mut logs: Vec<RpcLog> = rpc
        .rpc(
            "eth_getLogs",
            json!([{
                "address": config.router_address,
                "fromBlock": to_hex_quantity(from),
                "toBlock": to_hex_quantity(to),
                "topics": [[orders_topic(), fill_topic()], address_topic(&market.address)],
            }]),
        )
        .await?;
    logs.retain(|log| log.removed != Some(true));
    logs.sort_by_key(|log| {
        (
            parse_hex_u64(&log.block_number).unwrap_or(0),
            parse_hex_u64(&log.log_index).unwrap_or(0),
        )
    });
    Ok(logs)
}

fn maker_of(log: &RpcLog) -> String {
    log.topics
        .get(2)
        .map(|topic| format!("0x{}", &topic[topic.len().saturating_sub(40)..]))
        .unwrap_or_default()
}

/// Build a per-order snapshot at a pinned block by walking the on-chain book.
async fn snapshot_at(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    block_number: u64,
    block: &BlockRef,
) -> Result<StoredSnapshot> {
    let orders = seed_orders(rpc, config, market, &block.hash).await?;
    Ok(StoredSnapshot {
        snapshot_timestamp_ns: block.timestamp_ns as i64,
        block_number: block_number as i64,
        block_hash: block.hash.clone(),
        orders: orders
            .iter()
            .map(|order: &SeedOrder| StoredSnapshotOrder {
                side: match order.side {
                    Side::Buy => StoredSide::Buy,
                    Side::Sell => StoredSide::Sell,
                },
                price_raw: order.price_raw.to_string(),
                order_id: order.order_id.to_string(),
                size_raw: order.size_raw.to_string(),
            })
            .collect(),
    })
}

/// Capture `[start, end]` (inclusive) for every configured market: a seed
/// snapshot at `start`, incremental events per batch, and a fresh snapshot every
/// `snapshot_interval` blocks and at `end`. Published files are announced to
/// the segment `spool` when set.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn capture_range(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    root: &std::path::Path,
    start: u64,
    end: u64,
    batch: u64,
    snapshot_interval: u64,
    spool: Option<&std::path::Path>,
) -> Result<()> {
    ensure!(end >= start, "end block precedes start block");
    ensure!(batch >= 1, "batch must be >= 1");
    for market in &config.markets {
        let address = market.address.to_ascii_lowercase();
        let seed_block = block_ref(rpc, start).await?;
        let seed = snapshot_at(rpc, config, market, start, &seed_block).await?;
        write_snapshot(root, &address, &seed, spool)?;

        let mut last_snapshot = start;
        let mut from = start;
        while from <= end {
            let to = end.min(from + batch - 1);
            let logs = market_logs(rpc, config, market, from, to).await?;
            let mut events = Vec::new();
            let mut cached_block: Option<(u64, BlockRef)> = None;
            for log in &logs {
                let block_number = parse_hex_u64(&log.block_number)?;
                let timestamp_ns = match &log.block_timestamp {
                    Some(hex) => parse_hex_u64(hex)?
                        .checked_mul(1_000_000_000)
                        .context("block timestamp overflow")?,
                    None => {
                        if cached_block.as_ref().map(|(n, _)| *n) != Some(block_number) {
                            cached_block = Some((block_number, block_ref(rpc, block_number).await?));
                        }
                        cached_block.as_ref().unwrap().1.timestamp_ns
                    }
                };
                let ctx = CrystalBlockContext {
                    timestamp_ns,
                    block_number,
                    transaction_index: Some(parse_hex_u64(&log.transaction_index)?),
                    log_index: parse_hex_u64(&log.log_index)?,
                    transaction_hash: Some(log.transaction_hash.clone()),
                };
                let maker = maker_of(log);
                let value = json!({"topics": log.topics, "data": log.data});
                for event in decode_log(&value)? {
                    events.push(to_stored_event(&event, &ctx, &maker));
                }
            }
            write_incrementals(root, &address, &events, spool)?;

            if to >= last_snapshot + snapshot_interval || to == end {
                let block = block_ref(rpc, to).await?;
                let snapshot = snapshot_at(rpc, config, market, to, &block).await?;
                write_snapshot(root, &address, &snapshot, spool)?;
                last_snapshot = to;
            }
            from = to + 1;
        }
    }
    Ok(())
}
