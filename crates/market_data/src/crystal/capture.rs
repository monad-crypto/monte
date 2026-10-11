//! Order-by-order Crystal capture.
//!
//! Writes the typed [`super::store`] datasets: per-order incremental events
//! decoded from `OrdersUpdated`/`Fill` logs, plus periodic full-book snapshots
//! reconstructed by the on-chain FIFO walk ([`super::seed`]). The aggregate
//! `Trade` log is intentionally dropped; per-`Fill` trades carry the same volume
//! order-by-order.
use super::checkpoint;
use super::decode::address_topic;
use super::event_book::{fill_topic, orders_topic};
use super::normalize::CrystalBlockContext;
use super::order_events::decode_log;
use super::seed::{SeedOrder, seed_orders};
use super::store::{
    StoredEvent, StoredSide, StoredSnapshot, StoredSnapshotOrder, latest_snapshot_block,
    to_stored_event, write_incrementals, write_snapshot,
};
use super::{CrystalConfig, CrystalMarket};
use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64, to_hex_quantity};
use algo_mm_core::Side;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::path::Path;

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

/// How a capture run treats resume points and its final block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CaptureMode {
    /// Bounded backfill: seeds at the start block, snapshots the end block, and
    /// neither reads nor writes checkpoints.
    Bounded,
    /// Continuous capture: resumes from the checkpoint, snapshots only every
    /// `snapshot_interval` blocks, and checkpoints after every batch.
    Follow,
}

/// Capture settings shared by every market.
pub(crate) struct CaptureSettings<'a> {
    pub rpc: &'a EvmRpcClient,
    pub config: &'a CrystalConfig,
    pub root: &'a Path,
    pub batch: u64,
    pub snapshot_interval: u64,
    /// Segment spool that published files are announced to, when set.
    pub spool: Option<&'a Path>,
    pub mode: CaptureMode,
}

/// Whether to snapshot after the batch ending at `to`: once
/// `snapshot_interval` blocks have passed since the last snapshot, and at the
/// end of a bounded run. Follow mode does not snapshot at the end of each poll.
fn snapshot_due(
    last_snapshot: Option<u64>,
    to: u64,
    end: u64,
    interval: u64,
    mode: CaptureMode,
) -> bool {
    last_snapshot.is_none_or(|block| to >= block + interval)
        || (mode == CaptureMode::Bounded && to == end)
}

/// One market's capture position, carried across follow-mode polls so the
/// snapshot interval spans polls instead of restarting with each one.
pub(crate) struct MarketCapture {
    market: CrystalMarket,
    address: String,
    /// Next block to fetch events for.
    next_block: u64,
    /// Block of the newest snapshot; `None` makes the next capture seed one.
    last_snapshot: Option<u64>,
}

impl MarketCapture {
    /// Start at `start` with a fresh seed snapshot.
    pub(crate) fn starting_at(market: &CrystalMarket, start: u64) -> Self {
        Self {
            market: market.clone(),
            address: market.address.to_ascii_lowercase(),
            next_block: start,
            last_snapshot: None,
        }
    }

    /// Resume after the last published block: the checkpoint, or the newest
    /// snapshot for archives written before checkpoints existed. Start fresh at
    /// `start` when nothing is on disk or `start` is later, because skipping
    /// blocks breaks the book and needs a new seed.
    pub(crate) fn resume(root: &Path, market: &CrystalMarket, start: u64) -> Result<Self> {
        let mut capture = Self::starting_at(market, start);
        let latest_snapshot = latest_snapshot_block(root, &capture.address)?;
        let published = match checkpoint::load(root, &capture.address)? {
            Some(block) => Some(block),
            None => latest_snapshot,
        };
        if let Some(block) = published.filter(|block| block + 1 >= start) {
            capture.next_block = block + 1;
            capture.last_snapshot = latest_snapshot;
        }
        Ok(capture)
    }

    pub(crate) fn symbol(&self) -> &str {
        &self.market.symbol
    }

    pub(crate) fn next_block(&self) -> u64 {
        self.next_block
    }

    /// Capture through `end` (inclusive) in `batch`-block requests.
    pub(crate) async fn capture_to(
        &mut self,
        settings: &CaptureSettings<'_>,
        end: u64,
    ) -> Result<()> {
        ensure!(end >= self.next_block, "end block precedes the next block");
        ensure!(settings.batch >= 1, "batch must be >= 1");
        if self.last_snapshot.is_none() {
            self.snapshot(settings, self.next_block, None).await?;
        }
        let mut from = self.next_block;
        while from <= end {
            let to = end.min(from + settings.batch - 1);
            let events = self.events(settings, from, to).await?;
            let mut to_block = None;
            if !events.is_empty() {
                let first = block_ref(settings.rpc, from).await?;
                let last = block_ref(settings.rpc, to).await?;
                let range_ns = (first.timestamp_ns as i64, last.timestamp_ns as i64);
                let (root, spool) = (settings.root, settings.spool);
                write_incrementals(root, &self.address, &events, range_ns, spool)?;
                to_block = Some(last);
            }
            let (interval, mode) = (settings.snapshot_interval, settings.mode);
            if snapshot_due(self.last_snapshot, to, end, interval, mode) {
                self.snapshot(settings, to, to_block).await?;
            }
            if settings.mode == CaptureMode::Follow {
                checkpoint::save(settings.root, &self.address, to)?;
            }
            from = to + 1;
            self.next_block = from;
        }
        Ok(())
    }

    async fn snapshot(
        &mut self,
        settings: &CaptureSettings<'_>,
        block_number: u64,
        block: Option<BlockRef>,
    ) -> Result<()> {
        let block = match block {
            Some(block) => block,
            None => block_ref(settings.rpc, block_number).await?,
        };
        let (rpc, config) = (settings.rpc, settings.config);
        let snapshot = snapshot_at(rpc, config, &self.market, block_number, &block).await?;
        write_snapshot(settings.root, &self.address, &snapshot, settings.spool)?;
        self.last_snapshot = Some(block_number);
        Ok(())
    }

    /// Decode the market's order events in `[from, to]`, in chain order.
    async fn events(
        &self,
        settings: &CaptureSettings<'_>,
        from: u64,
        to: u64,
    ) -> Result<Vec<StoredEvent>> {
        let rpc = settings.rpc;
        let logs = market_logs(rpc, settings.config, &self.market, from, to).await?;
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
        Ok(events)
    }
}

#[cfg(test)]
#[path = "capture_tests.rs"]
mod tests;
