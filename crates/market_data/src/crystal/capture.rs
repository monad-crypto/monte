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
use std::{path::Path, time::Duration};

/// Hash and nanosecond timestamp of a block.
#[derive(Clone, Debug)]
pub(crate) struct BlockRef {
    pub(crate) hash: String,
    pub(crate) timestamp_ns: u64,
}

async fn block_ref(rpc: &EvmRpcClient, number: u64) -> Result<BlockRef> {
    let block: Value = rpc
        .rpc(
            "eth_getBlockByNumber",
            json!([to_hex_quantity(number), false]),
        )
        .await?;
    let hash = block["hash"]
        .as_str()
        .context("missing block hash")?
        .to_owned();
    let seconds = parse_hex_u64(
        block["timestamp"]
            .as_str()
            .context("missing block timestamp")?,
    )?;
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
    /// Bounded backfill: seeds at the start block, publishes the final
    /// (possibly partial) window at the end block, and neither reads nor
    /// writes checkpoints.
    Bounded,
    /// Continuous capture: resumes from the checkpoint, keeps the current
    /// window open across polls, and checkpoints each published window.
    Follow,
}

/// Capture settings shared by every market.
pub(crate) struct CaptureSettings<'a> {
    pub root: &'a Path,
    /// Blocks per `eth_getLogs` request; the RPC caps the span near 100.
    pub batch: u64,
    /// UTC-aligned file window (`SEGMENT_SECONDS`, 900s by default).
    pub window_ns: i64,
    /// Segment spool that published files are announced to, when set.
    pub spool: Option<&'a Path>,
    pub mode: CaptureMode,
}

/// Chain access for one market. Capture is generic over it so tests can drive
/// whole runs, restarts included, without an RPC endpoint.
pub(crate) trait MarketChain {
    async fn block(&self, number: u64) -> Result<BlockRef>;
    /// Decoded order events in `[from, to]`, in chain order.
    async fn events(&self, from: u64, to: u64) -> Result<Vec<StoredEvent>>;
    async fn snapshot(&self, number: u64, block: &BlockRef) -> Result<StoredSnapshot>;
}

pub(crate) struct RpcMarketChain<'a> {
    pub rpc: &'a EvmRpcClient,
    pub config: &'a CrystalConfig,
    pub market: &'a CrystalMarket,
}

/// Whether an RPC error means the node has not caught up to the requested block
/// yet. Load-balanced endpoints sometimes serve a block's header before its
/// state; the same call succeeds moments later.
pub(crate) fn is_state_lag(error: &anyhow::Error) -> bool {
    let message = format!("{error:#}");
    message.contains("Block requested not found") || message.contains("historical state")
}

/// Retry `attempt` after each delay while it fails with [`is_state_lag`].
pub(crate) async fn retry_state_lag<T, F, Fut>(mut attempt: F, delays: &[Duration]) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    for delay in delays {
        match attempt().await {
            Err(error) if is_state_lag(&error) => tokio::time::sleep(*delay).await,
            result => return result,
        }
    }
    attempt().await
}

const STATE_LAG_DELAYS: [Duration; 5] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
    Duration::from_secs(8),
    Duration::from_secs(16),
];

impl MarketChain for RpcMarketChain<'_> {
    async fn block(&self, number: u64) -> Result<BlockRef> {
        block_ref(self.rpc, number).await
    }

    async fn events(&self, from: u64, to: u64) -> Result<Vec<StoredEvent>> {
        let logs = market_logs(self.rpc, self.config, self.market, from, to).await?;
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
                        cached_block = Some((block_number, self.block(block_number).await?));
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

    async fn snapshot(&self, number: u64, block: &BlockRef) -> Result<StoredSnapshot> {
        let walk = || snapshot_at(self.rpc, self.config, self.market, number, block);
        retry_state_lag(walk, &STATE_LAG_DELAYS).await
    }
}

/// The window being filled: events are buffered until its end is reached.
struct OpenWindow {
    /// UTC-aligned window start.
    start_ns: i64,
    /// File name start: the window start, or the first checked block's
    /// timestamp when capture began partway through the window.
    file_start_ns: i64,
    events: Vec<StoredEvent>,
}

/// One market's capture position, carried across follow-mode polls.
pub(crate) struct MarketCapture {
    symbol: String,
    address: String,
    /// Next block to fetch events for.
    next_block: u64,
    /// Whether to write a seed snapshot at `next_block` before capturing.
    needs_seed: bool,
    window: Option<OpenWindow>,
}

impl MarketCapture {
    /// Start at `start` with a fresh seed snapshot.
    pub(crate) fn starting_at(market: &CrystalMarket, start: u64) -> Self {
        Self {
            symbol: market.symbol.clone(),
            address: market.address.to_ascii_lowercase(),
            next_block: start,
            needs_seed: true,
            window: None,
        }
    }

    /// Resume after the last published window: the checkpoint, or the newest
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
            capture.needs_seed = latest_snapshot.is_none();
        }
        Ok(capture)
    }

    pub(crate) fn symbol(&self) -> &str {
        &self.symbol
    }

    pub(crate) fn next_block(&self) -> u64 {
        self.next_block
    }

    /// Capture through `end` (inclusive) in `batch`-block requests, publishing
    /// one incremental file and one snapshot per UTC-aligned window.
    pub(crate) async fn capture_to(
        &mut self,
        chain: &impl MarketChain,
        settings: &CaptureSettings<'_>,
        end: u64,
    ) -> Result<()> {
        ensure!(end >= self.next_block, "end block precedes the next block");
        ensure!(settings.batch >= 1, "batch must be >= 1");
        if self.window.is_none() {
            self.window = Some(enter_window(chain, settings.window_ns, self.next_block).await?);
        }
        if self.needs_seed {
            let block = chain.block(self.next_block).await?;
            self.write_snapshot(chain, settings, self.next_block, &block)
                .await?;
            if settings.mode == CaptureMode::Follow && self.next_block > 0 {
                // The seed stands in for every earlier block.
                checkpoint::save(settings.root, &self.address, self.next_block - 1)?;
            }
            self.needs_seed = false;
        }
        let mut from = self.next_block;
        let mut last_block = None;
        while from <= end {
            let to = end.min(from + settings.batch - 1);
            let mut events = chain.events(from, to).await?;
            let to_block = chain.block(to).await?;
            let mut lo = from;
            loop {
                let window_end_ns = self.window_start_ns() + settings.window_ns;
                if (to_block.timestamp_ns as i64) < window_end_ns {
                    break;
                }
                let boundary = first_block_at_or_after(chain, lo, to, window_end_ns).await?;
                let split = events.partition_point(|e| (e.block_number as u64) < boundary);
                let later = events.split_off(split);
                self.open().events.extend(events);
                events = later;
                let closing = chain.block(boundary - 1).await?;
                self.publish(settings, closing.timestamp_ns as i64)?;
                let opening = chain.block(boundary).await?;
                self.write_snapshot(chain, settings, boundary, &opening)
                    .await?;
                if settings.mode == CaptureMode::Follow {
                    checkpoint::save(settings.root, &self.address, boundary - 1)?;
                }
                self.window = Some(OpenWindow {
                    start_ns: window_end_ns,
                    file_start_ns: window_end_ns,
                    events: Vec::new(),
                });
                lo = boundary;
            }
            self.open().events.extend(events);
            from = to + 1;
            self.next_block = from;
            last_block = Some(to_block);
        }
        if settings.mode == CaptureMode::Bounded
            && let Some(last_block) = last_block
        {
            self.publish(settings, last_block.timestamp_ns as i64)?;
        }
        Ok(())
    }

    fn open(&mut self) -> &mut OpenWindow {
        self.window.as_mut().expect("capture window is open")
    }

    fn window_start_ns(&self) -> i64 {
        self.window
            .as_ref()
            .expect("capture window is open")
            .start_ns
    }

    /// Write the open window's events, if any, as one file ending at `stop_ns`.
    fn publish(&mut self, settings: &CaptureSettings<'_>, stop_ns: i64) -> Result<()> {
        let address = self.address.clone();
        let window = self.open();
        let events = std::mem::take(&mut window.events);
        let range_ns = (window.file_start_ns, stop_ns);
        write_incrementals(settings.root, &address, &events, range_ns, settings.spool)
    }

    async fn write_snapshot(
        &self,
        chain: &impl MarketChain,
        settings: &CaptureSettings<'_>,
        number: u64,
        block: &BlockRef,
    ) -> Result<()> {
        let snapshot = chain.snapshot(number, block).await?;
        write_snapshot(settings.root, &self.address, &snapshot, settings.spool)
    }
}

/// UTC-aligned start of the window containing `timestamp_ns`.
pub(crate) fn window_start(timestamp_ns: i64, window_ns: i64) -> i64 {
    timestamp_ns.div_euclid(window_ns) * window_ns
}

/// Open the window containing `block`. The file is named from the window start
/// when `block` is the window's first block, else from `block`'s timestamp.
async fn enter_window(chain: &impl MarketChain, window_ns: i64, block: u64) -> Result<OpenWindow> {
    let timestamp_ns = chain.block(block).await?.timestamp_ns as i64;
    let start_ns = window_start(timestamp_ns, window_ns);
    let previous_ns = match block {
        0 => i64::MIN,
        _ => chain.block(block - 1).await?.timestamp_ns as i64,
    };
    Ok(OpenWindow {
        start_ns,
        file_start_ns: if previous_ns < start_ns {
            start_ns
        } else {
            timestamp_ns
        },
        events: Vec::new(),
    })
}

/// First block in `[lo, hi]` stamped at or after `target_ns`; `hi` must be.
async fn first_block_at_or_after(
    chain: &impl MarketChain,
    mut lo: u64,
    mut hi: u64,
    target_ns: i64,
) -> Result<u64> {
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if (chain.block(mid).await?.timestamp_ns as i64) < target_ns {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

#[cfg(test)]
#[path = "capture_tests.rs"]
mod tests;
