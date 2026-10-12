//! Order-by-order Crystal replay.
//!
//! Seeds the per-order book from the latest snapshot at or before the requested
//! start, then applies stored incremental events after that snapshot's block.
//! For windowed (continuation) replay the seeded book and last-applied chain
//! position carry across calls, so each window returns only its new packets.
use super::CrystalConfig;
use super::normalize::CrystalBookState;
use super::seed::{SeedOrder, seed_snapshot};
use super::store::{
    StoredSnapshot, from_stored_event, incremental_partition_root, read_incremental_file,
    read_snapshot_file, snapshot_partition_root,
};
use crate::avro_files::{
    discover_avro_files, discover_avro_files_at_or_before, ensure_avro_files_cover_end,
};
use crate::replay::continuation::ReplayContinuation;
use crate::replay::{canonical_market_data_config_path, collect_packets};
use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{MarketDataPacket, MarketDataUpdate};
use anyhow::{Context, Result, ensure};
use std::collections::HashSet;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use crate::replay::HistoricalReplayProfile;

/// Carried parser state for continuous (windowed) Crystal replay.
#[derive(Default)]
pub(crate) struct CrystalReplayState {
    book: Option<CrystalBookState>,
    /// Highest `(block_number, log_index)` already applied, to dedupe across
    /// windows and to skip events already reflected in the seed snapshot.
    last_position: Option<(u64, u64)>,
}

pub(crate) struct CrystalHistoricalSource {
    config: CrystalConfig,
}

impl CrystalHistoricalSource {
    /// Config from `path`, else `CRYSTAL_MARKET_DATA_CONFIG`, else the
    /// checked-in `crystal-market-data.json` like the other venues.
    pub(crate) fn new(path: Option<PathBuf>) -> Result<Self> {
        let path = path
            .or_else(|| std::env::var_os("CRYSTAL_MARKET_DATA_CONFIG").map(PathBuf::from))
            .unwrap_or_else(|| canonical_market_data_config_path("crystal-market-data.json"));
        Ok(Self {
            config: CrystalConfig::load(&path)?,
        })
    }

    pub(crate) fn load_packets(
        &self,
        root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] _profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let market = self
            .config
            .markets
            .iter()
            .find(|m| m.instrument() == instrument.as_str())
            .context("Crystal instrument is not configured")?;
        let address = market.address.to_ascii_lowercase();
        let start = i64::try_from(start_ns)?;
        let end = i64::try_from(end_ns)?;
        let continuing = continuation.as_ref().is_some_and(|state| state.initialized);

        let mut packets = Vec::new();

        // Local state used when this replay is not continuous; otherwise the
        // seeded book and chain position carry across windows.
        let mut local = CrystalReplayState::default();
        let mut continuation = continuation;
        let state: &mut CrystalReplayState = match continuation.as_deref_mut() {
            Some(cont) => cont.book::<CrystalReplayState>(),
            None => &mut local,
        };

        // Seed from the latest snapshot at or before start (first call only).
        let mut incremental_start = start;
        if !continuing {
            if let Some(snapshot) = latest_snapshot(root, &address, start)? {
                let orders = stored_orders(&snapshot)?;
                let timestamp_ns = snapshot.snapshot_timestamp_ns as u64;
                let seed = seed_snapshot(market, timestamp_ns, &orders);
                packets.push(MarketDataPacket::new(vec![
                    MarketDataUpdate::crystal_order_book_snapshot(seed),
                ]));
                state.book = Some(CrystalBookState::from_orders(market.clone(), &orders));
                // The snapshot already reflects every event through its block, so
                // skip anything at or before it.
                state.last_position = Some((snapshot.block_number as u64, u64::MAX));
                incremental_start = incremental_start.min(snapshot.snapshot_timestamp_ns);
            } else {
                state.book = Some(CrystalBookState::new(market.clone()));
            }
        }
        let book = state
            .book
            .as_mut()
            .context("Crystal replay state was not seeded")?;

        // Discover and read incremental events covering the window.
        let partition_root = incremental_partition_root(root, &address);
        let files = discover_avro_files(&partition_root, incremental_start, end)?;
        if require_end_coverage && !continuing {
            ensure_avro_files_cover_end(&files, end, instrument.as_str())?;
        }
        ensure!(
            continuing || !files.is_empty() || state.last_position.is_some(),
            "no Crystal archive files for {instrument}"
        );
        // A restart before the checkpoint can re-cut a batch from the same block,
        // so two files may hold the same logs. A log's entries (several for a
        // batched OrdersUpdated) are always published together, so keep each
        // `(block_number, log_index)` from the first file that has it.
        let mut events = Vec::new();
        let mut published_logs = HashSet::new();
        for path in &files {
            let file_events = read_incremental_file(path)?;
            let file_logs: HashSet<_> = file_events
                .iter()
                .map(|event| (event.block_number, event.log_index))
                .collect();
            events.extend(
                file_events.into_iter().filter(|event| {
                    !published_logs.contains(&(event.block_number, event.log_index))
                }),
            );
            published_logs.extend(file_logs);
        }
        let floor = state.last_position;
        events.retain(|event| {
            let position = (event.block_number as u64, event.log_index as u64);
            floor.is_none_or(|floor| position > floor) && event.timestamp_ns < end
        });
        events.sort_by_key(|event| (event.block_number, event.log_index));
        if let Some(last) = events.last() {
            state.last_position = Some((last.block_number as u64, last.log_index as u64));
        }

        packets.extend(collect_packets(
            events,
            |event| event.timestamp_ns,
            i64::MAX,
            |event| {
                let (decoded, ctx, maker) = from_stored_event(&event)?;
                Ok(book.apply_decoded(decoded, &ctx, &maker))
            },
            #[cfg(feature = "profiling")]
            None,
        )?);

        if let Some(state) = continuation {
            state.initialized = true;
        }
        Ok(packets)
    }
}

fn latest_snapshot(root: &Path, address: &str, target_ns: i64) -> Result<Option<StoredSnapshot>> {
    let partition_root = snapshot_partition_root(root, address);
    for path in discover_avro_files_at_or_before(&partition_root, target_ns)? {
        let mut best: Option<StoredSnapshot> = None;
        for snapshot in read_snapshot_file(&path)? {
            if snapshot.snapshot_timestamp_ns <= target_ns
                && best
                    .as_ref()
                    .is_none_or(|b| snapshot.snapshot_timestamp_ns >= b.snapshot_timestamp_ns)
            {
                best = Some(snapshot);
            }
        }
        if best.is_some() {
            return Ok(best);
        }
    }
    Ok(None)
}

/// A stored snapshot's orders with raw sizes, in stored (queue) order.
pub(super) fn stored_orders(snapshot: &StoredSnapshot) -> Result<Vec<SeedOrder>> {
    snapshot
        .orders
        .iter()
        .map(|order| {
            Ok(SeedOrder {
                side: match order.side {
                    super::store::StoredSide::Buy => Side::Buy,
                    super::store::StoredSide::Sell => Side::Sell,
                },
                price_raw: order.price_raw.parse().context("invalid snapshot price")?,
                order_id: order
                    .order_id
                    .parse()
                    .context("invalid snapshot order id")?,
                size_raw: order.size_raw.parse().context("invalid snapshot size")?,
            })
        })
        .collect()
}
