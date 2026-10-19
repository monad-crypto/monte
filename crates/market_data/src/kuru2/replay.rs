//! Order-by-order KURU2 replay.
//!
//! Seeds the book from the newest snapshot at or before the requested start,
//! then applies archived records after that snapshot's block. For windowed
//! (continuation) replay the book and the last applied position carry across
//! calls, so each window returns only its new packets.
use super::Kuru2Config;
use super::book::Kuru2Book;
use super::store::{
    StoredSnapshot, from_stored_event, incremental_partition_root, read_incremental_file,
    read_snapshot_file, snapshot_partition_root,
};
use crate::avro_files::{
    discover_avro_files, discover_avro_files_at_or_before, ensure_avro_files_cover_end,
};
use crate::replay::continuation::ReplayContinuation;
use crate::replay::{canonical_market_data_config_path, collect_packets};
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::{MarketDataPacket, MarketDataUpdate};
use anyhow::{Context, Result, ensure};
use std::collections::HashSet;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use crate::replay::HistoricalReplayProfile;

/// A record's place in the chain: block, transaction, log, record.
type Position = (u64, u64, u64, u32);

/// Carried parser state for continuous (windowed) KURU2 replay.
#[derive(Default)]
pub(crate) struct Kuru2ReplayState {
    book: Option<Kuru2Book>,
    /// Newest position already applied, to dedupe across windows and to skip
    /// records the seed snapshot already reflects.
    last_position: Option<Position>,
}

pub(crate) struct Kuru2HistoricalSource {
    config: Kuru2Config,
}

impl Kuru2HistoricalSource {
    /// Config from `path`, else `KURU2_MARKET_DATA_CONFIG`, else the checked-in
    /// `kuru2-market-data.json`.
    pub(crate) fn new(path: Option<PathBuf>) -> Result<Self> {
        let path = path
            .or_else(|| std::env::var_os("KURU2_MARKET_DATA_CONFIG").map(PathBuf::from))
            .unwrap_or_else(|| canonical_market_data_config_path("kuru2-market-data.json"));
        Ok(Self {
            config: Kuru2Config::load(&path)?,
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
            .find(|market| market.instrument() == instrument.as_str())
            .context("KURU2 instrument is not configured")?;
        let address = market.address.to_ascii_lowercase();
        let start = i64::try_from(start_ns)?;
        let end = i64::try_from(end_ns)?;
        let continuing = continuation.as_ref().is_some_and(|state| state.initialized);

        let mut packets = Vec::new();
        let mut local = Kuru2ReplayState::default();
        let mut continuation = continuation;
        let state: &mut Kuru2ReplayState = match continuation.as_deref_mut() {
            Some(cont) => cont.book::<Kuru2ReplayState>(),
            None => &mut local,
        };

        let mut incremental_start = start;
        if !continuing {
            match latest_snapshot(root, &address, start)? {
                Some(snapshot) => {
                    let book = Kuru2Book::from_snapshot(market.clone(), &snapshot)?;
                    packets.push(MarketDataPacket::new(vec![
                        MarketDataUpdate::kuru2_order_book_snapshot(
                            book.book_snapshot(snapshot.snapshot_timestamp_ns as u64),
                        ),
                    ]));
                    state.book = Some(book);
                    // The snapshot reflects every record through its block.
                    state.last_position = Some((
                        u64::try_from(snapshot.block_number)?,
                        u64::MAX,
                        u64::MAX,
                        u32::MAX,
                    ));
                    incremental_start = incremental_start.min(snapshot.snapshot_timestamp_ns);
                }
                None => state.book = Some(Kuru2Book::new(market.clone())),
            }
        }
        let book = state
            .book
            .as_mut()
            .context("KURU2 replay state was not seeded")?;

        let files = discover_avro_files(
            &incremental_partition_root(root, &address),
            incremental_start,
            end,
        )?;
        if require_end_coverage && !continuing {
            ensure_avro_files_cover_end(&files, end, instrument.as_str())?;
        }
        ensure!(
            continuing || !files.is_empty() || state.last_position.is_some(),
            "no KURU2 archive files for {instrument}"
        );
        // A restart can re-cut a window from the same block, so two files may
        // hold the same log. A log's records are always published together, so
        // keep each log from the first file that has it.
        let mut rows = Vec::new();
        let mut published_logs = HashSet::new();
        for path in &files {
            let file_rows = read_incremental_file(path)?;
            let file_logs: HashSet<_> = file_rows
                .iter()
                .map(|row| (row.block_number, row.transaction_index, row.log_index))
                .collect();
            rows.extend(file_rows.into_iter().filter(|row| {
                !published_logs.contains(&(row.block_number, row.transaction_index, row.log_index))
            }));
            published_logs.extend(file_logs);
        }
        let position = |row: &super::store::StoredEvent| -> Position {
            (
                row.block_number as u64,
                row.transaction_index as u64,
                row.log_index as u64,
                row.record_index as u32,
            )
        };
        let floor = state.last_position;
        rows.retain(|row| {
            floor.is_none_or(|floor| position(row) > floor) && row.timestamp_ns < end
        });
        rows.sort_by_key(position);
        if let Some(last) = rows.last() {
            state.last_position = Some(position(last));
        }

        packets.extend(collect_packets(
            rows,
            |row| row.timestamp_ns,
            i64::MAX,
            |row| Ok(book.apply(&from_stored_event(&row)?)),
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
    for path in
        discover_avro_files_at_or_before(&snapshot_partition_root(root, address), target_ns)?
    {
        let best = read_snapshot_file(&path)?
            .into_iter()
            .filter(|snapshot| snapshot.snapshot_timestamp_ns <= target_ns)
            .max_by_key(|snapshot| snapshot.snapshot_timestamp_ns);
        if best.is_some() {
            return Ok(best);
        }
    }
    Ok(None)
}
