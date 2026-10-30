//! Order-by-order KURU2 replay, on the shared on-chain replay skeleton.
use super::Kuru2Config;
use super::book::Kuru2Book;
use super::store::{
    StoredEvent, StoredSnapshot, from_stored_event, incremental_partition_root,
    newest_snapshot_at_or_before,
};
use crate::replay::canonical_market_data_config_path;
use crate::replay::continuation::ReplayContinuation;
use crate::replay::onchain::{OnchainReplay, Seeded, load_packets};
use crate::replay::segments::Segments;
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::{MarketDataPacket, MarketDataUpdate};
use anyhow::{Context, Result};
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use crate::replay::HistoricalReplayProfile;

/// One configured market, ready to replay.
struct Kuru2Replay {
    market: super::Kuru2Market,
    address: String,
}

impl OnchainReplay for Kuru2Replay {
    type Row = StoredEvent;
    type Snapshot = StoredSnapshot;
    type Book = Kuru2Book;
    /// Block, transaction, log, then the record's index within its log.
    type Position = (u64, u64, u64, u32);
    type Log = (i64, i64, i64);

    const VENUE: &'static str = "KURU2";

    fn incremental_root(&self, root: &Path) -> PathBuf {
        incremental_partition_root(root, &self.address)
    }

    fn read_rows<'s>(&self, segments: &'s mut Segments, path: &Path) -> Result<&'s [StoredEvent]> {
        segments.rows(path).context("invalid Kuru2MarketEvent")
    }

    fn newest_snapshot(&self, root: &Path, target_ns: i64) -> Result<Option<StoredSnapshot>> {
        newest_snapshot_at_or_before(root, &self.address, target_ns)
    }

    fn seed(&self, snapshot: StoredSnapshot) -> Result<Seeded<Kuru2Book, Self::Position>> {
        let book = Kuru2Book::from_snapshot(self.market.clone(), &snapshot)?;
        let update = MarketDataUpdate::kuru2_order_book_snapshot(
            book.book_snapshot(snapshot.snapshot_timestamp_ns as u64),
        );
        Ok(Seeded {
            book,
            snapshot: update,
            timestamp_ns: snapshot.snapshot_timestamp_ns,
            // The snapshot reflects every record through its block.
            position: (
                u64::try_from(snapshot.block_number)?,
                u64::MAX,
                u64::MAX,
                u32::MAX,
            ),
        })
    }

    fn empty_book(&self) -> Kuru2Book {
        Kuru2Book::new(self.market.clone())
    }

    fn row_timestamp_ns(row: &StoredEvent) -> i64 {
        row.timestamp_ns
    }

    fn row_received_timestamp_ns(row: &StoredEvent) -> Option<i64> {
        row.received_timestamp_ns
    }

    fn row_position(row: &StoredEvent) -> Self::Position {
        (
            row.block_number as u64,
            row.transaction_index as u64,
            row.log_index as u64,
            row.record_index as u32,
        )
    }

    fn row_log(row: &StoredEvent) -> Self::Log {
        (row.block_number, row.transaction_index, row.log_index)
    }

    fn apply(book: &mut Kuru2Book, row: StoredEvent) -> Result<Vec<MarketDataUpdate>> {
        Ok(book.apply(&from_stored_event(&row)?))
    }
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
        let venue = Kuru2Replay {
            market: market.clone(),
            address: market.address.to_ascii_lowercase(),
        };
        load_packets(
            &venue,
            root,
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
        )
    }
}
