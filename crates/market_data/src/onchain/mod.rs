//! Shared recording pipeline for on-chain venues.
//!
//! The [`engine`] owns everything that is the same for every venue: following
//! finalized blocks, fetching and ordering logs, one immutable file per market
//! per UTC window (`SEGMENT_SECONDS`), a book snapshot every minute, the
//! checkpoint that makes restarts exactly-once, the segment spool, and the live
//! NATS feed. A venue plugs in through [`OnchainVenue`]: which logs to fetch,
//! how a block's logs change its book, and how to snapshot or seed that book.
pub(crate) mod engine;
pub(crate) mod files;
pub(crate) mod live;
pub(crate) mod run;
pub(crate) mod source;

use crate::evm_rpc::RpcLog;
use algo_mm_engine::MarketDataUpdate;
use anyhow::Result;
use apache_avro::{Schema, types::Value as AvroValue};
use serde_json::Value as JsonValue;
use std::path::Path;

/// The incremental row field holding when the recorder received the row's
/// block. Every on-chain venue's incremental schema ends with it.
pub(crate) const RECEIVED_TIMESTAMP_FIELD: &str = "receivedTimestampNs";

/// The receive-time field of a row whose block was not received live: a
/// backfill, a catch-up, or a window re-fetched after a restart. A venue
/// builds its rows with it so they match the schema on their own; the engine
/// stamps it on the rows of blocks it receives live.
pub(crate) fn unreceived_field() -> (String, AvroValue) {
    (
        RECEIVED_TIMESTAMP_FIELD.to_owned(),
        AvroValue::Union(0, Box::new(AvroValue::Null)),
    )
}

/// A block's number, hash, and timestamp.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct BlockRef {
    pub number: u64,
    pub hash: String,
    pub timestamp_ns: i64,
}

/// One market's place in the archive.
#[derive(Clone, Debug)]
pub(crate) struct MarketKey {
    /// Directory name under each dataset, for example the market address.
    pub dir: String,
    /// Instrument id, for example `CRYSTAL.MONUSDC`.
    pub instrument: String,
    /// Symbol used for the live NATS subject, for example `MONUSDC`.
    pub symbol: String,
}

/// An Avro dataset: its directory name and row schema.
#[derive(Clone, Copy)]
pub(crate) struct DatasetSpec {
    pub name: &'static str,
    pub schema: &'static Schema,
}

/// Where a venue's archive lives.
#[derive(Clone, Copy)]
pub(crate) struct Datasets {
    /// Directory under `MARKET_DATA_ROOT`, for example `crystal`.
    pub root_dir: &'static str,
    pub incremental: DatasetSpec,
    pub snapshot: DatasetSpec,
}

/// What applying one block produced, by market index.
#[derive(Default)]
pub(crate) struct BlockOutput {
    /// Incremental Avro rows, in chain order.
    pub rows: Vec<(usize, AvroValue)>,
    /// Normalized updates for the live feed.
    pub live: Vec<(usize, MarketDataUpdate)>,
}

/// The block a recovered book is valid as of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SeedBlock {
    /// The snapshot recorded the block it was taken at.
    At(u64),
    /// The snapshot predates `snapshotBlockNumber`, so the book is readable
    /// but there is no honest way to say where to resume it from. Guessing
    /// from the newest event each market happened to see is what let a quiet
    /// market drag the resume point back and hand record an empty book.
    Unknown,
}

/// A recovered book, and the number of the block it is valid as of. The
/// engine fetches that block's header, so a venue never synthesises one.
pub(crate) struct Seed<S> {
    pub at: SeedBlock,
    pub state: S,
}

/// The venue-specific half of the pipeline.
pub(crate) trait OnchainVenue {
    /// Every market's book at a block boundary.
    type State;

    /// Exchange name for the live feed, for example `CRYSTAL`.
    fn exchange(&self) -> &'static str;
    fn market_type(&self) -> &'static str;
    /// The incremental schema must have a nullable `receivedTimestampNs`
    /// ([`RECEIVED_TIMESTAMP_FIELD`]): the engine sets it on every row, to
    /// when the block was received live, else null.
    fn datasets(&self) -> Datasets;
    fn markets(&self) -> &[MarketKey];
    /// `eth_getLogs` filter objects, without the block range.
    fn log_filters(&self) -> Vec<JsonValue>;

    /// A book with no resting orders, used when there is nothing to recover.
    fn empty_state(&self) -> Self::State;

    /// Recover the book, and say which block it is valid as of.
    ///
    /// `at` is the block to recover as of, for a bounded backfill; `None` asks
    /// for the latest the venue can reach, which is how live recording resumes.
    /// A venue recovers from the chain if it can read its book there, else
    /// from its own archive under `root`: the newest snapshot at or before the
    /// target, with the archived increments after it replayed forward.
    /// `None` when there is nothing to recover, and recording starts empty.
    async fn seed(&self, root: &Path, at: Option<&BlockRef>) -> Result<Option<Seed<Self::State>>>;

    /// Apply one block's logs, in chain order, to the book.
    fn apply_block(
        &mut self,
        state: &mut Self::State,
        block: &BlockRef,
        logs: &[RpcLog],
    ) -> Result<BlockOutput>;

    /// Archive snapshot row of `market`'s book after block `at`, stamped
    /// `timestamp_ns`. `None` declines the snapshot, for a venue that bounds
    /// which timestamps it persists.
    fn snapshot(
        &self,
        state: &Self::State,
        market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>>;

    /// Live-feed snapshot of `market`'s book, if the venue publishes one.
    fn live_snapshot(
        &self,
        state: &Self::State,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate>;

    /// Persist whatever a venue cannot rebuild from its archive. Called after
    /// each window is published. Most venues need nothing: their book comes
    /// from the archive, and a row records everything a consumer reads.
    fn persist(&self, _root: &Path, _state: &Self::State) -> Result<()> {
        Ok(())
    }

    /// Compare the book with the chain after block `at` and repair drift.
    /// Called once per window; the default does nothing.
    async fn verify(&self, _state: &mut Self::State, _at: &BlockRef) -> Result<()> {
        Ok(())
    }

    /// The next block after `after` this venue must act on even when it has
    /// no logs there, for example an order expiry that records its own row.
    /// The engine applies that block with an empty log slice, and asks again
    /// after each block, so applying one may schedule another. `None`, the
    /// default, means a venue only ever acts on blocks that carry its logs.
    fn next_scheduled_block(&self, _state: &Self::State, _after: u64) -> Option<u64> {
        None
    }

    /// Pick up a market-list change, for example from a config watcher, and
    /// prepare any new market's book as of block `at`. Returns whether
    /// [`Self::markets`] changed.
    ///
    /// Called between blocks, never inside one, so the engine can resize its
    /// per-market buffers at a point where no block is half applied. A market
    /// that joins partway through a window gets a partial first file, like the
    /// first window of a run; a market that leaves keeps its buffered rows
    /// until that window is published, then drops out. The default never
    /// changes the list.
    async fn poll_markets(&mut self, _state: &mut Self::State, _at: &BlockRef) -> Result<bool> {
        Ok(false)
    }
}
