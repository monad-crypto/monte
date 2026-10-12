//! Shared capture pipeline for on-chain venues.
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
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value as JsonValue;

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

/// The venue-specific half of the pipeline.
pub(crate) trait OnchainVenue {
    /// Every market's book at a block boundary; persisted in the checkpoint.
    type State: Serialize + DeserializeOwned;

    /// Exchange name for the live feed, for example `CRYSTAL`.
    fn exchange(&self) -> &'static str;
    fn market_type(&self) -> &'static str;
    fn datasets(&self) -> Datasets;
    fn markets(&self) -> &[MarketKey];
    /// `eth_getLogs` filter objects, without the block range.
    fn log_filters(&self) -> Vec<JsonValue>;

    /// A book with no resting orders, used when there is no seed.
    fn empty_state(&self) -> Self::State;
    /// The resting book after block `at`, read from the chain, if the venue
    /// can. Without a seed, capture starts from an empty book.
    async fn seed(&self, at: &BlockRef) -> Result<Option<Self::State>>;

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

    /// Fit a resumed checkpoint's state to the current market list, seeding
    /// any market the checkpoint predates at block `at`. Called once when
    /// follow mode resumes, before the state is indexed by market, so a venue
    /// whose state is positional must reorder it here. The default accepts the
    /// checkpoint unchanged.
    async fn reconcile(&self, _state: &mut Self::State, _at: &BlockRef) -> Result<()> {
        Ok(())
    }
}
