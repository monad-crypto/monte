//! The shared capture loop.
//!
//! Blocks are processed in order. Every `SNAPSHOT_SECONDS` boundary (one
//! minute) each market's book is snapshotted as it stood after the last block
//! before the boundary. Every `SEGMENT_SECONDS` boundary (15 minutes) the
//! window's incremental rows and snapshots are published as one immutable file
//! per market and dataset, named `{window_start}_{window_end}` so consecutive
//! files leave no gap, and follow mode checkpoints the book. A restart resumes
//! from that checkpoint and re-fetches the open window, so no row is written
//! twice or lost.
use super::files::{WindowFile, publish};
use super::live::LiveSink;
use super::source::LogSource;
use super::{BlockRef, MarketKey, OnchainVenue};
use crate::evm_rpc::{RpcLog, parse_hex_u64};
use anyhow::{Context, Result, ensure};
use apache_avro::{Codec, types::Value as AvroValue};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
};

/// Settings shared by every venue.
pub(crate) struct EngineSettings<'a> {
    pub root: &'a Path,
    /// File window (`SEGMENT_SECONDS`), 900s in production.
    pub segment_ns: i64,
    /// Snapshot interval, one minute.
    pub snapshot_ns: i64,
    /// Blocks per `eth_getLogs` request; the RPC caps the span near 100.
    pub batch: u64,
    pub codec: Codec,
    pub spool: Option<&'a Path>,
    /// Follow mode checkpoints and publishes live updates; bounded runs do
    /// neither.
    pub follow: bool,
}

#[derive(Serialize, Deserialize)]
struct Checkpoint<S> {
    /// Last block of the last published window.
    last_published_block: BlockRef,
    /// Start of the window being filled.
    window_start_ns: i64,
    state: S,
}

fn checkpoint_path(settings: &EngineSettings<'_>, root_dir: &str) -> PathBuf {
    settings
        .root
        .join(root_dir)
        .join("checkpoint")
        .join("engine.json")
}

/// One market's buffered rows for the open window.
struct MarketWindow {
    key: MarketKey,
    /// File name start: the window start, or the time the market joined when
    /// it came in partway through the window.
    file_start_ns: i64,
    rows: Vec<AvroValue>,
    snapshots: Vec<AvroValue>,
}

struct Window {
    start_ns: i64,
    /// Buffers keyed by `MarketKey.dir`, the market's archive directory and so
    /// unique within a venue. Keying rather than indexing by position is what
    /// lets the market list change between blocks: a market that leaves the
    /// config keeps its buffer until the window is published, then drops out
    /// when the next window is built from the current list.
    markets: BTreeMap<String, MarketWindow>,
}

pub(crate) struct Engine<V: OnchainVenue> {
    venue: V,
    state: V::State,
    next_block: u64,
    /// Last block applied to `state`.
    last_block: BlockRef,
    window: Window,
    next_boundary_ns: i64,
    live: bool,
}

impl MarketWindow {
    fn new(key: MarketKey, file_start_ns: i64) -> Self {
        Self {
            key,
            file_start_ns,
            rows: Vec::new(),
            snapshots: Vec::new(),
        }
    }
}

impl<V: OnchainVenue> Engine<V> {
    /// Resume from the checkpoint in follow mode, or start at `start` from a
    /// seeded (or empty) book.
    pub(crate) async fn open(
        venue: V,
        source: &impl LogSource,
        settings: &EngineSettings<'_>,
        start: u64,
    ) -> Result<Self> {
        let path = checkpoint_path(settings, venue.datasets().root_dir);
        if settings.follow && path.exists() {
            let raw =
                fs::read(&path).with_context(|| format!("failed to read {}", path.display()))?;
            let checkpoint: Checkpoint<V::State> = serde_json::from_slice(&raw)
                .with_context(|| format!("failed to decode {}", path.display()))?;
            if checkpoint.last_published_block.number + 1 >= start {
                let mut engine =
                    Self::new(venue, checkpoint.state, checkpoint.last_published_block);
                // The market list may have changed while the writer was down;
                // fit the checkpoint to it before anything indexes by market.
                engine
                    .venue
                    .reconcile(&mut engine.state, &engine.last_block)
                    .await?;
                engine.window =
                    engine.window_at(checkpoint.window_start_ns, checkpoint.window_start_ns);
                engine.boundary(settings, checkpoint.window_start_ns)?;
                return Ok(engine);
            }
            eprintln!("START_BLOCK {start} is past the checkpoint; starting fresh with a new seed");
        }
        ensure!(start > 0, "START_BLOCK must be positive");
        let before = source.block(start - 1).await?;
        let state = match venue.seed(&before).await? {
            Some(state) => state,
            None => {
                eprintln!("{}: no seed; starting from an empty book", venue.exchange());
                venue.empty_state()
            }
        };
        let first = source.block(start).await?;
        let mut engine = Self::new(venue, state, before.clone());
        let window_start = floor(first.timestamp_ns, settings.segment_ns);
        let file_start = match before.timestamp_ns < window_start {
            true => window_start,
            false => first.timestamp_ns,
        };
        engine.window = engine.window_at(window_start, file_start);
        engine.boundary(settings, file_start)?;
        Ok(engine)
    }

    fn new(venue: V, state: V::State, last_block: BlockRef) -> Self {
        Self {
            venue,
            state,
            next_block: last_block.number + 1,
            last_block,
            window: Window {
                start_ns: 0,
                markets: BTreeMap::new(),
            },
            next_boundary_ns: 0,
            live: false,
        }
    }

    /// An empty window holding a buffer for every market configured now.
    fn window_at(&self, start_ns: i64, file_start_ns: i64) -> Window {
        let markets = self
            .venue
            .markets()
            .iter()
            .map(|key| {
                (
                    key.dir.clone(),
                    MarketWindow::new(key.clone(), file_start_ns),
                )
            })
            .collect();
        Window { start_ns, markets }
    }

    /// Give any market that joined since the last check a buffer, starting its
    /// first file at `at_ns`. Returns their indices in the current list. A
    /// market that left keeps its buffer so the open window still publishes.
    fn sync_markets(&mut self, at_ns: i64) -> Vec<usize> {
        // A market that joins before the window's first block is processed
        // still covers the whole window, as in `open`.
        let file_start_ns = at_ns.max(self.window.start_ns);
        let mut added = Vec::new();
        for (index, key) in self.venue.markets().iter().enumerate() {
            if !self.window.markets.contains_key(&key.dir) {
                self.window.markets.insert(
                    key.dir.clone(),
                    MarketWindow::new(key.clone(), file_start_ns),
                );
                added.push(index);
            }
        }
        added
    }

    pub(crate) fn next_block(&self) -> u64 {
        self.next_block
    }

    /// Start publishing to the live feed, beginning with a snapshot of every
    /// market. Called once follow mode has caught up, so a restart's re-fetch
    /// of the open window is never republished.
    pub(crate) fn start_live(&mut self, sink: &mut impl LiveSink) {
        self.live = true;
        let at = self.last_block.timestamp_ns;
        self.publish_live_snapshots(sink, at);
    }

    /// Capture through block `end` (inclusive).
    pub(crate) async fn capture_to(
        &mut self,
        source: &impl LogSource,
        settings: &EngineSettings<'_>,
        sink: &mut impl LiveSink,
        end: u64,
    ) -> Result<()> {
        let mut filters = self.venue.log_filters();
        while self.next_block <= end {
            // Between blocks is the only safe point to change the market list:
            // no block is half applied, so a new market's rows start at a block
            // boundary and the filters match what is about to be fetched.
            let at = self.last_block.clone();
            if self.venue.poll_markets(&mut self.state, &at).await? {
                filters = self.venue.log_filters();
                let added = self.sync_markets(at.timestamp_ns);
                if self.live {
                    for index in added {
                        self.publish_live_snapshot(sink, index, at.timestamp_ns);
                    }
                }
            }
            let (from, to) = (
                self.next_block,
                end.min(self.next_block + settings.batch - 1),
            );
            let mut blocks = group_by_block(source.logs(&filters, from, to).await?);
            let to_block = source.block(to).await?;
            let mut lo = from;
            while self.next_boundary_ns <= to_block.timestamp_ns {
                let boundary =
                    first_block_at_or_after(source, lo, to, self.next_boundary_ns).await?;
                let later = blocks.split_off(&boundary);
                self.apply(
                    source,
                    sink,
                    std::mem::replace(&mut blocks, later),
                    boundary - 1,
                )
                .await?;
                self.last_block = source.block(boundary - 1).await?;
                if self.next_boundary_ns == self.window.start_ns + settings.segment_ns {
                    // Verify before publishing: the window's rows are already
                    // buffered, so a repair cannot change them, but it must
                    // reach the checkpoint that `publish_window` writes.
                    self.venue.verify(&mut self.state, &self.last_block).await?;
                    self.publish_window(settings, self.next_boundary_ns)?;
                    let start = self.next_boundary_ns;
                    self.window = self.window_at(start, start);
                }
                let boundary_ns = self.next_boundary_ns;
                self.boundary(settings, boundary_ns)?;
                if self.live {
                    self.publish_live_snapshots(sink, boundary_ns);
                }
                lo = boundary;
            }
            self.apply(source, sink, blocks, to).await?;
            self.last_block = to_block;
            self.next_block = to + 1;
        }
        Ok(())
    }

    /// Publish the open window as it stands; a bounded run ends with this.
    /// The file ends at the last applied block, or at the window end when that
    /// block was the window's last, so adjacent bounded runs leave no gap.
    pub(crate) async fn finish(
        &mut self,
        source: &impl LogSource,
        settings: &EngineSettings<'_>,
    ) -> Result<()> {
        let window_end = self.window.start_ns + settings.segment_ns;
        let next = source.block(self.last_block.number + 1).await;
        let end_ns = match next {
            Ok(next) if next.timestamp_ns >= window_end => window_end,
            _ => self.last_block.timestamp_ns,
        };
        self.publish_window(settings, end_ns)
    }

    /// Snapshot every market at `timestamp_ns` into the open window and
    /// schedule the next snapshot.
    fn boundary(&mut self, settings: &EngineSettings<'_>, timestamp_ns: i64) -> Result<()> {
        for index in 0..self.venue.markets().len() {
            let Some(row) =
                self.venue
                    .snapshot(&self.state, index, &self.last_block, timestamp_ns)?
            else {
                continue;
            };
            let Self { venue, window, .. } = self;
            let key = &venue.markets()[index];
            window
                .markets
                .entry(key.dir.clone())
                .or_insert_with(|| MarketWindow::new(key.clone(), timestamp_ns))
                .snapshots
                .push(row);
        }
        self.next_boundary_ns = floor(timestamp_ns, settings.snapshot_ns) + settings.snapshot_ns;
        Ok(())
    }

    fn publish_live_snapshots(&self, sink: &mut impl LiveSink, at: i64) {
        for index in 0..self.venue.markets().len() {
            self.publish_live_snapshot(sink, index, at);
        }
    }

    /// Publish one market's full book, so a consumer can start from it.
    fn publish_live_snapshot(&self, sink: &mut impl LiveSink, index: usize, at: i64) {
        if let Some(update) = self.venue.live_snapshot(&self.state, index, at) {
            sink.publish(
                self.venue.exchange(),
                self.venue.market_type(),
                &self.venue.markets()[index],
                at,
                vec![update],
            );
        }
    }

    async fn apply(
        &mut self,
        source: &impl LogSource,
        sink: &mut impl LiveSink,
        mut blocks: BTreeMap<u64, Vec<RpcLog>>,
        through: u64,
    ) -> Result<()> {
        loop {
            // A venue may need a block it has no logs in. Re-ask after each
            // one, since applying a block can schedule a later one.
            let scheduled = self
                .venue
                .next_scheduled_block(&self.state, self.last_block.number)
                .filter(|block| *block <= through);
            let next = blocks.keys().next().copied();
            let Some(number) = next.into_iter().chain(scheduled).min() else {
                break;
            };
            let logs = blocks.remove(&number).unwrap_or_default();
            let block = match block_ref_from_logs(number, &logs) {
                Some(block) => block,
                None => source.block(number).await?,
            };
            let output = self.venue.apply_block(&mut self.state, &block, &logs)?;
            let Self { venue, window, .. } = self;
            for (index, row) in output.rows {
                let key = &venue.markets()[index];
                // Look up before inserting: `entry` would clone the key on
                // every row, and this runs once per archived event. Measured
                // at ~13ns against ~27ns for the entry form.
                match window.markets.get_mut(&key.dir) {
                    Some(buffered) => buffered.rows.push(row),
                    None => {
                        let mut buffered = MarketWindow::new(key.clone(), block.timestamp_ns);
                        buffered.rows.push(row);
                        window.markets.insert(key.dir.clone(), buffered);
                    }
                }
            }
            if self.live && !output.live.is_empty() {
                let mut by_market: BTreeMap<usize, Vec<_>> = BTreeMap::new();
                for (index, update) in output.live {
                    by_market.entry(index).or_default().push(update);
                }
                for (index, updates) in by_market {
                    let market = &self.venue.markets()[index];
                    let (exchange, kind) = (self.venue.exchange(), self.venue.market_type());
                    sink.publish(exchange, kind, market, block.timestamp_ns, updates);
                }
            }
            self.last_block = block;
        }
        Ok(())
    }

    fn publish_window(&mut self, settings: &EngineSettings<'_>, end_ns: i64) -> Result<()> {
        let datasets = self.venue.datasets();
        let root = settings.root.join(datasets.root_dir);
        for buffered in self.window.markets.values() {
            let market = &buffered.key;
            let metadata = [
                ("exchange", self.venue.exchange().to_string()),
                ("instrument", market.instrument.clone()),
                ("market", market.dir.clone()),
                ("schema_version", "v1".to_string()),
            ];
            for (dataset, rows) in [
                (datasets.incremental, &buffered.rows),
                (datasets.snapshot, &buffered.snapshots),
            ] {
                let file = WindowFile {
                    market_dir: root.join(dataset.name).join(&market.dir),
                    start_ns: buffered.file_start_ns,
                    end_ns,
                    schema: dataset.schema,
                    rows,
                    metadata: &metadata,
                };
                publish(&file, settings.codec, settings.spool)?;
            }
        }
        if settings.follow {
            self.save_checkpoint(settings, end_ns)?;
        }
        Ok(())
    }

    fn save_checkpoint(&self, settings: &EngineSettings<'_>, window_start_ns: i64) -> Result<()> {
        let path = checkpoint_path(settings, self.venue.datasets().root_dir);
        let dir = path.parent().context("checkpoint path has no directory")?;
        fs::create_dir_all(dir)?;
        let checkpoint = Checkpoint {
            last_published_block: self.last_block.clone(),
            window_start_ns,
            state: &self.state,
        };
        let tmp = path.with_extension("json.tmp");
        let mut file = fs::File::create(&tmp)?;
        file.write_all(&serde_json::to_vec(&checkpoint)?)?;
        file.sync_all()?;
        fs::rename(&tmp, &path).with_context(|| format!("failed to replace {}", path.display()))
    }
}

fn floor(timestamp_ns: i64, interval_ns: i64) -> i64 {
    timestamp_ns.div_euclid(interval_ns) * interval_ns
}

fn group_by_block(logs: Vec<RpcLog>) -> BTreeMap<u64, Vec<RpcLog>> {
    let mut blocks: BTreeMap<u64, Vec<RpcLog>> = BTreeMap::new();
    for log in logs {
        let number = parse_hex_u64(&log.block_number).unwrap_or(0);
        blocks.entry(number).or_default().push(log);
    }
    blocks
}

/// The block's header fields as carried on its logs, when the RPC includes
/// them, saving a header request.
fn block_ref_from_logs(number: u64, logs: &[RpcLog]) -> Option<BlockRef> {
    let log = logs.first()?;
    let seconds = parse_hex_u64(log.block_timestamp.as_deref()?).ok()?;
    Some(BlockRef {
        number,
        hash: log.block_hash.clone()?,
        timestamp_ns: i64::try_from(seconds).ok()?.checked_mul(1_000_000_000)?,
    })
}

/// First block in `[lo, hi]` stamped at or after `target_ns`; `hi` must be.
async fn first_block_at_or_after(
    source: &impl LogSource,
    mut lo: u64,
    mut hi: u64,
    target_ns: i64,
) -> Result<u64> {
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if source.block(mid).await?.timestamp_ns < target_ns {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "engine_bench.rs"]
mod bench;
