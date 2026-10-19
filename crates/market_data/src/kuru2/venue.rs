//! KURU2 as an [`OnchainVenue`] for the shared capture engine.
//!
//! One book per market feeds the archive (a row per record, a snapshot every
//! minute) and the live feed. The chain has no per-order book to read, so a
//! restart seeds from the archive's newest snapshot, and a fresh archive must
//! start at the markets' deployment, where an empty book is the truth.
use super::book::Kuru2Book;
use super::chain::l2_book;
use super::events::{MARKET_TOPIC0S, decode_log};
use super::store::{
    INCREMENTAL, ROOT_DIR, SNAPSHOT, StoredSnapshot, read_snapshot_file, snapshot_partition_root,
    to_stored_event,
};
use super::{Kuru2Config, Kuru2Market};
use crate::avro_files::discover_avro_files_at_or_before;
use crate::evm_rpc::{EvmRpcClient, RpcLog};
use crate::onchain::{
    BlockOutput, BlockRef, DatasetSpec, Datasets, MarketKey, OnchainVenue, Seed, SeedBlock,
};
use algo_mm_engine::MarketDataUpdate;
use anyhow::{Context, Result, bail};
use apache_avro::types::Value as AvroValue;
use serde_json::{Value as JsonValue, json};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// Levels per side compared with `getL2Book` once per window.
const VERIFY_LEVELS: usize = 10;
/// Only blocks this recent are checked: a backfill's blocks are older than the
/// state most RPC providers keep.
const VERIFY_MAX_AGE_NS: i64 = 10 * 60 * 1_000_000_000;

pub(crate) struct Kuru2Venue {
    config: Kuru2Config,
    rpc: EvmRpcClient,
    markets: Vec<MarketKey>,
    /// Market address (lowercase) per market index, for matching a log.
    addresses: Vec<String>,
}

/// Every configured market's book, in config order.
pub(crate) struct Kuru2State {
    pub(crate) books: Vec<Kuru2Book>,
}

impl Kuru2Venue {
    pub(crate) fn new(config: Kuru2Config, rpc: EvmRpcClient) -> Self {
        let addresses: Vec<String> = config
            .markets
            .iter()
            .map(|market| market.address.to_ascii_lowercase())
            .collect();
        let markets = config
            .markets
            .iter()
            .zip(&addresses)
            .map(|(market, address)| MarketKey {
                dir: address.clone(),
                instrument: market.instrument(),
                symbol: market.symbol.clone(),
            })
            .collect();
        Self {
            config,
            rpc,
            markets,
            addresses,
        }
    }
}

/// `market`'s newest archived snapshot at or before `target_ns`.
fn newest_snapshot(
    root: &Path,
    market: &Kuru2Market,
    target_ns: i64,
) -> Result<Option<StoredSnapshot>> {
    let partition = snapshot_partition_root(root, &market.address.to_ascii_lowercase());
    for path in discover_avro_files_at_or_before(&partition, target_ns)? {
        let newest = read_snapshot_file(&path)?
            .into_iter()
            .filter(|snapshot| snapshot.snapshot_timestamp_ns <= target_ns)
            .max_by_key(|snapshot| snapshot.snapshot_timestamp_ns);
        if newest.is_some() {
            return Ok(newest);
        }
    }
    Ok(None)
}

/// Every market's book from one archived snapshot boundary at or before
/// `target_ns`, and the block it is valid as of. `None` when nothing is
/// archived.
///
/// Markets snapshot together, but a writer stopped while publishing a window
/// leaves some markets a window ahead of others. Every book must be valid as
/// of the same block, since capture resumes after it, so all are read at the
/// newest boundary that every archived market reached.
pub(crate) fn recover(
    root: &Path,
    markets: &[Kuru2Market],
    target_ns: i64,
) -> Result<Option<Seed<Kuru2State>>> {
    let newest = markets
        .iter()
        .map(|market| newest_snapshot(root, market, target_ns))
        .collect::<Result<Vec<_>>>()?;
    let Some(common_ns) = newest
        .iter()
        .flatten()
        .map(|snapshot| snapshot.snapshot_timestamp_ns)
        .min()
    else {
        return Ok(None);
    };
    let mut books = Vec::with_capacity(markets.len());
    let mut at: Option<u64> = None;
    let mut missing = Vec::new();
    for (market, newest) in markets.iter().zip(newest) {
        let snapshot = match newest {
            Some(snapshot) if snapshot.snapshot_timestamp_ns == common_ns => Some(snapshot),
            Some(_) => newest_snapshot(root, market, common_ns)?,
            None => None,
        };
        match snapshot {
            Some(snapshot) => {
                let block = u64::try_from(snapshot.block_number)?;
                if at.is_some_and(|at| at != block) {
                    bail!(
                        "KURU2 {}: snapshot at {common_ns} is of block {block}, not {}",
                        market.symbol,
                        at.unwrap_or_default()
                    );
                }
                at = Some(block);
                books.push(Kuru2Book::from_snapshot(market.clone(), &snapshot)?);
            }
            None => {
                missing.push(market.symbol.clone());
                books.push(Kuru2Book::new(market.clone()));
            }
        }
    }
    let at = at.context("KURU2 snapshots vanished while recovering")?;
    if !missing.is_empty() {
        // A market added to a running archive. Empty is right only if it was
        // deployed after this point; the window check reports it otherwise.
        eprintln!(
            "KURU2: no archived snapshot for {}; starting their books empty at block {at}",
            missing.join(", ")
        );
    }
    Ok(Some(Seed {
        at: SeedBlock::At(at),
        state: Kuru2State { books },
    }))
}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as i64)
        .unwrap_or(0)
}

impl OnchainVenue for Kuru2Venue {
    type State = Kuru2State;

    fn exchange(&self) -> &'static str {
        "KURU2"
    }

    fn market_type(&self) -> &'static str {
        "spot"
    }

    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: ROOT_DIR,
            incremental: DatasetSpec {
                name: "incremental",
                schema: &INCREMENTAL,
            },
            snapshot: DatasetSpec {
                name: "snapshot",
                schema: &SNAPSHOT,
            },
        }
    }

    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }

    /// One filter per market: the ClickHouse source takes a single address.
    fn log_filters(&self) -> Vec<JsonValue> {
        self.addresses
            .iter()
            .map(|address| json!({"address": address, "topics": [MARKET_TOPIC0S]}))
            .collect()
    }

    fn empty_state(&self) -> Kuru2State {
        Kuru2State {
            books: self
                .config
                .markets
                .iter()
                .cloned()
                .map(Kuru2Book::new)
                .collect(),
        }
    }

    async fn seed(&self, root: &Path, at: Option<&BlockRef>) -> Result<Option<Seed<Kuru2State>>> {
        let target_ns = at.map_or(i64::MAX, |at| at.timestamp_ns);
        recover(root, &self.config.markets, target_ns)
    }

    fn apply_block(
        &mut self,
        state: &mut Kuru2State,
        block: &BlockRef,
        logs: &[RpcLog],
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        for log in logs {
            let Some(address) = log.address.as_deref() else {
                continue;
            };
            let Some(index) = self
                .addresses
                .iter()
                .position(|known| known.eq_ignore_ascii_case(address))
            else {
                continue;
            };
            let records = decode_log(log, block.timestamp_ns).with_context(|| {
                format!(
                    "failed to decode KURU2 log {}:{}",
                    log.transaction_hash, log.log_index
                )
            })?;
            for record in &records {
                output
                    .rows
                    .push((index, apache_avro::to_value(to_stored_event(record))?));
                for update in state.books[index].apply(record) {
                    output.live.push((index, update));
                }
            }
        }
        Ok(output)
    }

    fn snapshot(
        &self,
        state: &Kuru2State,
        market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        let snapshot = state.books[market].stored_snapshot(timestamp_ns, at.number, &at.hash);
        apache_avro::to_value(snapshot)
            .context("failed to encode KURU2 snapshot")
            .map(Some)
    }

    fn live_snapshot(
        &self,
        state: &Kuru2State,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        let snapshot = state.books[market].book_snapshot(timestamp_ns as u64);
        Some(MarketDataUpdate::kuru2_order_book_snapshot(snapshot))
    }

    /// Compare the top of each book with `getL2Book`. The book cannot be
    /// repaired from an aggregate view, so a difference is reported, loudly,
    /// rather than fixed; a failed check never stops capture.
    async fn verify(&self, state: &mut Kuru2State, at: &BlockRef) -> Result<()> {
        if now_ns() - at.timestamp_ns > VERIFY_MAX_AGE_NS {
            return Ok(());
        }
        for book in &state.books {
            let market = book.market();
            match l2_book(&self.rpc, market, VERIFY_LEVELS, at.number).await {
                Ok(chain) => {
                    let local = book.top_levels(VERIFY_LEVELS);
                    if local != chain {
                        eprintln!(
                            "KURU2 {}: book differs from getL2Book after block {}: \
                             local {local:?}, chain {chain:?}",
                            market.symbol, at.number
                        );
                    }
                }
                Err(error) => eprintln!(
                    "KURU2 {}: getL2Book check after block {} failed: {error:#}",
                    market.symbol, at.number
                ),
            }
        }
        Ok(())
    }
}
