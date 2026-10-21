//! Checking recorded Perpl snapshots against the chain's own book.
//!
//! A backfill chunk can be wrong in ways nothing about the run shows: the
//! right number of segments land in the right windows, every process exits
//! zero, and the books inside are simply not what the chain held. Three
//! separate bugs have produced exactly that, and each was caught by noticing
//! a log line rather than by reading the data.
//!
//! This reads the data. It parses the archived snapshots with the recorder's
//! own parser, walks the contract at the block each one names, and compares
//! the resting orders. The walk does not go through the recorder's reducer,
//! so agreement is evidence from outside the thing being tested.
use super::*;
use crate::avro_files::discover_avro_files_at_or_before;
use crate::evm_rpc::{EvmRpcClient, is_contract_revert};

/// What a single snapshot comparison found.
pub(super) struct Mismatch {
    pub(super) market_id: u64,
    pub(super) block_number: u64,
    /// Orders the archive holds that the chain does not, as `account:order`.
    pub(super) only_archived: Vec<String>,
    /// Orders the chain holds that the archive does not.
    pub(super) only_on_chain: Vec<String>,
    /// Orders both hold at a different price or size.
    pub(super) differing: Vec<String>,
}

impl Mismatch {
    fn is_empty(&self) -> bool {
        self.only_archived.is_empty() && self.only_on_chain.is_empty() && self.differing.is_empty()
    }

    fn describe(&self) -> String {
        let sample = |label: &str, ids: &[String]| match ids.len() {
            0 => String::new(),
            n => format!(
                " {label}={n}{}",
                match ids.len() > 4 {
                    true => format!(" [{}, ...]", ids[..4].join(", ")),
                    false => format!(" [{}]", ids.join(", ")),
                }
            ),
        };
        format!(
            "market {} at block {}:{}{}{}",
            self.market_id,
            self.block_number,
            sample("only-archived", &self.only_archived),
            sample("only-on-chain", &self.only_on_chain),
            sample("differing", &self.differing),
        )
    }
}

/// One order's identity and the part of it that has to agree.
fn resting(book: &PerplMarketState) -> BTreeMap<String, (BookSide, BigUint, BigUint)> {
    book.orders
        .iter()
        .map(|(key, order)| {
            (
                perpl_order_id(key.account_id, key.order_id),
                (order.side, order.price_raw.clone(), order.lot_raw.clone()),
            )
        })
        .collect()
}

/// Compare one archived snapshot against the chain at the block it names.
async fn compare_at(
    rpc: &EvmRpcClient,
    instance_address: &Address20,
    config: &MarketConfig,
    archived: &PerplMarketState,
    block_number: u64,
) -> Result<Mismatch> {
    // A market listed later than this block does not exist here and the
    // contract reverts. Its book was empty, so compare against that: an
    // archive holding orders there is itself the mismatch worth reporting.
    let mut chain = match seed::walk_market(rpc, instance_address, block_number, config).await {
        Ok(chain) => chain,
        Err(error) if is_contract_revert(&error) => PerplMarketState {
            market_id: config.id,
            ..Default::default()
        },
        Err(error) => return Err(error),
    };
    // The recorder drops an expired order at the end of its expiry block, so
    // the archive's book is the walk minus what expired by then. Without this
    // every snapshot would differ by orders the contract has not collected.
    chain.prune_expired_before(config, block_number.saturating_add(1), 0, None)?;

    let (archived, chain) = (resting(archived), resting(&chain));
    let mut mismatch = Mismatch {
        market_id: config.id,
        block_number,
        only_archived: Vec::new(),
        only_on_chain: Vec::new(),
        differing: Vec::new(),
    };
    for (id, value) in &archived {
        match chain.get(id) {
            None => mismatch.only_archived.push(id.clone()),
            Some(other) if other != value => mismatch.differing.push(id.clone()),
            Some(_) => {}
        }
    }
    for id in chain.keys() {
        if !archived.contains_key(id) {
            mismatch.only_on_chain.push(id.clone());
        }
    }
    Ok(mismatch)
}

/// Every snapshot timestamp the archive holds for `config`, oldest first.
fn snapshot_timestamps(root: &Path, config: &MarketConfig, since_ns: i64) -> Result<Vec<i64>> {
    let partition = market_data_partition_root(root, "orderbook_snapshots", config.id);
    let mut stamps = Vec::new();
    for path in discover_avro_files_at_or_before(&partition, i64::MAX)? {
        let Some(name) = path.file_stem().and_then(|name| name.to_str()) else {
            continue;
        };
        // Segment names are `<start_ns>_<stop_ns>`; sampling one snapshot per
        // segment is enough to catch a book that is wrong, which is wrong for
        // a whole range rather than for one minute.
        if let Some((_, stop)) = name.split_once('_') {
            if let Ok(stop) = stop.parse::<i64>() {
                let stamp = stop.saturating_sub(1);
                if stamp >= since_ns {
                    stamps.push(stamp);
                }
            }
        }
    }
    stamps.sort_unstable();
    Ok(stamps)
}

/// Check `samples` snapshots per market, spread across what the archive holds.
///
/// `since_ns` ignores anything older, so a run can check only what it just
/// wrote rather than everything the root happens to contain.
///
/// Returns every mismatch found. An empty result means the recorded books
/// matched the chain at every block checked.
pub(super) async fn verify(
    rpc: &EvmRpcClient,
    instance_address: &Address20,
    root: &Path,
    configs: &[MarketConfig],
    samples: usize,
    since_ns: i64,
) -> Result<Vec<Mismatch>> {
    let mut mismatches = Vec::new();
    let mut checked = 0;
    for config in configs {
        let stamps = snapshot_timestamps(root, config, since_ns)?;
        if stamps.is_empty() {
            println!("  market {:<4} no snapshots in range", config.id);
            continue;
        }
        // Spread the samples over the range rather than clustering at one
        // end: a seed that was wrong shows at the start, drift shows later.
        let step = stamps.len().div_ceil(samples.max(1)).max(1);
        let mut market_checked = 0;
        let mut market_bad = 0;
        for stamp in stamps.iter().step_by(step).take(samples) {
            let Some((archived, Some(block_number), _)) = newest_snapshot(root, config, *stamp)?
            else {
                continue;
            };
            let mismatch =
                compare_at(rpc, instance_address, config, &archived, block_number).await?;
            market_checked += 1;
            checked += 1;
            if !mismatch.is_empty() {
                market_bad += 1;
                println!("  MISMATCH {}", mismatch.describe());
                mismatches.push(mismatch);
            }
        }
        println!(
            "  market {:<4} {market_checked} snapshots checked, {market_bad} mismatched",
            config.id
        );
    }
    println!(
        "{checked} snapshots checked, {} mismatched",
        mismatches.len()
    );
    Ok(mismatches)
}
