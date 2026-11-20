//! Recovering the recorder's book from the archive.
//!
//! A restart rebuilds the book from the newest archived snapshot. Snapshots
//! are written every minute, so the engine only has to re-record at most a
//! minute of blocks after it. (The chain's own book is readable, through
//! `getOrderIdIndex` and `getOrder`, but recovery does not use it.)
use super::*;
use crate::avro_decode::{Hex, RawBytes, read_rows};
use crate::avro_files::discover_avro_files_at_or_before;
use crate::onchain::files::{at_common_snapshot, newest_event_block_before};
use crate::onchain::{Seed, SeedBlock};
use serde::Deserialize;
use std::path::{Path, PathBuf};

pub(super) fn market_data_partition_root(root: &Path, dataset: &str, market_id: u64) -> PathBuf {
    root.join(PERPL_DATA_DIR_NAME)
        .join(dataset)
        .join(market_id.to_string())
}

/// An archived snapshot, as recovery reads it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ArchivedSnapshot {
    snapshot_timestamp_ns: i64,
    /// Absent from files written before it existed.
    snapshot_block_number: Option<i64>,
    last_block_number: Option<i64>,
    last_transaction_hash: Option<Hex>,
    last_log_index: Option<i64>,
    #[serde(default)]
    bids: Vec<ArchivedOrder>,
    #[serde(default)]
    asks: Vec<ArchivedOrder>,
}

/// One resting order, as the snapshot recorded it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedOrder {
    order_id: u64,
    account_id: u64,
    order_type: ArchivedOrderType,
    /// Unsigned, unlike the order events' decimals.
    price_raw: RawBytes,
    lot_raw: RawBytes,
    expiry_block: Option<u64>,
    queue_sequence: u64,
    last_block_number: u64,
    last_log_index: u64,
}

/// The inverse of `OrderType::book_order_avro_enum`.
#[derive(Deserialize)]
enum ArchivedOrderType {
    OpenLong,
    OpenShort,
    CloseLong,
    CloseShort,
    Cancel,
    Unknown,
}

impl ArchivedOrder {
    fn active_order(self, config: &MarketConfig) -> Result<ActiveOrder> {
        let order_type = match self.order_type {
            ArchivedOrderType::OpenLong => OrderType::OpenLong,
            ArchivedOrderType::OpenShort => OrderType::OpenShort,
            ArchivedOrderType::CloseLong => OrderType::CloseLong,
            ArchivedOrderType::CloseShort => OrderType::CloseShort,
            ArchivedOrderType::Cancel => OrderType::Cancel,
            ArchivedOrderType::Unknown => bail!("a resting order cannot have type Unknown"),
        };
        let side = order_type
            .side()
            .context("a resting order's type must have a side")?;
        let price_raw = BigUint::from_bytes_be(self.price_raw.as_slice());
        let lot_raw = BigUint::from_bytes_be(self.lot_raw.as_slice());
        Ok(ActiveOrder {
            order_id: self.order_id,
            account_id: self.account_id,
            order_type,
            side,
            price: scaled_biguint_to_f64(&price_raw, config.price_decimals)?,
            lot: scaled_biguint_to_f64(&lot_raw, config.size_decimals)?,
            price_raw,
            lot_raw,
            expiry_block: self.expiry_block,
            queue_sequence: self.queue_sequence,
            last_block_number: self.last_block_number,
            last_log_index: self.last_log_index,
        })
    }
}

impl ArchivedSnapshot {
    /// The market's last event position as the snapshot records it.
    /// `lastBlockNumber` is a nullable union, like `lastLogIndex`; reading it
    /// as a plain long failed and fell back to 0, so every recovered book
    /// claimed block 0 and wrote that back into the next snapshot of a quiet
    /// market.
    pub(super) fn position(&self) -> Result<PersistedPosition> {
        Ok(PersistedPosition {
            block_number: u64::try_from(self.last_block_number.unwrap_or(0))?,
            log_index: u64::try_from(self.last_log_index.unwrap_or(0))?,
            // The snapshot records it, and the next snapshot this writer
            // publishes parses it back, so dropping it here made the
            // first write after a resume fail.
            transaction_hash_hex: self
                .last_transaction_hash
                .as_ref()
                .map(Hex::to_hex)
                .unwrap_or_default(),
        })
    }
}

/// The newest snapshot for `market_id` at or before `target_ns`, as a book
/// and the block it is valid as of. That block is `None` in files written
/// before `snapshotBlockNumber` existed.
pub(super) fn newest_snapshot(
    root: &Path,
    config: &MarketConfig,
    target_ns: i64,
) -> Result<Option<(PerplMarketState, Option<u64>, i64)>> {
    let market_id = config.id;
    let partition = market_data_partition_root(root, "orderbook_snapshots", market_id);
    for path in discover_avro_files_at_or_before(&partition, target_ns)? {
        let mut newest: Option<(PerplMarketState, Option<u64>, i64)> = None;
        let mut newest_ns = i64::MIN;
        read_rows(&path, |snapshot: ArchivedSnapshot| {
            let stamp = snapshot.snapshot_timestamp_ns;
            if stamp > target_ns || stamp < newest_ns {
                return Ok(());
            }
            let mut book = PerplMarketState {
                market_id,
                ..Default::default()
            };
            book.last_position = Some(snapshot.position()?);
            for order in snapshot.bids.into_iter().chain(snapshot.asks) {
                let order = order.active_order(config)?;
                book.next_queue_sequence = book.next_queue_sequence.max(order.queue_sequence + 1);
                book.orders.insert(order.key(), order);
            }
            let snapshot_block = snapshot
                .snapshot_block_number
                .map(u64::try_from)
                .transpose()?;
            newest_ns = stamp;
            newest = Some((book, snapshot_block, stamp));
            Ok(())
        })?;
        if newest.is_some() {
            return Ok(newest);
        }
    }
    Ok(None)
}

/// Rebuild every configured market's book from the archive, and say which
/// block it is valid as of. `None` when nothing has been archived yet.
///
/// Every book is read at the newest boundary all archived markets reached
/// (see [`at_common_snapshot`]), since recording resumes after one block for
/// all of them.
pub(super) fn recover(
    root: &Path,
    configs: &[MarketConfig],
    target_ns: i64,
) -> Result<Option<Seed<PerplState>>> {
    let Some(snapshots) = at_common_snapshot(configs.len(), target_ns, |index, target_ns| {
        let config = &configs[index];
        Ok(newest_snapshot(root, config, target_ns)?.map(|snapshot| {
            let stamp = snapshot.2;
            (snapshot, stamp)
        }))
    })?
    else {
        return Ok(None);
    };
    let mut markets = Vec::with_capacity(configs.len());
    // Every book is read at the same boundary, so these agree. A market with
    // no usable block makes the whole resume unknown, because the book would
    // be carried forward from a point we cannot name.
    let mut at: Option<SeedBlock> = None;
    // The derived block is venue-wide and every market snapshots at the same
    // boundary, so this resolves once. Deriving per market would walk every
    // market's partition tree once per market.
    let mut derived: Option<(i64, Option<u64>)> = None;
    for (config, snapshot) in configs.iter().zip(snapshots) {
        match snapshot {
            Some((book, snapshot_block, snapshot_ns)) => {
                // Written before the field existed: the engine's cursor is
                // the newest event any market saw before the snapshot, which
                // the incremental stream still records.
                let snapshot_block = match snapshot_block {
                    Some(block) => Some(block),
                    None => match derived {
                        Some((ns, block)) if ns == snapshot_ns => block,
                        _ => {
                            let block = newest_event_block_before(
                                &root.join(PERPL_DATA_DIR_NAME).join("order_events"),
                                &configs.iter().map(|c| c.id.to_string()).collect::<Vec<_>>(),
                                snapshot_ns,
                            )?;
                            derived = Some((snapshot_ns, block));
                            block
                        }
                    },
                };
                at = Some(match (at, snapshot_block) {
                    (Some(SeedBlock::Unknown), _) | (_, None) => SeedBlock::Unknown,
                    (None, Some(block)) => SeedBlock::At(block),
                    (Some(SeedBlock::At(seen)), Some(block)) => SeedBlock::At(seen.min(block)),
                });
                markets.push(book);
            }
            // Never archived: an empty book for this market is the truth, and
            // it says nothing about where the venue resumes.
            None => markets.push(PerplMarketState {
                market_id: config.id,
                ..Default::default()
            }),
        }
    }
    Ok(Some(Seed {
        at: at.unwrap_or(SeedBlock::Unknown),
        state: PerplState { markets },
    }))
}
