//! Recovering the recorder's book from the archive.
//!
//! The chain only exposes the top levels of a Drake book, so a restart
//! prefers the newest archived snapshot, which holds every resting order.
//! Snapshots are written every minute, so at most a minute of blocks has to
//! be re-recorded after one.
use super::*;
use crate::avro_files::discover_avro_files_at_or_before;
use crate::onchain::files::{at_common_snapshot, newest_event_block_before};
use crate::onchain::{Seed, SeedBlock};
use algo_mm_venues::evm::hex::hex_data;
use apache_avro::{Reader, types::Value as AvroValue};
use std::fs::File;

pub(super) fn market_data_partition_root(root: &Path, dataset: &str, market_id: u64) -> PathBuf {
    root.join(DRAKE_DATA_DIR_NAME)
        .join(dataset)
        .join(market_id.to_string())
}

fn field<'a>(fields: &'a [(String, AvroValue)], name: &str) -> Option<&'a AvroValue> {
    fields
        .iter()
        .find_map(|(key, value)| (key == name).then_some(value))
}

fn long(fields: &[(String, AvroValue)], name: &str) -> Result<i64> {
    match field(fields, name) {
        Some(AvroValue::Long(value)) => Ok(*value),
        other => bail!("snapshot field {name} is not a long: {other:?}"),
    }
}

fn optional_long(fields: &[(String, AvroValue)], name: &str) -> Option<i64> {
    match field(fields, name) {
        Some(AvroValue::Union(_, value)) => match value.as_ref() {
            AvroValue::Long(value) => Some(*value),
            _ => None,
        },
        Some(AvroValue::Long(value)) => Some(*value),
        _ => None,
    }
}

fn optional_fixed(fields: &[(String, AvroValue)], name: &str) -> Option<Vec<u8>> {
    match field(fields, name) {
        Some(AvroValue::Union(_, value)) => match value.as_ref() {
            AvroValue::Fixed(_, bytes) => Some(bytes.clone()),
            _ => None,
        },
        Some(AvroValue::Fixed(_, bytes)) => Some(bytes.clone()),
        _ => None,
    }
}

fn decimal(fields: &[(String, AvroValue)], name: &str) -> Result<BigUint> {
    match field(fields, name) {
        Some(AvroValue::Decimal(value)) => {
            let bytes: Vec<u8> = value.try_into().context("decimal is not bytes")?;
            Ok(BigUint::from_bytes_be(&bytes))
        }
        other => bail!("snapshot field {name} is not a decimal: {other:?}"),
    }
}

fn boolean(fields: &[(String, AvroValue)], name: &str) -> Result<bool> {
    match field(fields, name) {
        Some(AvroValue::Boolean(value)) => Ok(*value),
        other => bail!("snapshot field {name} is not a boolean: {other:?}"),
    }
}

/// One resting order, as the snapshot recorded it. `last_transaction_hash`
/// and `last_timestamp_ns` are not archived because nothing reads them.
fn active_order(value: &AvroValue, side: Side) -> Result<ActiveOrder> {
    let AvroValue::Record(fields) = value else {
        bail!("snapshot order is not a record");
    };
    let portfolio = match field(fields, "portfolio") {
        Some(AvroValue::Fixed(_, bytes)) if bytes.len() == 20 => {
            let mut address = [0u8; 20];
            address.copy_from_slice(bytes);
            address
        }
        other => bail!("snapshot order portfolio is not a 20-byte fixed: {other:?}"),
    };
    Ok(ActiveOrder {
        order_id: u64::try_from(long(fields, "orderId")?)?,
        portfolio,
        side,
        price_raw: decimal(fields, "priceRaw")?,
        size_raw: decimal(fields, "sizeRaw")?,
        reduce_only: boolean(fields, "reduceOnly")?,
        queue_sequence: u64::try_from(long(fields, "queueSequence")?)?,
        last_block_number: u64::try_from(long(fields, "lastBlockNumber")?)?,
        last_transaction_hash: [0; 32],
        last_log_index: u64::try_from(long(fields, "lastLogIndex")?)?,
        last_timestamp_ns: 0,
    })
}

/// The newest snapshot for `market_id` at or before `target_ns`, as a book.
fn newest_snapshot(
    root: &Path,
    market_id: u64,
    target_ns: i64,
) -> Result<Option<(DrakeMarketState, Option<u64>, i64)>> {
    let partition = market_data_partition_root(root, "orderbook_snapshots", market_id);
    for path in discover_avro_files_at_or_before(&partition, target_ns)? {
        let mut newest: Option<(DrakeMarketState, Option<u64>, i64)> = None;
        let mut newest_ns = i64::MIN;
        for value in Reader::new(File::open(&path)?)? {
            let AvroValue::Record(fields) = value? else {
                continue;
            };
            let stamp = long(&fields, "snapshotTimestampNs")?;
            if stamp > target_ns || stamp < newest_ns {
                continue;
            }
            let mut book = DrakeMarketState::new(market_id);
            for (name, side) in [("bids", Side::Buy), ("asks", Side::Sell)] {
                let Some(AvroValue::Array(orders)) = field(&fields, name) else {
                    continue;
                };
                for order in orders {
                    let order = active_order(order, side)?;
                    book.next_queue_sequence =
                        book.next_queue_sequence.max(order.queue_sequence + 1);
                    book.orders.insert(order.order_id, order);
                }
            }
            if let Some(block_number) = optional_long(&fields, "lastBlockNumber") {
                book.last_position = Some(PersistedPosition {
                    block_number: u64::try_from(block_number)?,
                    log_index: u64::try_from(optional_long(&fields, "lastLogIndex").unwrap_or(0))?,
                    transaction_hash_hex: optional_fixed(&fields, "lastTransactionHash")
                        .map(hex_data)
                        .unwrap_or_default(),
                });
            }
            newest_ns = stamp;
            let snapshot_block = optional_long(&fields, "snapshotBlockNumber")
                .map(u64::try_from)
                .transpose()?;
            newest = Some((book, snapshot_block, stamp));
        }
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
) -> Result<Option<Seed<DrakeState>>> {
    let Some(snapshots) = at_common_snapshot(configs.len(), target_ns, |index, target_ns| {
        let config = &configs[index];
        Ok(
            newest_snapshot(root, config.id, target_ns)?.map(|snapshot| {
                let stamp = snapshot.2;
                (snapshot, stamp)
            }),
        )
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
                                &root.join(DRAKE_DATA_DIR_NAME).join("order_events"),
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
            None => markets.push(DrakeMarketState::new(config.id)),
        }
    }
    Ok(Some(Seed {
        at: at.unwrap_or(SeedBlock::Unknown),
        state: DrakeState { markets },
    }))
}
