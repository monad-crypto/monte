//! Recovering the recorder's book from the archive.
//!
//! A restart rebuilds the book from the newest archived snapshot. Snapshots
//! are written every minute, so the engine only has to re-record at most a
//! minute of blocks after it. (The chain's own book is readable, through
//! `getOrderIdIndex` and `getOrder`, but recovery does not use it.)
use super::*;
use crate::avro_files::discover_avro_files_at_or_before;
use crate::onchain::files::newest_event_block_before;
use crate::onchain::{Seed, SeedBlock};
use algo_mm_venues::evm::hex::hex_data;
use apache_avro::{Reader, types::Value as AvroValue};
use std::fs::File;
use std::path::{Path, PathBuf};

pub(super) fn market_data_partition_root(root: &Path, dataset: &str, market_id: u64) -> PathBuf {
    root.join(PERPL_DATA_DIR_NAME)
        .join(dataset)
        .join(market_id.to_string())
}

/// The inverse of `OrderType::book_order_avro_enum`.
fn parse_book_order_type(name: &str) -> Result<OrderType> {
    Ok(match name {
        "OpenLong" => OrderType::OpenLong,
        "OpenShort" => OrderType::OpenShort,
        "CloseLong" => OrderType::CloseLong,
        "CloseShort" => OrderType::CloseShort,
        "Cancel" => OrderType::Cancel,
        other => bail!("a resting order cannot have type {other}"),
    })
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

/// A `fixed` field that may be wrapped in a nullable union.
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

/// One resting order, as the snapshot recorded it.
fn active_order(value: &AvroValue, config: &MarketConfig) -> Result<ActiveOrder> {
    let AvroValue::Record(fields) = value else {
        bail!("snapshot order is not a record");
    };
    let order_type = match field(fields, "orderType") {
        Some(AvroValue::Enum(_, name)) => parse_book_order_type(name)?,
        other => bail!("snapshot order type is not an enum: {other:?}"),
    };
    let side = order_type
        .side()
        .context("a resting order's type must have a side")?;
    Ok(ActiveOrder {
        order_id: u64::try_from(long(fields, "orderId")?)?,
        account_id: u64::try_from(long(fields, "accountId")?)?,
        order_type,
        side,
        price: scaled_biguint_to_f64(&decimal(fields, "priceRaw")?, config.price_decimals)?,
        lot: scaled_biguint_to_f64(&decimal(fields, "lotRaw")?, config.size_decimals)?,
        price_raw: decimal(fields, "priceRaw")?,
        lot_raw: decimal(fields, "lotRaw")?,
        expiry_block: optional_long(fields, "expiryBlock")
            .map(u64::try_from)
            .transpose()?,
        queue_sequence: u64::try_from(long(fields, "queueSequence")?)?,
        last_block_number: u64::try_from(long(fields, "lastBlockNumber")?)?,
        last_log_index: u64::try_from(long(fields, "lastLogIndex")?)?,
    })
}

/// The market's last event position as a snapshot records it.
/// `lastBlockNumber` is a nullable union, like `lastLogIndex`; reading it as a
/// plain long failed and fell back to 0, so every recovered book claimed block
/// 0 and wrote that back into the next snapshot of a quiet market.
pub(super) fn snapshot_position(fields: &[(String, AvroValue)]) -> Result<PersistedPosition> {
    Ok(PersistedPosition {
        block_number: u64::try_from(optional_long(fields, "lastBlockNumber").unwrap_or(0))?,
        log_index: u64::try_from(optional_long(fields, "lastLogIndex").unwrap_or(0))?,
        // The snapshot records it, and the next snapshot this writer
        // publishes parses it back, so dropping it here made the
        // first write after a resume fail.
        transaction_hash_hex: optional_fixed(fields, "lastTransactionHash")
            .map(hex_data)
            .unwrap_or_default(),
    })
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
        for value in Reader::new(File::open(&path)?)? {
            let AvroValue::Record(fields) = value? else {
                continue;
            };
            let stamp = long(&fields, "snapshotTimestampNs")?;
            if stamp > target_ns || stamp < newest_ns {
                continue;
            }
            let mut book = PerplMarketState {
                market_id,
                ..Default::default()
            };
            for side in ["bids", "asks"] {
                let Some(AvroValue::Array(orders)) = field(&fields, side) else {
                    continue;
                };
                for order in orders {
                    let order = active_order(order, config)?;
                    book.next_queue_sequence =
                        book.next_queue_sequence.max(order.queue_sequence + 1);
                    book.orders.insert(order.key(), order);
                }
            }
            book.last_position = Some(snapshot_position(&fields)?);
            let snapshot_block = optional_long(&fields, "snapshotBlockNumber")
                .map(u64::try_from)
                .transpose()?;
            newest_ns = stamp;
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
pub(super) fn recover(
    root: &Path,
    configs: &[MarketConfig],
    target_ns: i64,
) -> Result<Option<Seed<PerplState>>> {
    let mut markets = Vec::with_capacity(configs.len());
    // Every market is snapshotted at the same block, so these agree. Take the
    // earliest anyway: a market the engine had not reached yet must not be
    // skipped. A market with no usable block makes the whole resume unknown,
    // because the book would be carried forward from a point we cannot name.
    let mut at: Option<SeedBlock> = None;
    // The derived block is venue-wide and every market snapshots at the same
    // boundary, so this resolves once. Deriving per market would walk every
    // market's partition tree once per market.
    let mut derived: Option<(i64, Option<u64>)> = None;
    let mut recovered_any = false;
    for config in configs {
        match newest_snapshot(root, config, target_ns)? {
            Some((book, snapshot_block, snapshot_ns)) => {
                recovered_any = true;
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
    if !recovered_any {
        return Ok(None);
    }
    Ok(Some(Seed {
        at: at.unwrap_or(SeedBlock::Unknown),
        state: PerplState { markets },
    }))
}
