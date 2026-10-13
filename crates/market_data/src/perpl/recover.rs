//! Recovering the capture book from the archive.
//!
//! Perpl's book is not readable from the chain, so a restart rebuilds it from
//! the newest archived snapshot. Snapshots are written every minute, so the
//! engine only has to re-capture at most a minute of blocks after it.
use super::*;
use crate::avro_files::discover_avro_files_at_or_before;
use crate::onchain::Seed;
use apache_avro::{Reader, types::Value as AvroValue};
use std::fs::File;
use std::path::{Path, PathBuf};

fn market_data_partition_root(root: &Path, dataset: &str, market_id: u64) -> PathBuf {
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

fn decimal(fields: &[(String, AvroValue)], name: &str) -> Result<BigUint> {
    match field(fields, name) {
        Some(AvroValue::Decimal(value)) => {
            let bytes: Vec<u8> = value.try_into().context("decimal is not bytes")?;
            Ok(BigUint::from_bytes_be(&bytes))
        }
        other => bail!("snapshot field {name} is not a decimal: {other:?}"),
    }
}

/// One resting order, as the snapshot recorded it. `last_transaction_hash` and
/// `last_timestamp_ns` are not archived because nothing reads them.
fn active_order(value: &AvroValue) -> Result<ActiveOrder> {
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
        price_raw: decimal(fields, "priceRaw")?,
        lot_raw: decimal(fields, "lotRaw")?,
        expiry_block: optional_long(fields, "expiryBlock")
            .map(u64::try_from)
            .transpose()?,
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
) -> Result<Option<PerplMarketState>> {
    let partition = market_data_partition_root(root, "orderbook_snapshots", market_id);
    for path in discover_avro_files_at_or_before(&partition, target_ns)? {
        let mut newest: Option<PerplMarketState> = None;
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
                    let order = active_order(order)?;
                    book.next_queue_sequence =
                        book.next_queue_sequence.max(order.queue_sequence + 1);
                    book.orders.insert(order.key(), order);
                }
            }
            book.last_position = Some(PersistedPosition {
                block_number: u64::try_from(long(&fields, "lastBlockNumber").unwrap_or(0))?,
                log_index: u64::try_from(optional_long(&fields, "lastLogIndex").unwrap_or(0))?,
                transaction_hash_hex: String::new(),
            });
            newest_ns = stamp;
            newest = Some(book);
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
    let mut at: Option<u64> = None;
    for config in configs {
        let book = newest_snapshot(root, config.id, target_ns)?;
        match book {
            Some(book) => {
                if let Some(position) = &book.last_position {
                    // Resume from the earliest market, so none is skipped.
                    at = Some(at.map_or(position.block_number, |seen: u64| {
                        seen.min(position.block_number)
                    }));
                }
                markets.push(book);
            }
            None => markets.push(PerplMarketState {
                market_id: config.id,
                ..Default::default()
            }),
        }
    }
    Ok(at.map(|at| Seed {
        at,
        state: PerplState { markets },
    }))
}
