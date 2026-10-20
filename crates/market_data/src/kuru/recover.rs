//! Recovering the recorder's book from the archive.
//!
//! Kuru's book is not readable from the chain, so a restart rebuilds it from
//! the newest archived snapshot. Snapshots are written every minute, so the
//! engine only has to re-record at most a minute of blocks after it.
use super::*;
use crate::avro_files::discover_avro_files_at_or_before;
use crate::onchain::files::newest_event_block_before;
use crate::onchain::{Seed, SeedBlock};
use apache_avro::{Reader, types::Value as AvroValue};
use std::fs::File;
use std::path::{Path, PathBuf};

fn partition_root(root: &Path, market_address: &str) -> PathBuf {
    root.join(KURU_DATA_DIR_NAME)
        .join("snapshot")
        .join(market_address)
}

fn field<'a>(fields: &'a [(String, AvroValue)], name: &str) -> Option<&'a AvroValue> {
    fields
        .iter()
        .find_map(|(key, value)| (key == name).then_some(value))
}

fn long(fields: &[(String, AvroValue)], name: &str) -> Result<i64> {
    match field(fields, name) {
        Some(AvroValue::Long(value)) => Ok(*value),
        other => bail!("Kuru snapshot field {name} is not a long: {other:?}"),
    }
}

fn optional_long(fields: &[(String, AvroValue)], name: &str) -> Option<i64> {
    match field(fields, name)? {
        AvroValue::Union(_, value) => match value.as_ref() {
            AvroValue::Long(value) => Some(*value),
            _ => None,
        },
        AvroValue::Long(value) => Some(*value),
        _ => None,
    }
}

fn decimal(fields: &[(String, AvroValue)], name: &str) -> Result<BigUint> {
    match field(fields, name) {
        Some(AvroValue::Decimal(value)) => {
            let bytes: Vec<u8> = value.try_into().context("decimal is not bytes")?;
            Ok(BigUint::from_bytes_be(&bytes))
        }
        other => bail!("Kuru snapshot field {name} is not a decimal: {other:?}"),
    }
}

/// One resting order. The side comes from the array it sits in, and the
/// `last_*` fields are not archived because nothing reads them.
fn active_order(value: &AvroValue, side: Side) -> Result<ActiveOrder> {
    let AvroValue::Record(fields) = value else {
        bail!("Kuru snapshot order is not a record");
    };
    let owner = match field(fields, "owner") {
        Some(AvroValue::Fixed(_, bytes)) => parse_address(&format!("0x{}", hex(bytes)))?,
        _ => [0; 20],
    };
    Ok(ActiveOrder {
        order_id: u64::try_from(long(fields, "orderId")?)?,
        owner,
        side,
        price_raw: u64::try_from(long(fields, "priceRaw")?)?,
        size_raw: decimal(fields, "sizeRaw")?,
        last_block_number: 0,
        last_transaction_hash: [0; 32],
        last_log_index: 0,
        last_timestamp_ns: 0,
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Rebuild every configured market's book from the archive, and say which
/// block it is valid as of. `None` when nothing has been archived yet.
pub(super) fn recover(
    root: &Path,
    addresses: &[String],
    target_ns: i64,
) -> Result<Option<Seed<KuruState>>> {
    let mut books = Vec::with_capacity(addresses.len());
    // Every market is snapshotted at the same block, so these agree. Take
    // the earliest anyway so a market the engine had not reached is not
    // skipped, and treat a snapshot with no block as unknown rather than
    // carrying the book forward from a point we cannot name.
    let mut at: Option<SeedBlock> = None;
    // The derived block is venue-wide and every market snapshots at the same
    // boundary, so this resolves once. Deriving per market would walk every
    // market's partition tree once per market.
    let mut derived: Option<(i64, Option<u64>)> = None;
    let mut recovered_any = false;
    for address_hex in addresses {
        let address_hex = address_hex.clone();
        let mut book = KuruMarketState {
            address_hex: address_hex.clone(),
            ..Default::default()
        };
        'files: for path in
            discover_avro_files_at_or_before(&partition_root(root, &address_hex), target_ns)?
        {
            let mut newest_ns = i64::MIN;
            let mut found = None;
            for value in Reader::new(File::open(&path)?)? {
                let AvroValue::Record(fields) = value? else {
                    continue;
                };
                let stamp = long(&fields, "snapshotTimestampNs")?;
                if stamp > target_ns || stamp < newest_ns {
                    continue;
                }
                let mut orders = HashMap::new();
                for (name, side) in [("bids", Side::Buy), ("asks", Side::Sell)] {
                    let Some(AvroValue::Array(values)) = field(&fields, name) else {
                        continue;
                    };
                    for value in values {
                        let order = active_order(value, side)?;
                        orders.insert(order.order_id, order);
                    }
                }
                newest_ns = stamp;
                found = Some((orders, optional_long(&fields, "snapshotBlockNumber"), stamp));
            }
            if let Some((orders, snapshot_block, snapshot_ns)) = found {
                book.orders = orders;
                recovered_any = true;
                let snapshot_block = snapshot_block.map(u64::try_from).transpose()?;
                // Written before the field existed: the engine's cursor is
                // the newest event any market saw before the snapshot, which
                // the incremental stream still records.
                let snapshot_block = match snapshot_block {
                    Some(block) => Some(block),
                    None => match derived {
                        Some((ns, block)) if ns == snapshot_ns => block,
                        _ => {
                            let block = newest_event_block_before(
                                &root.join(KURU_DATA_DIR_NAME).join("incremental"),
                                addresses,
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
                break 'files;
            }
        }
        books.push(book);
    }
    if !recovered_any {
        return Ok(None);
    }
    Ok(Some(Seed {
        at: at.unwrap_or(SeedBlock::Unknown),
        state: KuruState { markets: books },
    }))
}
