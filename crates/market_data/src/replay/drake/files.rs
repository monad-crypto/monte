use crate::avro_files::{
    discover_avro_files, discover_avro_files_at_or_before, ensure_avro_files_cover_end,
};
use crate::replay::avro_cursor::read_records;
use algo_mm_core::Side;
use algo_mm_engine::DrakeSourceEventType;
use anyhow::{Context, Result, bail};
use apache_avro::{Reader, types::Value as AvroValue};
use std::{
    fs::File,
    path::{Path, PathBuf},
};

use super::types::{DrakeOrder, DrakeRawEvent, DrakeRawEventKind};
use crate::replay::{
    ChainPosition, array_field, blockchain_attrs, decimal_field, decimal_to_f64, fixed_hex_field,
    long_field, optional_chain_position, record_fields, side_field, union_record_field,
};

pub(super) fn latest_snapshot(
    market_data_root: &Path,
    market_id: u64,
    target_ns: i64,
) -> Result<Option<DrakeRawEvent>> {
    let mut latest = None;
    let partition_root =
        market_data_partition_root(market_data_root, "orderbook_snapshots", market_id);
    for path in discover_avro_files_at_or_before(&partition_root, target_ns)? {
        read_latest_snapshot_file(&path, i64::MIN, target_ns, &mut latest)?;
        if latest.is_some() {
            break;
        }
    }
    Ok(latest)
}

fn read_latest_snapshot_file(
    path: &Path,
    start_ns: i64,
    target_ns: i64,
    latest: &mut Option<DrakeRawEvent>,
) -> Result<()> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader = Reader::new(file).with_context(|| format!("failed to read {}", path.display()))?;
    for value in reader {
        let value = value.with_context(|| format!("failed to decode {}", path.display()))?;
        let fields = record_fields(&value)?;
        let timestamp_ns = long_field(fields, "snapshotTimestampNs")?;
        if timestamp_ns < start_ns {
            continue;
        }
        if timestamp_ns > target_ns {
            break;
        }
        *latest = Some(DrakeRawEvent {
            timestamp_ns,
            blockchain_attrs: None,
            chain_position: optional_chain_position(fields)?,
            kind: DrakeRawEventKind::Snapshot {
                bids: snapshot_orders(array_field(fields, "bids")?, Side::Buy)?,
                asks: snapshot_orders(array_field(fields, "asks")?, Side::Sell)?,
            },
        });
    }
    Ok(())
}

fn snapshot_orders(values: &[AvroValue], side: Side) -> Result<Vec<DrakeOrder>> {
    values
        .iter()
        .map(|value| {
            let fields = record_fields(value)?;
            Ok(DrakeOrder {
                order_id: u64::try_from(long_field(fields, "orderId")?)
                    .context("Drake orderId must be non-negative")?,
                portfolio: Some(fixed_hex_field(fields, "portfolio")?),
                side,
                price_raw: decimal_string_field(fields, "priceRaw")?,
                price: decimal_to_f64(fields, "price", 6)?,
                size_raw: decimal_string_field(fields, "sizeRaw")?,
                size: decimal_to_f64(fields, "size", 6)?,
            })
        })
        .collect()
}

pub(super) fn read_order_events(
    market_data_root: &Path,
    market_id: u64,
    start_ns: i64,
    end_ns: i64,
    dataset_name: &str,
    require_end_coverage: bool,
    events: &mut Vec<DrakeRawEvent>,
) -> Result<()> {
    let partition_root = market_data_partition_root(market_data_root, "order_events", market_id);
    let paths = discover_avro_files(&partition_root, start_ns, end_ns)?;
    if require_end_coverage {
        ensure_avro_files_cover_end(&paths, end_ns, dataset_name)?;
    }
    for path in paths {
        read_order_event_file(&path, start_ns, end_ns, events)?;
    }
    Ok(())
}

fn read_order_event_file(
    path: &Path,
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<DrakeRawEvent>,
) -> Result<()> {
    read_records(path, |value| {
        let fields = record_fields(&value)?;
        let timestamp_ns = long_field(fields, "timestampNs")?;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            return Ok(());
        }
        let Some(kind) = order_event_kind(fields)? else {
            return Ok(());
        };
        let blockchain_attrs = blockchain_attrs(fields)?;
        events.push(DrakeRawEvent {
            timestamp_ns,
            chain_position: Some(ChainPosition::from_attrs(&blockchain_attrs)),
            blockchain_attrs: Some(blockchain_attrs),
            kind,
        });
        Ok(())
    })
}

fn order_event_kind(fields: &[(String, AvroValue)]) -> Result<Option<DrakeRawEventKind>> {
    let (payload_index, payload_fields) = union_record_field(fields, "payload")?;
    match payload_index {
        0 => Ok(Some(DrakeRawEventKind::LimitOrderCreated(order(
            payload_fields,
        )?))),
        1 => Ok(Some(DrakeRawEventKind::LimitOrderModified {
            order_id: u64::try_from(long_field(payload_fields, "orderId")?)
                .context("Drake orderId must be non-negative")?,
            portfolio: optional_fixed_hex_field(payload_fields, "portfolio")?,
            side: optional_side_field(payload_fields, "side")?,
            price_raw: decimal_string_field(payload_fields, "newLimitPriceRaw")?,
            price: decimal_to_f64(payload_fields, "newLimitPrice", 6)?,
            size_raw: decimal_string_field(payload_fields, "newRemainingSizeRaw")?,
            size: decimal_to_f64(payload_fields, "newRemainingSize", 6)?,
        })),
        2 | 6 => Ok(Some(DrakeRawEventKind::RemoveOrder {
            order_id: u64::try_from(long_field(payload_fields, "orderId")?)
                .context("Drake orderId must be non-negative")?,
            side: optional_side_field(payload_fields, "side")?,
            source_event_type: if payload_index == 2 {
                DrakeSourceEventType::OrderCancelled
            } else {
                DrakeSourceEventType::OrderRejectedAndRemoved
            },
        })),
        3 => Ok(Some(DrakeRawEventKind::TakerOrderExecuted)),
        5 => Ok(Some(DrakeRawEventKind::MakerOrderMatched {
            order_id: u64::try_from(long_field(payload_fields, "orderId")?)
                .context("Drake orderId must be non-negative")?,
            portfolio: Some(fixed_hex_field(payload_fields, "portfolio")?),
            side: side_field(payload_fields, "orderSide")?,
            price_raw: decimal_string_field(payload_fields, "priceRaw")?,
            price: decimal_to_f64(payload_fields, "price", 6)?,
            size_raw: decimal_string_field(payload_fields, "sizeRaw")?,
            size: decimal_to_f64(payload_fields, "size", 6)?,
            remaining_size_raw: optional_decimal_string_field(payload_fields, "remainingSizeRaw")?,
            remaining_size: optional_decimal_to_f64(payload_fields, "remainingSize", 6)?,
        })),
        7 if long_field(payload_fields, "newState")?
            == crate::drake::TERMINAL_ORDER_STATE as i64 =>
        {
            Ok(Some(DrakeRawEventKind::RemoveOrder {
                order_id: u64::try_from(long_field(payload_fields, "orderId")?)
                    .context("Drake orderId must be non-negative")?,
                side: optional_side_field(payload_fields, "side")?,
                source_event_type: DrakeSourceEventType::OrderCancelled,
            }))
        }
        4 | 7 | 8 => Ok(None),
        other => bail!("unsupported Drake order event payload union index {other}"),
    }
}

fn order(fields: &[(String, AvroValue)]) -> Result<DrakeOrder> {
    Ok(DrakeOrder {
        order_id: u64::try_from(long_field(fields, "orderId")?)
            .context("Drake orderId must be non-negative")?,
        portfolio: Some(fixed_hex_field(fields, "portfolio")?),
        side: side_field(fields, "side")?,
        price_raw: decimal_string_field(fields, "limitPriceRaw")?,
        price: decimal_to_f64(fields, "limitPrice", 6)?,
        size_raw: decimal_string_field(fields, "postedSizeRaw")?,
        size: decimal_to_f64(fields, "postedSize", 6)?,
    })
}

fn decimal_string_field(fields: &[(String, AvroValue)], name: &str) -> Result<String> {
    Ok(decimal_field(fields, name)?.to_str_radix(10))
}

fn optional_decimal_string_field(
    fields: &[(String, AvroValue)],
    name: &str,
) -> Result<Option<String>> {
    let Some(value) = fields
        .iter()
        .find_map(|(field_name, value)| (field_name == name).then_some(value))
    else {
        return Ok(None);
    };
    match value {
        AvroValue::Null => Ok(None),
        AvroValue::Decimal(value) => Ok(Some(
            num_bigint::BigInt::from(value.clone()).to_str_radix(10),
        )),
        AvroValue::Union(_, value) if matches!(value.as_ref(), AvroValue::Null) => Ok(None),
        AvroValue::Union(_, value) => match value.as_ref() {
            AvroValue::Decimal(value) => Ok(Some(
                num_bigint::BigInt::from(value.clone()).to_str_radix(10),
            )),
            other => bail!("field {name} expected optional decimal, got {other:?}"),
        },
        other => bail!("field {name} expected optional decimal, got {other:?}"),
    }
}

fn optional_decimal_to_f64(
    fields: &[(String, AvroValue)],
    name: &str,
    scale: i32,
) -> Result<Option<f64>> {
    let Some(value) = fields
        .iter()
        .find_map(|(field_name, value)| (field_name == name).then_some(value))
    else {
        return Ok(None);
    };
    match value {
        AvroValue::Null => Ok(None),
        AvroValue::Decimal(_) => decimal_to_f64(fields, name, scale).map(Some),
        AvroValue::Union(index, value) => match (*index, value.as_ref()) {
            (0, AvroValue::Null) => Ok(None),
            (_, AvroValue::Decimal(decimal)) => {
                let raw = num_bigint::BigInt::from(decimal.clone());
                crate::replay::scaled_decimal_to_f64(&raw, scale).map(Some)
            }
            (_, other) => bail!("field {name} expected optional decimal, got {other:?}"),
        },
        other => bail!("field {name} expected optional decimal, got {other:?}"),
    }
}

fn optional_side_field(fields: &[(String, AvroValue)], name: &str) -> Result<Option<Side>> {
    let Some(value) = fields
        .iter()
        .find_map(|(field_name, value)| (field_name == name).then_some(value))
    else {
        return Ok(None);
    };
    match value {
        AvroValue::Null => Ok(None),
        AvroValue::Enum(_, value) if value == "Buy" => Ok(Some(Side::Buy)),
        AvroValue::Enum(_, value) if value == "Sell" => Ok(Some(Side::Sell)),
        AvroValue::Union(_, value) if matches!(value.as_ref(), AvroValue::Null) => Ok(None),
        AvroValue::Union(_, value) => match value.as_ref() {
            AvroValue::Enum(_, value) if value == "Buy" => Ok(Some(Side::Buy)),
            AvroValue::Enum(_, value) if value == "Sell" => Ok(Some(Side::Sell)),
            AvroValue::Enum(_, value) if value == "Unknown" => Ok(None),
            other => bail!("field {name} expected optional side, got {other:?}"),
        },
        AvroValue::Enum(_, value) if value == "Unknown" => Ok(None),
        other => bail!("field {name} expected optional side, got {other:?}"),
    }
}

fn optional_fixed_hex_field(fields: &[(String, AvroValue)], name: &str) -> Result<Option<String>> {
    let Some(value) = fields
        .iter()
        .find_map(|(field_name, value)| (field_name == name).then_some(value))
    else {
        return Ok(None);
    };
    match value {
        AvroValue::Null => Ok(None),
        AvroValue::Fixed(_, bytes) => Ok(Some(format!("0x{}", hex::encode(bytes)))),
        AvroValue::Union(_, value) if matches!(value.as_ref(), AvroValue::Null) => Ok(None),
        AvroValue::Union(_, value) => match value.as_ref() {
            AvroValue::Fixed(_, bytes) => Ok(Some(format!("0x{}", hex::encode(bytes)))),
            other => bail!("field {name} expected optional fixed bytes, got {other:?}"),
        },
        other => bail!("field {name} expected optional fixed bytes, got {other:?}"),
    }
}

fn market_data_partition_root(
    market_data_root: &Path,
    dataset_kind: &str,
    market_id: u64,
) -> PathBuf {
    market_data_root
        .join("drake")
        .join(dataset_kind)
        .join(market_id.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_order_state_changed_replays_as_cancelled() {
        let fields = vec![(
            "payload".to_string(),
            AvroValue::Union(
                7,
                Box::new(AvroValue::Record(vec![
                    ("orderId".to_string(), AvroValue::Long(40)),
                    (
                        "side".to_string(),
                        AvroValue::Union(1, Box::new(AvroValue::Enum(1, "Buy".to_string()))),
                    ),
                    ("newState".to_string(), AvroValue::Long(3)),
                ])),
            ),
        )];

        let Some(DrakeRawEventKind::RemoveOrder {
            order_id,
            side,
            source_event_type,
        }) = order_event_kind(&fields).unwrap()
        else {
            panic!("expected terminal state change to replay as remove order");
        };

        assert_eq!(order_id, 40);
        assert_eq!(side, Some(Side::Buy));
        assert_eq!(source_event_type, DrakeSourceEventType::OrderCancelled);
    }

    #[test]
    fn nonterminal_order_state_changed_is_not_a_replay_update() {
        let fields = vec![(
            "payload".to_string(),
            AvroValue::Union(
                7,
                Box::new(AvroValue::Record(vec![
                    ("orderId".to_string(), AvroValue::Long(40)),
                    ("newState".to_string(), AvroValue::Long(1)),
                ])),
            ),
        )];

        assert!(order_event_kind(&fields).unwrap().is_none());
    }
}
