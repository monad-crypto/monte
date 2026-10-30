use crate::avro_decode::{Hex, UnscaledDecimal, read_rows_while};
use crate::avro_files::{
    discover_avro_files, discover_avro_files_at_or_before, ensure_partition_covers_end,
};
use crate::replay::segments::Segments;
use algo_mm_core::Side;
use algo_mm_engine::DrakeSourceEventType;
use algo_mm_feed::BlockchainAttrs;
use anyhow::{Context, Result};
use serde::Deserialize;
use serde::de::IgnoredAny;
use std::path::{Path, PathBuf};

use super::types::{DrakeOrder, DrakeRawEvent, DrakeRawEventKind};
use crate::replay::{ChainPosition, archived_optional_side, archived_side};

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
    read_rows_while(path, |row: ArchivedSnapshot| {
        let timestamp_ns = row.snapshot_timestamp_ns;
        if timestamp_ns < start_ns {
            return Ok(true);
        }
        if timestamp_ns > target_ns {
            return Ok(false);
        }
        let chain_position = row
            .last_block_number
            .zip(row.last_log_index)
            .map(|(block_number, log_index)| -> Result<ChainPosition> {
                Ok(ChainPosition {
                    block_number: u64::try_from(block_number)
                        .context("lastBlockNumber must be non-negative")?,
                    log_index: u64::try_from(log_index)
                        .context("lastLogIndex must be non-negative")?,
                })
            })
            .transpose()?;
        *latest = Some(DrakeRawEvent {
            timestamp_ns,
            received_timestamp_ns: None,
            blockchain_attrs: None,
            chain_position,
            kind: DrakeRawEventKind::Snapshot {
                bids: snapshot_orders(row.bids, Side::Buy)?,
                asks: snapshot_orders(row.asks, Side::Sell)?,
            },
        });
        Ok(true)
    })
}

/// An archived book snapshot, as far as replay reads it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedSnapshot {
    snapshot_timestamp_ns: i64,
    last_block_number: Option<i64>,
    last_log_index: Option<i64>,
    bids: Vec<ArchivedSnapshotOrder>,
    asks: Vec<ArchivedSnapshotOrder>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedSnapshotOrder {
    order_id: u64,
    portfolio: Hex,
    price_raw: UnscaledDecimal,
    price: UnscaledDecimal,
    size_raw: UnscaledDecimal,
    size: UnscaledDecimal,
}

fn snapshot_orders(orders: Vec<ArchivedSnapshotOrder>, side: Side) -> Result<Vec<DrakeOrder>> {
    orders
        .into_iter()
        .map(|order| {
            Ok(DrakeOrder {
                order_id: order.order_id,
                portfolio: Some(order.portfolio.to_hex()),
                side,
                price_raw: order.price_raw.to_decimal_string(),
                price: order.price.scaled(PRICE_SCALE)?,
                size_raw: order.size_raw.to_decimal_string(),
                size: order.size.scaled(PRICE_SCALE)?,
            })
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn read_order_events(
    segments: &mut Segments,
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
        ensure_partition_covers_end(&partition_root, &paths, end_ns, dataset_name)?;
    }
    segments.retain(&paths);
    for path in &paths {
        read_order_event_rows(segments.rows(path)?, start_ns, end_ns, events)?;
    }
    Ok(())
}

fn read_order_event_rows(
    rows: &[ArchivedOrderEvent],
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<DrakeRawEvent>,
) -> Result<()> {
    for row in rows {
        if row.timestamp_ns < start_ns || row.timestamp_ns >= end_ns {
            continue;
        }
        let Some(kind) = order_event_kind(&row.payload)? else {
            continue;
        };
        let blockchain_attrs =
            BlockchainAttrs::new_optional(row.block_number, row.transaction_index, row.log_index)
                .with_transaction_hash(row.transaction_hash.to_hex());
        events.push(DrakeRawEvent {
            timestamp_ns: row.timestamp_ns,
            received_timestamp_ns: row.received_timestamp_ns,
            chain_position: Some(ChainPosition::from_attrs(&blockchain_attrs)),
            blockchain_attrs: Some(blockchain_attrs),
            kind,
        });
    }
    Ok(())
}

/// Archived prices and sizes carry six decimal places.
const PRICE_SCALE: i32 = 6;

/// An archived order event, as far as replay reads it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedOrderEvent {
    block_number: u64,
    transaction_index: Option<u64>,
    log_index: u64,
    timestamp_ns: i64,
    transaction_hash: Hex,
    payload: ArchivedPayload,
    /// Absent from rows written before the field existed.
    #[serde(default)]
    received_timestamp_ns: Option<i64>,
}

/// The payload union, read by branch index in schema order. Branches that
/// never change the book are skipped unread.
#[derive(Deserialize)]
enum ArchivedPayload {
    LimitOrderCreated(ArchivedCreated),
    LimitOrderModified(ArchivedModified),
    OrderCancelled(ArchivedRemoved),
    TakerOrderExecuted(IgnoredAny),
    TriggerOrderCreated(IgnoredAny),
    MakerOrderMatched(ArchivedMatched),
    OrderRejectedAndRemoved(ArchivedRemoved),
    OrderStateChanged(ArchivedStateChanged),
    OrderSkipped(IgnoredAny),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedCreated {
    order_id: u64,
    portfolio: Hex,
    #[serde(deserialize_with = "archived_side")]
    side: Side,
    limit_price_raw: UnscaledDecimal,
    limit_price: UnscaledDecimal,
    posted_size_raw: UnscaledDecimal,
    posted_size: UnscaledDecimal,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedModified {
    order_id: u64,
    portfolio: Option<Hex>,
    #[serde(default, deserialize_with = "archived_optional_side")]
    side: Option<Side>,
    new_limit_price_raw: UnscaledDecimal,
    new_limit_price: UnscaledDecimal,
    new_remaining_size_raw: UnscaledDecimal,
    new_remaining_size: UnscaledDecimal,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedRemoved {
    order_id: u64,
    #[serde(default, deserialize_with = "archived_optional_side")]
    side: Option<Side>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedMatched {
    order_id: u64,
    portfolio: Hex,
    #[serde(deserialize_with = "archived_side")]
    order_side: Side,
    price_raw: UnscaledDecimal,
    price: UnscaledDecimal,
    size_raw: UnscaledDecimal,
    size: UnscaledDecimal,
    remaining_size_raw: Option<UnscaledDecimal>,
    remaining_size: Option<UnscaledDecimal>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedStateChanged {
    order_id: u64,
    #[serde(default, deserialize_with = "archived_optional_side")]
    side: Option<Side>,
    new_state: i64,
}

fn order_event_kind(payload: &ArchivedPayload) -> Result<Option<DrakeRawEventKind>> {
    Ok(match payload {
        ArchivedPayload::LimitOrderCreated(order) => {
            Some(DrakeRawEventKind::LimitOrderCreated(DrakeOrder {
                order_id: order.order_id,
                portfolio: Some(order.portfolio.to_hex()),
                side: order.side,
                price_raw: order.limit_price_raw.to_decimal_string(),
                price: order.limit_price.scaled(PRICE_SCALE)?,
                size_raw: order.posted_size_raw.to_decimal_string(),
                size: order.posted_size.scaled(PRICE_SCALE)?,
            }))
        }
        ArchivedPayload::LimitOrderModified(order) => Some(DrakeRawEventKind::LimitOrderModified {
            order_id: order.order_id,
            portfolio: order.portfolio.as_ref().map(Hex::to_hex),
            side: order.side,
            price_raw: order.new_limit_price_raw.to_decimal_string(),
            price: order.new_limit_price.scaled(PRICE_SCALE)?,
            size_raw: order.new_remaining_size_raw.to_decimal_string(),
            size: order.new_remaining_size.scaled(PRICE_SCALE)?,
        }),
        ArchivedPayload::OrderCancelled(order) => Some(DrakeRawEventKind::RemoveOrder {
            order_id: order.order_id,
            side: order.side,
            source_event_type: DrakeSourceEventType::OrderCancelled,
        }),
        ArchivedPayload::OrderRejectedAndRemoved(order) => Some(DrakeRawEventKind::RemoveOrder {
            order_id: order.order_id,
            side: order.side,
            source_event_type: DrakeSourceEventType::OrderRejectedAndRemoved,
        }),
        ArchivedPayload::TakerOrderExecuted(_) => Some(DrakeRawEventKind::TakerOrderExecuted),
        ArchivedPayload::MakerOrderMatched(fill) => Some(DrakeRawEventKind::MakerOrderMatched {
            order_id: fill.order_id,
            portfolio: Some(fill.portfolio.to_hex()),
            side: fill.order_side,
            price_raw: fill.price_raw.to_decimal_string(),
            price: fill.price.scaled(PRICE_SCALE)?,
            size_raw: fill.size_raw.to_decimal_string(),
            size: fill.size.scaled(PRICE_SCALE)?,
            remaining_size_raw: fill
                .remaining_size_raw
                .as_ref()
                .map(UnscaledDecimal::to_decimal_string),
            remaining_size: fill
                .remaining_size
                .as_ref()
                .map(|size| size.scaled(PRICE_SCALE))
                .transpose()?,
        }),
        ArchivedPayload::OrderStateChanged(change)
            if change.new_state == crate::drake::TERMINAL_ORDER_STATE as i64 =>
        {
            Some(DrakeRawEventKind::RemoveOrder {
                order_id: change.order_id,
                side: change.side,
                source_event_type: DrakeSourceEventType::OrderCancelled,
            })
        }
        ArchivedPayload::OrderStateChanged(_)
        | ArchivedPayload::TriggerOrderCreated(_)
        | ArchivedPayload::OrderSkipped(_) => None,
    })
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
        let Some(DrakeRawEventKind::RemoveOrder {
            order_id,
            side,
            source_event_type,
        }) = order_event_kind(&ArchivedPayload::OrderStateChanged(ArchivedStateChanged {
            order_id: 40,
            side: Some(Side::Buy),
            new_state: 3,
        }))
        .unwrap()
        else {
            panic!("expected terminal state change to replay as remove order");
        };

        assert_eq!(order_id, 40);
        assert_eq!(side, Some(Side::Buy));
        assert_eq!(source_event_type, DrakeSourceEventType::OrderCancelled);
    }

    #[test]
    fn nonterminal_order_state_changed_is_not_a_replay_update() {
        let kind = order_event_kind(&ArchivedPayload::OrderStateChanged(ArchivedStateChanged {
            order_id: 40,
            side: None,
            new_state: 1,
        }))
        .unwrap();
        assert!(kind.is_none());
    }
}
