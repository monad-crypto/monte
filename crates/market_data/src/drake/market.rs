//! Shared conversions between Drake's wire types and the normalized feed.
use super::*;
use algo_mm_core::{Side as CoreSide, Timestamp};
use algo_mm_feed::{BlockchainAttrs, BookUpdate, OrderBookUpdate};

pub(super) fn order_book_update(
    timestamp_ns: i64,
    side: KnownSide,
    price: f64,
    qty_before: f64,
    qty_after: f64,
    order_id: u64,
    order_qty_after: f64,
    previous_location: Option<(KnownSide, f64)>,
    attrs: BlockchainAttrs,
) -> Result<OrderBookUpdate> {
    let mut update = OrderBookUpdate::new(
        BookUpdate::new(
            timestamp_from_i64(timestamp_ns)?,
            core_side(side),
            price,
            qty_before,
            qty_after,
        ),
        order_id.to_string(),
        order_qty_after,
    )
    .with_blockchain_attrs(attrs);
    if let Some((previous_side, previous_price)) = previous_location {
        update = update.with_previous_order_location(core_side(previous_side), previous_price);
    }
    Ok(update)
}

pub(super) fn timestamp_from_i64(timestamp_ns: i64) -> Result<Timestamp> {
    Timestamp::try_from(timestamp_ns).context("market-data timestamp is negative")
}

pub(super) fn blockchain_attrs_from_event(event: &DecodedEvent) -> BlockchainAttrs {
    BlockchainAttrs::new(event.block_number, event.transaction_index, event.log_index)
        .with_transaction_hash(hash_hex(&event.transaction_hash))
}

pub(super) fn core_side(side: KnownSide) -> CoreSide {
    match side {
        KnownSide::Buy => CoreSide::Buy,
        KnownSide::Sell => CoreSide::Sell,
    }
}

pub(super) fn venue_side(side: KnownSide) -> Side {
    match side {
        KnownSide::Buy => Side::Buy,
        KnownSide::Sell => Side::Sell,
    }
}
