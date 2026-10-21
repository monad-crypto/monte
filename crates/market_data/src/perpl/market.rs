//! Helpers the Perpl venue and book share: timestamps, sides, and the chain
//! attributes an event carries.
use super::*;
use algo_mm_core::{Side as CoreSide, Timestamp};
use algo_mm_feed::BlockchainAttrs;

pub(super) fn timestamp_from_i64(timestamp_ns: i64) -> Result<Timestamp> {
    Timestamp::try_from(timestamp_ns).context("market-data timestamp is negative")
}

pub(super) fn blockchain_attrs_from_event(event: &DecodedEvent) -> BlockchainAttrs {
    BlockchainAttrs::new(event.block_number, event.transaction_index, event.log_index)
        .with_transaction_hash(hash_hex(&event.transaction_hash))
}

pub(super) fn core_side(side: BookSide) -> CoreSide {
    match side {
        BookSide::Buy => CoreSide::Buy,
        BookSide::Sell => CoreSide::Sell,
    }
}
