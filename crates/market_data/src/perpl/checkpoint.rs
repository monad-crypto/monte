//! The chain position a snapshot row records, and the side and order type an
//! expired order leaves behind. The engine owns the recording checkpoint itself.
use super::*;

#[derive(Clone)]
pub(super) struct PersistedPosition {
    pub(super) block_number: u64,
    pub(super) log_index: u64,
    pub(super) transaction_hash_hex: String,
}

impl PersistedPosition {
    pub(super) fn from_event(event: &DecodedEvent) -> Self {
        Self {
            block_number: event.block_number,
            log_index: event.log_index,
            transaction_hash_hex: hash_hex(&event.transaction_hash),
        }
    }
}

/// A change request names an order that may already have expired, and carries
/// neither a side nor an order type of its own, so these two outlive it.
#[derive(Clone, Copy)]
pub(super) struct ExpiredOrderAttrs {
    pub(super) order_type: OrderType,
    pub(super) side: BookSide,
}
