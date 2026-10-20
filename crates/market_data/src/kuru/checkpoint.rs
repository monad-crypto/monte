//! The chain position a snapshot row records. The engine owns the recording
//! checkpoint itself.
use super::*;

#[derive(Serialize, Deserialize, Clone)]
pub(super) struct PersistedPosition {
    pub(super) block_number: u64,
    pub(super) transaction_index: u64,
    pub(super) log_index: u64,
    pub(super) transaction_hash_hex: String,
    pub(super) block_hash_hex: Option<String>,
}

impl PersistedPosition {
    pub(super) fn from_event(event: &DecodedEvent) -> Self {
        Self {
            block_number: event.block_number,
            transaction_index: event.transaction_index,
            log_index: event.log_index,
            transaction_hash_hex: hash_hex(&event.transaction_hash),
            block_hash_hex: event.block_hash.map(|hash| hash_hex(&hash)),
        }
    }
}
