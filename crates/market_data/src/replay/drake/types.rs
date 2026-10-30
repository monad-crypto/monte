use algo_mm_core::Side;
use algo_mm_feed::BlockchainAttrs;

use crate::replay::ChainPosition;

#[derive(Clone, Debug)]
pub(super) struct DrakeRawEvent {
    pub(super) timestamp_ns: i64,
    pub(super) received_timestamp_ns: Option<i64>,
    pub(super) blockchain_attrs: Option<BlockchainAttrs>,
    pub(super) chain_position: Option<ChainPosition>,
    pub(super) kind: DrakeRawEventKind,
}

#[derive(Clone, Debug)]
pub(super) enum DrakeRawEventKind {
    Snapshot {
        bids: Vec<DrakeOrder>,
        asks: Vec<DrakeOrder>,
    },
    LimitOrderCreated(DrakeOrder),
    LimitOrderModified {
        order_id: u64,
        portfolio: Option<String>,
        side: Option<Side>,
        price_raw: String,
        price: f64,
        size_raw: String,
        size: f64,
    },
    RemoveOrder {
        order_id: u64,
        side: Option<Side>,
        source_event_type: algo_mm_engine::DrakeSourceEventType,
    },
    MakerOrderMatched {
        order_id: u64,
        portfolio: Option<String>,
        side: Side,
        price_raw: String,
        price: f64,
        size_raw: String,
        size: f64,
        remaining_size_raw: Option<String>,
        remaining_size: Option<f64>,
    },
    TakerOrderExecuted,
}

#[derive(Clone, Debug)]
pub(super) struct DrakeOrder {
    pub(super) order_id: u64,
    pub(super) portfolio: Option<String>,
    pub(super) side: Side,
    pub(super) price_raw: String,
    pub(super) price: f64,
    pub(super) size_raw: String,
    pub(super) size: f64,
}
