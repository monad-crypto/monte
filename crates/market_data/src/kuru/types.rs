use super::*;

#[derive(Clone)]
pub(super) struct MarketParams {
    pub(super) price_precision: u64,
    pub(super) size_precision: BigUint,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct ActiveOrder {
    pub(super) order_id: u64,
    pub(super) owner: Address20,
    pub(super) side: Side,
    pub(super) price_raw: u64,
    pub(super) size_raw: BigUint,
    pub(super) last_block_number: u64,
    pub(super) last_transaction_hash: Hash32,
    pub(super) last_log_index: u64,
    pub(super) last_timestamp_ns: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(super) enum Side {
    Buy,
    Sell,
}

impl Side {
    pub(super) fn avro_enum(self) -> Value {
        match self {
            Side::Buy => Value::Enum(1, "Buy".to_string()),
            Side::Sell => Value::Enum(2, "Sell".to_string()),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SourceEventType {
    OrderCreated,
    FlipOrderCreated,
    FlippedOrderCreated,
    OrderCanceled,
    Trade,
}

impl SourceEventType {
    pub(super) fn avro_enum(self) -> Value {
        match self {
            SourceEventType::OrderCreated => Value::Enum(0, "OrderCreated".to_string()),
            SourceEventType::FlipOrderCreated => Value::Enum(1, "FlipOrderCreated".to_string()),
            SourceEventType::FlippedOrderCreated => {
                Value::Enum(2, "FlippedOrderCreated".to_string())
            }
            SourceEventType::OrderCanceled => Value::Enum(3, "OrderCanceled".to_string()),
            SourceEventType::Trade => Value::Enum(4, "Trade".to_string()),
        }
    }
}

#[derive(Clone)]
pub(super) enum EventPayload {
    OrderCreated {
        source_event_type: SourceEventType,
        order_id: u64,
        owner: Address20,
        side: Side,
        price_raw: u64,
        size_raw: BigUint,
        flipped_id: u64,
        flipped_price_raw: u64,
    },
    OrderCanceled {
        order_id: u64,
        owner: Address20,
        side: Side,
        price_raw: u64,
        size_raw: BigUint,
    },
    Trade {
        order_id: u64,
        side: Side,
        maker: Address20,
        taker: Address20,
        price_raw: BigUint,
        filled_size_raw: BigUint,
        remaining_size_raw: BigUint,
    },
}

#[derive(Clone)]
pub(super) struct DecodedEvent {
    pub(super) block_number: u64,
    pub(super) transaction_index: u64,
    pub(super) log_index: u64,
    pub(super) timestamp_ns: i64,
    pub(super) transaction_hash: Hash32,
    pub(super) block_hash: Option<Hash32>,
    pub(super) payload: EventPayload,
}
