use super::*;

#[derive(Clone)]
pub(super) struct Scale {
    pub(super) numerator: BigUint,
    pub(super) denominator: BigUint,
}

impl Scale {
    pub(super) fn new(numerator: BigUint, denominator: BigUint) -> Result<Self> {
        if numerator.is_zero() {
            bail!("scale numerator must be greater than zero");
        }
        if denominator.is_zero() {
            bail!("scale denominator must be greater than zero");
        }
        Ok(Self {
            numerator,
            denominator,
        })
    }

    pub(super) fn from_denominator(denominator: BigUint) -> Result<Self> {
        Self::new(BigUint::from(1u64), denominator)
    }
}

#[derive(Clone)]
pub(super) struct ActiveOrder {
    pub(super) order_id: u64,
    pub(super) portfolio: Address20,
    pub(super) side: Side,
    pub(super) price_raw: BigUint,
    pub(super) size_raw: BigUint,
    pub(super) reduce_only: bool,
    pub(super) queue_sequence: u64,
    pub(super) last_block_number: u64,
    pub(super) last_transaction_hash: Hash32,
    pub(super) last_log_index: u64,
    pub(super) last_timestamp_ns: i64,
}

pub(super) struct HistoricalBookOrder {
    pub(super) order_id: u64,
    pub(super) portfolio: Address20,
    pub(super) side: KnownSide,
    pub(super) price_raw: BigUint,
    pub(super) size_raw: BigUint,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Side {
    Buy,
    Sell,
    Unknown(u64),
}

impl Side {
    pub(super) fn parse(value: u64) -> Self {
        match value {
            1 => Self::Buy,
            2 => Self::Sell,
            other => Self::Unknown(other),
        }
    }

    pub(super) fn label(self) -> String {
        match self {
            Self::Buy => "Buy".to_string(),
            Self::Sell => "Sell".to_string(),
            Self::Unknown(value) => format!("Unknown({value})"),
        }
    }

    pub(super) fn known(self) -> Option<KnownSide> {
        match self {
            Self::Buy => Some(KnownSide::Buy),
            Self::Sell => Some(KnownSide::Sell),
            Self::Unknown(_) => None,
        }
    }

    pub(super) fn avro_enum(self) -> Value {
        match self {
            Self::Buy => Value::Enum(1, "Buy".to_string()),
            Self::Sell => Value::Enum(2, "Sell".to_string()),
            Self::Unknown(_) => Value::Enum(3, "Unknown".to_string()),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum KnownSide {
    Buy,
    Sell,
}

impl KnownSide {
    pub(super) fn opposite(self) -> Self {
        match self {
            Self::Buy => Self::Sell,
            Self::Sell => Self::Buy,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ContractKind {
    Trading,
    OrderBook,
}

#[derive(Clone)]
pub(super) struct DecodedEvent {
    pub(super) contract_kind: ContractKind,
    pub(super) contract_address: Address20,
    pub(super) block_number: u64,
    pub(super) transaction_index: u64,
    pub(super) log_index: u64,
    pub(super) timestamp_ns: i64,
    pub(super) transaction_hash: Hash32,
    pub(super) payload: EventPayload,
}

#[derive(Clone)]
pub(super) enum EventPayload {
    LimitOrderCreated(LimitOrderCreated),
    LimitOrderModified(LimitOrderModified),
    OrderCancelled(OrderCancelled),
    TakerOrderExecuted(TakerOrderExecuted),
    TriggerOrderCreated(TriggerOrderCreated),
    MakerOrderMatched(MakerOrderMatched),
    OrderRejectedAndRemoved(OrderRejectedAndRemoved),
    OrderStateChanged(OrderStateChanged),
    OrderSkipped(OrderSkipped),
}

impl EventPayload {
    pub(super) fn order_id(&self) -> u64 {
        match self {
            Self::LimitOrderCreated(event) => event.order_id,
            Self::LimitOrderModified(event) => event.order_id,
            Self::OrderCancelled(event) => event.order_id,
            Self::TakerOrderExecuted(event) => event.order_id,
            Self::TriggerOrderCreated(event) => event.order_id,
            Self::MakerOrderMatched(event) => event.order_id,
            Self::OrderRejectedAndRemoved(event) => event.order_id,
            Self::OrderStateChanged(event) => event.order_id,
            Self::OrderSkipped(event) => event.order_id,
        }
    }

    pub(super) fn market_id(&self) -> Option<u64> {
        match self {
            Self::LimitOrderCreated(event) => Some(event.inst_id),
            Self::TakerOrderExecuted(event) => Some(event.inst_id),
            Self::TriggerOrderCreated(event) => Some(event.inst_id),
            Self::MakerOrderMatched(event) => Some(event.inst_id),
            Self::LimitOrderModified(_)
            | Self::OrderCancelled(_)
            | Self::OrderRejectedAndRemoved(_)
            | Self::OrderStateChanged(_)
            | Self::OrderSkipped(_) => None,
        }
    }
}

#[derive(Clone)]
pub(super) struct LimitOrderCreated {
    pub(super) portfolio: Address20,
    pub(super) order_id: u64,
    pub(super) inst_id: u64,
    pub(super) side: Side,
    pub(super) total_size_raw: BigUint,
    pub(super) posted_size_raw: BigUint,
    pub(super) limit_price_raw: BigUint,
    pub(super) reduce_only: bool,
}

#[derive(Clone)]
pub(super) struct LimitOrderModified {
    pub(super) order_id: u64,
    pub(super) new_remaining_size_raw: BigUint,
    pub(super) new_limit_price_raw: BigUint,
}

#[derive(Clone)]
pub(super) struct OrderCancelled {
    pub(super) order_id: u64,
}

#[derive(Clone)]
pub(super) struct TakerOrderExecuted {
    pub(super) order_id: u64,
    pub(super) portfolio: Address20,
    pub(super) inst_id: u64,
    pub(super) side: Side,
    pub(super) order_kind: u64,
    pub(super) execution_price_raw: BigUint,
    pub(super) orderbook_volume_raw: BigUint,
    pub(super) vault_volume_raw: BigUint,
}

#[derive(Clone)]
pub(super) struct TriggerOrderCreated {
    pub(super) portfolio: Address20,
    pub(super) order_id: u64,
    pub(super) inst_id: u64,
    pub(super) trigger_kind: u64,
    pub(super) side: Side,
    pub(super) size_raw: BigUint,
    pub(super) stop_loss_trigger_price_raw: BigUint,
    pub(super) take_profit_trigger_price_raw: BigUint,
    pub(super) reduce_only: bool,
}

#[derive(Clone)]
pub(super) struct MakerOrderMatched {
    pub(super) order_id: u64,
    pub(super) portfolio: Address20,
    pub(super) taker_portfolio: Address20,
    pub(super) inst_id: u64,
    pub(super) order_side: Side,
    pub(super) size_raw: BigUint,
    pub(super) price_raw: BigUint,
}

#[derive(Clone)]
pub(super) struct OrderRejectedAndRemoved {
    pub(super) order_id: u64,
}

#[derive(Clone)]
pub(super) struct OrderStateChanged {
    pub(super) order_id: u64,
    pub(super) new_state: u64,
}

#[derive(Clone)]
pub(super) struct OrderSkipped {
    pub(super) order_id: u64,
    pub(super) revert_reason: Vec<u8>,
}
