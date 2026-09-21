use super::*;

#[derive(Clone)]
pub(super) struct ActiveOrder {
    pub(super) order_id: u64,
    pub(super) account_id: u64,
    pub(super) order_type: OrderType,
    pub(super) side: BookSide,
    pub(super) price_raw: BigUint,
    pub(super) lot_raw: BigUint,
    pub(super) expiry_block: Option<u64>,
    pub(super) queue_sequence: u64,
    pub(super) last_block_number: u64,
    pub(super) last_transaction_hash: Hash32,
    pub(super) last_log_index: u64,
    pub(super) last_timestamp_ns: i64,
}

impl ActiveOrder {
    pub(super) fn key(&self) -> OrderKey {
        OrderKey::new(self.account_id, self.order_id)
    }

    pub(super) fn expires_before(&self, block_number: u64) -> bool {
        self.expiry_block
            .is_some_and(|expiry_block| expiry_block < block_number)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct OrderKey {
    pub(super) account_id: u64,
    pub(super) order_id: u64,
}

impl OrderKey {
    pub(super) fn new(account_id: u64, order_id: u64) -> Self {
        Self {
            account_id,
            order_id,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum BookSide {
    Buy,
    Sell,
}

impl BookSide {
    pub(super) fn avro_enum(self) -> Value {
        match self {
            BookSide::Buy => Value::Enum(1, "Buy".to_string()),
            BookSide::Sell => Value::Enum(2, "Sell".to_string()),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum OrderType {
    OpenLong,
    OpenShort,
    CloseLong,
    CloseShort,
    Cancel,
    IncreasePositionCollateral,
    Change,
    Unknown(u64),
}

impl OrderType {
    pub(super) fn parse(value: u64) -> Self {
        match value {
            0 => Self::OpenLong,
            1 => Self::OpenShort,
            2 => Self::CloseLong,
            3 => Self::CloseShort,
            4 => Self::Cancel,
            5 => Self::IncreasePositionCollateral,
            6 => Self::Change,
            other => Self::Unknown(other),
        }
    }

    pub(super) fn side(self) -> Option<BookSide> {
        match self {
            Self::OpenLong | Self::CloseShort => Some(BookSide::Buy),
            Self::OpenShort | Self::CloseLong => Some(BookSide::Sell),
            Self::Cancel | Self::IncreasePositionCollateral | Self::Change | Self::Unknown(_) => {
                None
            }
        }
    }

    pub(super) fn request_avro_enum(self) -> Value {
        match self {
            Self::OpenLong => Value::Enum(0, "OpenLong".to_string()),
            Self::OpenShort => Value::Enum(1, "OpenShort".to_string()),
            Self::CloseLong => Value::Enum(2, "CloseLong".to_string()),
            Self::CloseShort => Value::Enum(3, "CloseShort".to_string()),
            Self::Cancel => Value::Enum(4, "Cancel".to_string()),
            Self::IncreasePositionCollateral => {
                Value::Enum(5, "IncreasePositionCollateral".to_string())
            }
            Self::Change => Value::Enum(6, "Change".to_string()),
            Self::Unknown(_) => Value::Enum(7, "Unknown".to_string()),
        }
    }

    pub(super) fn book_order_avro_enum(self) -> Value {
        match self {
            Self::OpenLong => Value::Enum(0, "OpenLong".to_string()),
            Self::OpenShort => Value::Enum(1, "OpenShort".to_string()),
            Self::CloseLong => Value::Enum(2, "CloseLong".to_string()),
            Self::CloseShort => Value::Enum(3, "CloseShort".to_string()),
            Self::Cancel => Value::Enum(4, "Cancel".to_string()),
            Self::IncreasePositionCollateral | Self::Change | Self::Unknown(_) => {
                Value::Enum(5, "Unknown".to_string())
            }
        }
    }

    pub(super) fn label(self) -> &'static str {
        match self {
            Self::OpenLong => "OpenLong",
            Self::OpenShort => "OpenShort",
            Self::CloseLong => "CloseLong",
            Self::CloseShort => "CloseShort",
            Self::Cancel => "Cancel",
            Self::IncreasePositionCollateral => "IncreasePositionCollateral",
            Self::Change => "Change",
            Self::Unknown(_) => "Unknown",
        }
    }
}

#[derive(Clone)]
pub(super) struct DecodedEvent {
    pub(super) block_number: u64,
    pub(super) transaction_index: u64,
    pub(super) log_index: u64,
    pub(super) timestamp_ns: i64,
    pub(super) received_timestamp_ns: i64,
    pub(super) transaction_hash: Hash32,
    pub(super) block_hash: Option<Hash32>,
    pub(super) payload: RawPayload,
}

#[derive(Clone)]
pub(super) enum RawPayload {
    OrderRequest(OrderRequest),
    OrderPlaced(OrderPlaced),
    OrderChanged(OrderChanged),
    OrderCancelled(OrderCancelled),
    AuthorityCancelled(AuthorityCancelled),
    MakerOrderFilled(MakerOrderFilled),
    TakerOrderFilled(TakerOrderFilled),
    ClearingOrder(ClearingOrder),
    OrderPostFailed(OrderPostFailed),
    UnableToCancelOrder(UnableToCancelOrder),
    MakerOrderSettlementFailed(MakerOrderSettlementFailed),
    OrderBatchCompleted(OrderBatchCompleted),
    PositionClosed(PositionClosed),
}

#[derive(Clone)]
pub(super) struct PendingOrderContext {
    pub(super) request: OrderRequest,
    pub(super) clearing_remaining_order: bool,
    pub(super) position_closed_at_log_index: Option<u64>,
}

impl PendingOrderContext {
    pub(super) fn new(request: OrderRequest) -> Self {
        Self {
            request,
            clearing_remaining_order: false,
            position_closed_at_log_index: None,
        }
    }

    pub(super) fn maker_fill_forces_removal(&self, log_index: u64, order_type: OrderType) -> bool {
        if self.clearing_remaining_order {
            return true;
        }
        if !matches!(order_type, OrderType::CloseLong | OrderType::CloseShort) {
            return false;
        }
        let Some(position_closed_at) = self.position_closed_at_log_index else {
            return false;
        };
        log_index.checked_sub(1) == Some(position_closed_at)
            || log_index.checked_sub(2) == Some(position_closed_at)
    }
}

#[derive(Clone)]
pub(super) struct OrderRequest {
    pub(super) perp_id: u64,
    pub(super) account_id: u64,
    pub(super) order_desc_id: u64,
    pub(super) order_id: u64,
    pub(super) order_type: OrderType,
    pub(super) price_pns: BigUint,
    pub(super) lot_lns: BigUint,
    pub(super) expiry_block: Option<u64>,
    pub(super) post_only: bool,
    pub(super) fill_or_kill: bool,
    pub(super) immediate_or_cancel: bool,
    pub(super) max_matches: u64,
    pub(super) leverage_hdths: u64,
    pub(super) last_execution_block: Option<u64>,
    pub(super) amount_cns: BigInt,
    pub(super) max_neg_pnl_collat_bps: u64,
    pub(super) gas_left: u64,
}

#[derive(Clone)]
pub(super) struct OrderPlaced {
    pub(super) order_id: u64,
    pub(super) lot_lns: BigUint,
    pub(super) locked_balance_cns: BigUint,
    pub(super) amount_cns: BigInt,
    pub(super) balance_cns: BigUint,
}

#[derive(Clone)]
pub(super) struct OrderChanged {
    pub(super) order_id: u64,
    pub(super) price_pns: BigUint,
    pub(super) lot_lns: BigUint,
    pub(super) expiry_block: Option<u64>,
    pub(super) locked_balance_cns: BigUint,
    pub(super) balance_cns: BigUint,
}

#[derive(Clone)]
pub(super) struct OrderCancelled {
    pub(super) locked_balance_cns: BigUint,
    pub(super) amount_cns: BigInt,
    pub(super) balance_cns: BigUint,
}

#[derive(Clone, Copy)]
pub(super) enum CancelAuthority {
    Admin,
    Liquidator,
}

#[derive(Clone)]
pub(super) struct AuthorityCancelled {
    pub(super) authority: CancelAuthority,
    pub(super) perp_id: u64,
    pub(super) account_id: u64,
    pub(super) order_id: u64,
    pub(super) locked_balance_cns: BigUint,
}

#[derive(Clone)]
pub(super) struct MakerOrderFilled {
    pub(super) perp_id: u64,
    pub(super) account_id: u64,
    pub(super) order_id: u64,
    pub(super) price_pns: BigUint,
    pub(super) lot_lns: BigUint,
    pub(super) fee_cns: BigUint,
    pub(super) locked_balance_cns: BigUint,
    pub(super) amount_cns: BigInt,
    pub(super) balance_cns: BigUint,
}

#[derive(Clone)]
pub(super) struct TakerOrderFilled {
    pub(super) entry_price_pns: BigUint,
    pub(super) collateral_price_pns: BigUint,
    pub(super) pnl_price_pns: BigUint,
    pub(super) lot_lns: BigUint,
    pub(super) fee_cns: BigUint,
    pub(super) amount_cns: BigInt,
    pub(super) balance_cns: BigUint,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ClearingReason {
    Expired,
    FrozenAccount,
    InvalidClose,
    RemainingLockBeyondBalance,
    SelfMatching,
}

#[derive(Clone)]
pub(super) struct ClearingOrder {
    pub(super) reason: ClearingReason,
    pub(super) perp_id: u64,
    pub(super) account_id: u64,
    pub(super) order_id: u64,
    pub(super) price_pns: Option<BigUint>,
    pub(super) remaining_lot_lns: Option<BigUint>,
    pub(super) locked_balance_cns: BigUint,
    pub(super) excessive_locked_balance_cns: Option<BigUint>,
    pub(super) recycler_account_id: Option<u64>,
    pub(super) recycler_amount_cns: Option<BigInt>,
    pub(super) recycler_balance_cns: Option<BigUint>,
}

#[derive(Clone)]
pub(super) struct OrderPostFailed {
    pub(super) reason: u64,
}

#[derive(Clone)]
pub(super) struct UnableToCancelOrder {
    pub(super) perp_id: u64,
    pub(super) order_id: u64,
}

#[derive(Clone)]
pub(super) struct MakerOrderSettlementFailed {
    pub(super) perp_id: u64,
    pub(super) account_id: u64,
    pub(super) order_id: u64,
    pub(super) order_type: u64,
    pub(super) price_pns: BigUint,
    pub(super) lot_lns: BigUint,
    pub(super) reason: u64,
}

#[derive(Clone)]
pub(super) struct OrderBatchCompleted {
    pub(super) gas_left: u64,
}

#[derive(Clone)]
pub(super) struct PositionClosed {
    pub(super) perp_id: u64,
    pub(super) account_id: u64,
    pub(super) position_type: u64,
    pub(super) price_pns: BigUint,
    pub(super) delta_pnl_cns: BigInt,
    pub(super) funding_cns: BigInt,
}

#[derive(Clone)]
pub(super) struct NormalizedEvent {
    pub(super) market_id: u64,
    pub(super) payload: NormalizedPayload,
}

#[derive(Clone)]
pub(super) enum NormalizedPayload {
    OrderExpired {
        account_id: u64,
        order_id: u64,
    },
    OrderRequest(OrderRequest),
    OrderPlaced(NormalizedOrder),
    OrderChanged(NormalizedOrder),
    OrderCancelled {
        order_id: u64,
        account_id: u64,
        locked_balance_cns: BigUint,
        amount_cns: BigInt,
        balance_cns: BigUint,
    },
    AuthorityCancelled {
        authority: CancelAuthority,
        account_id: u64,
        order_id: u64,
        locked_balance_cns: BigUint,
    },
    MakerOrderFilled(NormalizedMakerFill),
    TakerOrderFilled(TakerOrderFilled),
    ClearingOrder {
        reason: ClearingReason,
        account_id: u64,
        order_id: u64,
        price_raw: Option<BigUint>,
        remaining_lot_raw: Option<BigUint>,
        locked_balance_cns: BigUint,
        excessive_locked_balance_cns: Option<BigUint>,
        recycler_account_id: Option<u64>,
        recycler_amount_cns: Option<BigInt>,
        recycler_balance_cns: Option<BigUint>,
    },
    OrderPostFailed {
        reason: u64,
        order_id: u64,
        account_id: u64,
    },
    UnableToCancelOrder {
        order_id: u64,
        account_id: u64,
    },
    MakerOrderSettlementFailed {
        account_id: u64,
        order_id: u64,
        order_type: u64,
        price_raw: BigUint,
        lot_raw: BigUint,
        reason: u64,
    },
    OrderBatchCompleted(OrderBatchCompleted),
    PositionClosed(PositionClosed),
}

#[derive(Clone)]
pub(super) struct NormalizedOrder {
    pub(super) order_id: u64,
    pub(super) account_id: u64,
    pub(super) order_type: OrderType,
    pub(super) side: BookSide,
    pub(super) price_raw: BigUint,
    pub(super) lot_raw: BigUint,
    pub(super) expiry_block: Option<u64>,
    pub(super) locked_balance_cns: Option<BigUint>,
    pub(super) amount_cns: Option<BigInt>,
    pub(super) balance_cns: Option<BigUint>,
}

impl NormalizedOrder {
    pub(super) fn key(&self) -> OrderKey {
        OrderKey::new(self.account_id, self.order_id)
    }
}

#[derive(Clone)]
pub(super) struct NormalizedMakerFill {
    pub(super) account_id: u64,
    pub(super) order_id: u64,
    pub(super) price_raw: BigUint,
    pub(super) filled_lot_raw: BigUint,
    pub(super) fee_cns: BigUint,
    pub(super) locked_balance_cns: BigUint,
    pub(super) amount_cns: BigInt,
    pub(super) balance_cns: BigUint,
    pub(super) remaining_lot_raw: Option<BigUint>,
}
