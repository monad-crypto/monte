use algo_mm_core::{
    ActorId, InstrumentId, InternalOrderId, OrderType, Side, StrategyId, TimeInForce, Timestamp,
    VenueOrderId,
};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderStatus {
    PendingSubmit,
    /// On the book: accepted, not yet filled, canceled, or expired.
    Resting,
    PartiallyFilled,
    Filled,
    /// A cancel sent for an order that was resting.
    PendingCancel,
    /// A cancel sent before the venue acknowledged the submit.
    PendingSubmitAndCancel,
    Canceled,
    Rejected,
    Expired,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CancelOrderIdentifier {
    #[default]
    InternalOrderId,
    VenueOrderId,
}

impl CancelOrderIdentifier {
    pub fn can_cancel_pending_submit(self) -> bool {
        matches!(self, Self::InternalOrderId)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct LiveOrder {
    pub internal_order_id: InternalOrderId,
    pub venue_order_id: Option<VenueOrderId>,
    pub strategy_id: StrategyId,
    pub actor_id: ActorId,
    pub instrument: InstrumentId,
    pub side: Side,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    pub post_only: bool,
    pub price: f64,
    pub quantity: f64,
    pub remaining_quantity: f64,
    pub filled_quantity: f64,
    pub fee_quote: f64,
    pub status: OrderStatus,
    pub created_timestamp: Timestamp,
    pub updated_timestamp: Timestamp,
    /// The order this one replaces: a modify cancels the parent and submits
    /// this order in one venue request.
    pub parent_internal_order_id: Option<InternalOrderId>,
    pub(crate) fill_ids: BTreeSet<String>,
}

impl LiveOrder {
    pub fn is_open(&self) -> bool {
        matches!(
            self.status,
            OrderStatus::PendingSubmit
                | OrderStatus::Resting
                | OrderStatus::PartiallyFilled
                | OrderStatus::PendingCancel
                | OrderStatus::PendingSubmitAndCancel
        )
    }

    pub fn is_cancelable(&self) -> bool {
        self.is_cancelable_with(CancelOrderIdentifier::InternalOrderId)
    }

    pub fn is_cancelable_with(&self, cancel_identifier: CancelOrderIdentifier) -> bool {
        if self.time_in_force != TimeInForce::Gtc {
            return false;
        }

        match cancel_identifier {
            CancelOrderIdentifier::InternalOrderId => matches!(
                self.status,
                OrderStatus::PendingSubmit | OrderStatus::Resting | OrderStatus::PartiallyFilled
            ),
            CancelOrderIdentifier::VenueOrderId => {
                matches!(
                    self.status,
                    OrderStatus::Resting | OrderStatus::PartiallyFilled
                ) && self.venue_order_id.is_some()
            }
        }
    }

    pub fn is_modifiable(&self) -> bool {
        matches!(
            self.status,
            OrderStatus::Resting | OrderStatus::PartiallyFilled
        ) && self.order_type == OrderType::Limit
            && self.time_in_force == TimeInForce::Gtc
    }

    pub fn is_resting(&self) -> bool {
        self.is_open() && self.time_in_force == TimeInForce::Gtc
    }
}
