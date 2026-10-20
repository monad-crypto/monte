use crate::{
    orders::SimulatedOrder,
    reject_reason::RejectReason,
    util::{option_to_string, side_text},
};
use algo_mm_core::{InternalOrderId, OrderId, Side, Timestamp, VenueOrderId};
use algo_mm_execution::{GenericCancel, GenericOrder, GenericReplace};

#[derive(Clone, Debug, PartialEq)]
pub struct SimulatedOrderLogRecord {
    pub timestamp: Timestamp,
    pub event: String,
    pub local_order_id: InternalOrderId,
    pub exchange_order_id: Option<VenueOrderId>,
    pub side: Option<Side>,
    pub price: Option<f64>,
    pub size: Option<f64>,
    pub remaining_size: Option<f64>,
    pub visible_timestamp: Option<Timestamp>,
    pub attached_behind_order_id: Option<OrderId>,
    pub reason: Option<String>,
}

impl SimulatedOrderLogRecord {
    pub(crate) fn submit_requested(
        timestamp: Timestamp,
        visible_timestamp: Timestamp,
        order: &GenericOrder,
    ) -> Self {
        Self {
            timestamp,
            event: "submit_requested".to_owned(),
            local_order_id: order.local_order_id.clone(),
            exchange_order_id: None,
            side: Some(order.side),
            price: Some(order.price),
            size: Some(order.size),
            remaining_size: None,
            visible_timestamp: Some(visible_timestamp),
            attached_behind_order_id: None,
            reason: None,
        }
    }

    pub(crate) fn cancel_requested(
        timestamp: Timestamp,
        visible_timestamp: Timestamp,
        cancel: &GenericCancel,
    ) -> Self {
        Self {
            timestamp,
            event: "cancel_requested".to_owned(),
            local_order_id: cancel.local_order_id.clone(),
            exchange_order_id: cancel.exchange_order_id.clone(),
            side: None,
            price: None,
            size: None,
            remaining_size: None,
            visible_timestamp: Some(visible_timestamp),
            attached_behind_order_id: None,
            reason: None,
        }
    }

    /// The new order of a replace, with the parent's exchange order ID.
    pub(crate) fn replace_requested(
        timestamp: Timestamp,
        visible_timestamp: Timestamp,
        replace: &GenericReplace,
    ) -> Self {
        Self {
            timestamp,
            event: "replace_requested".to_owned(),
            local_order_id: replace.order.local_order_id.clone(),
            exchange_order_id: replace.parent.exchange_order_id.clone(),
            side: Some(replace.order.side),
            price: Some(replace.order.price),
            size: Some(replace.order.size),
            remaining_size: None,
            visible_timestamp: Some(visible_timestamp),
            attached_behind_order_id: None,
            reason: None,
        }
    }

    pub(crate) fn accepted(timestamp: Timestamp, order: &SimulatedOrder) -> Self {
        Self {
            timestamp,
            event: "accepted".to_owned(),
            local_order_id: order.local_order_id.clone(),
            exchange_order_id: Some(order.exchange_order_id.clone()),
            side: Some(order.side),
            price: Some(order.price),
            size: Some(order.size),
            remaining_size: Some(order.remaining_size),
            visible_timestamp: Some(order.accepted_timestamp),
            attached_behind_order_id: order.attached_behind_order_id.clone(),
            reason: None,
        }
    }

    pub(crate) fn rejected(
        timestamp: Timestamp,
        order: &GenericOrder,
        reject_reason: RejectReason,
    ) -> Self {
        Self {
            timestamp,
            event: "rejected".to_owned(),
            local_order_id: order.local_order_id.clone(),
            exchange_order_id: None,
            side: Some(order.side),
            price: Some(order.price),
            size: Some(order.size),
            remaining_size: None,
            visible_timestamp: None,
            attached_behind_order_id: None,
            reason: Some(reject_reason.id().to_owned()),
        }
    }

    pub(crate) fn cancel_accepted(
        timestamp: Timestamp,
        local_order_id: InternalOrderId,
        order: Option<&SimulatedOrder>,
    ) -> Self {
        Self {
            timestamp,
            event: "cancel_accepted".to_owned(),
            local_order_id,
            exchange_order_id: order.map(|order| order.exchange_order_id.clone()),
            side: order.map(|order| order.side),
            price: order.map(|order| order.price),
            size: order.map(|order| order.size),
            remaining_size: order.map(|order| order.remaining_size),
            visible_timestamp: None,
            attached_behind_order_id: order
                .and_then(|order| order.attached_behind_order_id.clone()),
            reason: None,
        }
    }

    pub(crate) fn replace_accepted(timestamp: Timestamp, order: &SimulatedOrder) -> Self {
        Self {
            timestamp,
            event: "replace_accepted".to_owned(),
            local_order_id: order.local_order_id.clone(),
            exchange_order_id: Some(order.exchange_order_id.clone()),
            side: Some(order.side),
            price: Some(order.price),
            size: Some(order.size),
            remaining_size: Some(order.remaining_size),
            visible_timestamp: Some(timestamp),
            attached_behind_order_id: order.attached_behind_order_id.clone(),
            reason: None,
        }
    }

    pub(crate) fn pending_cancel_accepted(timestamp: Timestamp, order: &GenericOrder) -> Self {
        Self {
            timestamp,
            event: "cancel_accepted".to_owned(),
            local_order_id: order.local_order_id.clone(),
            exchange_order_id: None,
            side: Some(order.side),
            price: Some(order.price),
            size: Some(order.size),
            remaining_size: Some(order.size),
            visible_timestamp: None,
            attached_behind_order_id: None,
            reason: None,
        }
    }

    pub(crate) fn expired(
        timestamp: Timestamp,
        order: &SimulatedOrder,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            timestamp,
            event: "expired".to_owned(),
            local_order_id: order.local_order_id.clone(),
            exchange_order_id: Some(order.exchange_order_id.clone()),
            side: Some(order.side),
            price: Some(order.price),
            size: Some(order.size),
            remaining_size: Some(order.remaining_size),
            visible_timestamp: Some(timestamp),
            attached_behind_order_id: order.attached_behind_order_id.clone(),
            reason: Some(reason.into()),
        }
    }

    pub(crate) fn cancel_rejected(
        timestamp: Timestamp,
        local_order_id: InternalOrderId,
        exchange_order_id: Option<VenueOrderId>,
        reject_reason: RejectReason,
    ) -> Self {
        Self {
            timestamp,
            event: "cancel_rejected".to_owned(),
            local_order_id,
            exchange_order_id,
            side: None,
            price: None,
            size: None,
            remaining_size: None,
            visible_timestamp: None,
            attached_behind_order_id: None,
            reason: Some(reject_reason.id().to_owned()),
        }
    }

    pub(crate) fn replace_rejected(
        timestamp: Timestamp,
        replace: &GenericReplace,
        reject_reason: RejectReason,
    ) -> Self {
        Self {
            timestamp,
            event: "replace_rejected".to_owned(),
            local_order_id: replace.order.local_order_id.clone(),
            exchange_order_id: replace.parent.exchange_order_id.clone(),
            side: Some(replace.order.side),
            price: Some(replace.order.price),
            size: Some(replace.order.size),
            remaining_size: None,
            visible_timestamp: None,
            attached_behind_order_id: None,
            reason: Some(reject_reason.id().to_owned()),
        }
    }

    pub(crate) fn filled(
        timestamp: Timestamp,
        local_order_id: InternalOrderId,
        side: Side,
        price: f64,
        fill_quantity: f64,
        remaining_size: f64,
    ) -> Self {
        Self {
            timestamp,
            event: "filled".to_owned(),
            local_order_id,
            exchange_order_id: None,
            side: Some(side),
            price: Some(price),
            size: Some(fill_quantity),
            remaining_size: Some(remaining_size),
            visible_timestamp: None,
            attached_behind_order_id: None,
            reason: None,
        }
    }

    pub(crate) fn to_csv_row(&self) -> Vec<String> {
        vec![
            self.timestamp.to_string(),
            self.event.clone(),
            self.local_order_id.to_string(),
            option_to_string(self.exchange_order_id.as_ref()),
            self.side.map(side_text).unwrap_or_default().to_owned(),
            option_to_string(self.price),
            option_to_string(self.size),
            option_to_string(self.remaining_size),
            option_to_string(self.visible_timestamp),
            option_to_string(self.attached_behind_order_id.as_ref()),
            self.reason.clone().unwrap_or_default(),
        ]
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SimulatedFillLogRecord {
    pub timestamp: Timestamp,
    pub fill_id: String,
    pub local_order_id: InternalOrderId,
    pub side: Side,
    pub price: f64,
    pub quantity: f64,
    pub fee_quote: f64,
    pub remaining_size: f64,
    pub fully_filled: bool,
}

impl SimulatedFillLogRecord {
    pub(crate) fn to_csv_row(&self) -> Vec<String> {
        vec![
            self.timestamp.to_string(),
            self.fill_id.clone(),
            self.local_order_id.to_string(),
            side_text(self.side).to_owned(),
            self.price.to_string(),
            self.quantity.to_string(),
            self.fee_quote.to_string(),
            self.remaining_size.to_string(),
            self.fully_filled.to_string(),
        ]
    }
}
