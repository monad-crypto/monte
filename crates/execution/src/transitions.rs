use crate::{LiveOrder, OrderManagerError, OrderStatus};
use algo_mm_core::{Side, Timestamp, VenueOrderId};

/// The submit reached the book. A cancel sent before the ack is still in
/// flight; a late ack after a fill only records the venue order ID.
pub(crate) fn apply_accepted(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    venue_order_id: VenueOrderId,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingSubmit => {
            order.venue_order_id = Some(venue_order_id);
            order.status = OrderStatus::Resting;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::PendingSubmitAndCancel => {
            order.venue_order_id = Some(venue_order_id);
            order.status = OrderStatus::PendingCancel;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Resting | OrderStatus::PartiallyFilled | OrderStatus::PendingCancel => {
            if order.venue_order_id.is_some() {
                return Ok(false);
            }
            order.venue_order_id = Some(venue_order_id);
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        _ => Err(invalid_transition(order, "accepted")),
    }
}

pub(crate) fn apply_rejected(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    _reason: &str,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingSubmit | OrderStatus::PendingSubmitAndCancel => {
            order.status = OrderStatus::Rejected;
            order.remaining_quantity = 0.0;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Rejected => Ok(false),
        _ => Err(invalid_transition(order, "rejected")),
    }
}

pub(crate) fn apply_cancel_accepted(
    order: &mut LiveOrder,
    timestamp: Timestamp,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingCancel | OrderStatus::PendingSubmitAndCancel => {
            order.status = OrderStatus::Canceled;
            order.remaining_quantity = 0.0;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Canceled | OrderStatus::Filled | OrderStatus::Expired => Ok(false),
        _ => Err(invalid_transition(order, "cancel_accepted")),
    }
}

/// The cancel failed, so the order is back where it was before the cancel. A
/// cancel reject for an order that has already left the book changes nothing.
pub(crate) fn apply_cancel_rejected(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    _reason: &str,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingCancel => {
            order.status = if order.filled_quantity > 0.0 {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Resting
            };
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::PendingSubmitAndCancel => {
            order.status = OrderStatus::PendingSubmit;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Resting
        | OrderStatus::PartiallyFilled
        | OrderStatus::Filled
        | OrderStatus::Canceled
        | OrderStatus::Rejected
        | OrderStatus::Expired => Ok(false),
        _ => Err(invalid_transition(order, "cancel_rejected")),
    }
}

pub(crate) fn apply_fill(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    fill_id: &str,
    side: Side,
    price: f64,
    quantity: f64,
    fee_quote: f64,
) -> Result<bool, OrderManagerError> {
    validate_positive_finite("price", price)?;
    validate_positive_finite("quantity", quantity)?;
    // A negative fee is a maker rebate (for example on Crystal).
    if !fee_quote.is_finite() {
        return Err(OrderManagerError::InvalidOrder {
            field: "fee_quote",
            message: "must be finite".to_owned(),
        });
    }

    if order.fill_ids.contains(fill_id) {
        return Ok(false);
    }

    if !matches!(
        order.status,
        OrderStatus::PendingSubmit
            | OrderStatus::Resting
            | OrderStatus::PartiallyFilled
            | OrderStatus::PendingCancel
            | OrderStatus::PendingSubmitAndCancel
    ) {
        return Err(invalid_transition(order, "filled"));
    }
    if order.side != side {
        return Err(OrderManagerError::InvalidOrder {
            field: "side",
            message: "fill side does not match order side".to_owned(),
        });
    }
    if quantity > order.remaining_quantity + f64::EPSILON {
        return Err(OrderManagerError::InvalidOrder {
            field: "quantity",
            message: "fill quantity exceeds remaining order quantity".to_owned(),
        });
    }

    // A fill shows the order reached the book, so a cancel sent before the
    // ack now waits like any other.
    let was_pending_cancel = matches!(
        order.status,
        OrderStatus::PendingCancel | OrderStatus::PendingSubmitAndCancel
    );
    order.fill_ids.insert(fill_id.to_owned());
    order.filled_quantity += quantity;
    order.remaining_quantity = (order.remaining_quantity - quantity).max(0.0);
    order.fee_quote += fee_quote;
    order.status = if order.remaining_quantity <= f64::EPSILON {
        order.remaining_quantity = 0.0;
        OrderStatus::Filled
    } else if was_pending_cancel {
        OrderStatus::PendingCancel
    } else {
        OrderStatus::PartiallyFilled
    };
    order.updated_timestamp = timestamp;
    Ok(true)
}

pub(crate) fn apply_expired(
    order: &mut LiveOrder,
    timestamp: Timestamp,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingSubmit
        | OrderStatus::Resting
        | OrderStatus::PartiallyFilled
        | OrderStatus::PendingCancel
        | OrderStatus::PendingSubmitAndCancel => {
            order.status = OrderStatus::Expired;
            order.remaining_quantity = 0.0;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Expired => Ok(false),
        _ => Err(invalid_transition(order, "expired")),
    }
}

fn invalid_transition(order: &LiveOrder, event: &'static str) -> OrderManagerError {
    OrderManagerError::InvalidTransition {
        internal_order_id: order.internal_order_id.clone(),
        status: order.status,
        event,
    }
}

pub(crate) fn validate_positive_finite(
    field: &'static str,
    value: f64,
) -> Result<(), OrderManagerError> {
    if value.is_finite() && value > 0.0 {
        Ok(())
    } else {
        Err(OrderManagerError::InvalidOrder {
            field,
            message: "must be positive and finite".to_owned(),
        })
    }
}
