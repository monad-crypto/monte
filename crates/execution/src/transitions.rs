use crate::{LiveOrder, OrderManagerError, OrderStatus, RejectReason};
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
        OrderStatus::Resting | OrderStatus::PendingCancel | OrderStatus::PendingFill => {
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
    _reason: &RejectReason,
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

/// The cancel failed, so the order is back where it was before the cancel,
/// unless it failed because the order already filled: then it is off the book
/// and waits in `PendingFill` for that fill, so nothing cancels or modifies it
/// again. A cancel reject for an order that has already left the book changes
/// nothing. A modify's cancel is the modify: failing it leaves this order no
/// longer being replaced.
pub(crate) fn apply_cancel_rejected(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    reason: &RejectReason,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingCancel => {
            order.status = if *reason == RejectReason::OrderAlreadyFilled {
                OrderStatus::PendingFill
            } else {
                OrderStatus::Resting
            };
            order.replaced_by = None;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::PendingSubmitAndCancel => {
            order.status = OrderStatus::PendingSubmit;
            order.replaced_by = None;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Resting
        | OrderStatus::PendingFill
        | OrderStatus::Filled
        | OrderStatus::Canceled
        | OrderStatus::Rejected
        | OrderStatus::Expired => Ok(false),
        _ => Err(invalid_transition(order, "cancel_rejected")),
    }
}

/// How far a fill may exceed what is left of its order before it is refused.
/// What is left is the order quantity less the f64 fills so far, so it can sit
/// a few ulps below the venue's exact figure: 1000 less a 376.7138423393 fill
/// leaves 623.2861576606999, and the venue then fills the last 623.2861576607.
/// An absolute `f64::EPSILON` only covers that for quantities below about 1,
/// so the slack scales with the order. A fill within it fills what is left.
fn fill_slack(order_quantity: f64) -> f64 {
    f64::EPSILON.max(order_quantity.abs() * 1e-12)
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

    if matches!(order.status, OrderStatus::Canceled | OrderStatus::Expired) {
        return apply_fill_after_cancel(order, timestamp, fill_id, side, quantity, fee_quote);
    }

    if !matches!(
        order.status,
        OrderStatus::PendingSubmit
            | OrderStatus::Resting
            | OrderStatus::PendingCancel
            | OrderStatus::PendingSubmitAndCancel
            | OrderStatus::PendingFill
    ) {
        return Err(invalid_transition(order, "filled"));
    }
    if order.side != side {
        return Err(OrderManagerError::InvalidOrder {
            field: "side",
            message: "fill side does not match order side".to_owned(),
        });
    }
    if quantity > order.remaining_quantity + fill_slack(order.quantity) {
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
    } else if order.status == OrderStatus::PendingFill {
        OrderStatus::PendingFill
    } else {
        OrderStatus::Resting
    };
    order.updated_timestamp = timestamp;
    Ok(true)
}

/// The venue reported the order left the book with a fill, so whatever the
/// fill quantities leave is a remainder no fill will ever take: for example
/// one raw size unit a venue discarded as dust. The order is filled, which
/// also ends a `PendingFill` wait. Runs after the fill is applied.
pub(crate) fn apply_left_book(order: &mut LiveOrder, timestamp: Timestamp) -> bool {
    if !matches!(
        order.status,
        OrderStatus::PendingSubmit
            | OrderStatus::Resting
            | OrderStatus::PendingCancel
            | OrderStatus::PendingSubmitAndCancel
            | OrderStatus::PendingFill
    ) {
        return false;
    }
    order.remaining_quantity = 0.0;
    order.status = OrderStatus::Filled;
    order.updated_timestamp = timestamp;
    true
}

/// A fill can reach us after its order's cancel was acknowledged: the venue
/// filled part of the order, then the cancel removed the rest. On KURU2 the
/// cancel's receipt arrives before the market data carrying a trade one block
/// earlier. The fill still happened, so it counts; the order stays canceled.
/// The same holds after an expiry: an order waiting in `PendingFill` can see
/// its remainder expire before the fill its cancel reject promised arrives.
/// It can be for at most the quantity the order had not filled.
fn apply_fill_after_cancel(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    fill_id: &str,
    side: Side,
    quantity: f64,
    fee_quote: f64,
) -> Result<bool, OrderManagerError> {
    if order.side != side {
        return Err(OrderManagerError::InvalidOrder {
            field: "side",
            message: "fill side does not match order side".to_owned(),
        });
    }
    let unfilled = order.quantity - order.filled_quantity;
    if quantity > unfilled + fill_slack(order.quantity) {
        return Err(OrderManagerError::InvalidOrder {
            field: "quantity",
            message: "fill after cancel exceeds the order's unfilled quantity".to_owned(),
        });
    }
    order.fill_ids.insert(fill_id.to_owned());
    order.filled_quantity += quantity;
    order.fee_quote += fee_quote;
    order.updated_timestamp = timestamp;
    Ok(true)
}

/// The venue ended what was left of the order without a fill. That includes
/// an order waiting in `PendingFill`: its cancel was refused because it left
/// the book, and leaving partly filled, the rest expired rather than filled.
pub(crate) fn apply_expired(
    order: &mut LiveOrder,
    timestamp: Timestamp,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingSubmit
        | OrderStatus::Resting
        | OrderStatus::PendingCancel
        | OrderStatus::PendingSubmitAndCancel
        | OrderStatus::PendingFill => {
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
