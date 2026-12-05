//! Modifies: a replace as one `batchModify` entry that names the old order by
//! cloid and gives the new order its own, and the reading of its reply. See
//! the module docs of [`super`] for how the venue applies one.

use super::{
    Batch, CancelState, Cloid, HyperliquidOrders, MAX_POSTS_IN_FLIGHT, MODIFY_PLACEMENT_FAILED,
    MODIFY_TARGET_GONE, Post, cloid_text, text,
};
use crate::hyperliquid::wire::Wire;
use crate::worker::{Stamp, VenueEvent};
use algo_mm_core::{OrderType, TimeInForce, Timestamp};
use algo_mm_execution::{ExecutionError, OrderEvent, RejectReason, ReplaceOrderRequest};
use serde_json::Value;

impl HyperliquidOrders {
    /// Queue a modify that cancels `request.cancel`'s order and rests
    /// `request.submit` under its own cloid, or say why it cannot be sent.
    pub(crate) fn replace(
        &mut self,
        request: &ReplaceOrderRequest,
        now: Timestamp,
    ) -> Result<(), RejectReason> {
        let Some(&parent) = self.cloids.get(&request.cancel.internal_order_id) else {
            return Err(RejectReason::OrderNotLive(format!(
                "Hyperliquid order {} is not open",
                request.cancel.internal_order_id
            )));
        };
        let old = &self.orders[&parent];
        if old.tif == "Ioc" || old.cancel != CancelState::None || old.ending.is_some() {
            return Err(RejectReason::OrderNotLive(format!(
                "Hyperliquid order {} is leaving the book",
                old.internal_order_id
            )));
        }
        if !matches!(
            (request.submit.order_type, request.submit.time_in_force),
            (OrderType::Limit, TimeInForce::Gtc)
        ) {
            return Err(RejectReason::InvalidOrder(
                "a Hyperliquid modify rests a limit order".to_owned(),
            ));
        }
        let child = self.open_order(&request.submit, now)?;
        // The modify is the old order's cancel: its update ends it as such.
        self.orders.get_mut(&parent).expect("checked above").cancel = CancelState::Sent;
        self.queued_modifies.push((parent, child));
        Ok(())
    }

    /// The queued modifies as one signed post, or `None` when there are none
    /// or too many posts are in flight.
    pub(super) fn modify_post(&mut self, now: Timestamp) -> Result<Option<Post>, String> {
        let modifies: Vec<(Cloid, Cloid)> = std::mem::take(&mut self.queued_modifies)
            .into_iter()
            .filter(|(_, child)| self.orders.contains_key(child))
            .collect();
        if modifies.is_empty() {
            return Ok(None);
        }
        if self.in_flight.len() >= MAX_POSTS_IN_FLIGHT {
            self.queued_modifies = modifies;
            return Ok(None);
        }
        let entries = modifies
            .iter()
            .map(|(parent, child)| {
                Wire::Map(vec![
                    ("oid", Wire::Str(cloid_text(*parent))),
                    ("order", self.order_wire(*child)),
                ])
            })
            .collect();
        let action = Wire::Map(vec![
            ("type", Wire::str("batchModify")),
            ("modifies", Wire::Array(entries)),
        ]);
        for (parent, child) in &modifies {
            if let Some(order) = self.orders.get_mut(parent) {
                order.cancel_early = order.placing;
            }
            self.orders
                .get_mut(child)
                .expect("filtered open")
                .placement_sent = true;
        }
        self.post(action, Some(Batch::Modify(modifies)), now)
            .map(Some)
    }

    /// One modify's status. Accepted, it answers the new order as a placement
    /// would, and the old order's update ends it as cancelled. Refused:
    ///
    /// - after the venue cancelled the old order (`Error placing new order
    ///   during modify`), only the new order is rejected;
    /// - because the venue holds no such old order: if its placement is still
    ///   unacknowledged, the modify may have overtaken it, so the modify rolls
    ///   back and the old order rests; if it was already acknowledged (or
    ///   ended), it filled or cancelled on the venue and its update is in
    ///   flight, so only the new order is rejected while the old order stays
    ///   pending cancel;
    /// - for anything else, such as a rate limit, the modify rolls back.
    pub(super) fn on_modify_status(
        &mut self,
        parent: Cloid,
        child: Cloid,
        status: &Value,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(error) = status.get("error") else {
            if let Some(order) = self.orders.get_mut(&parent) {
                order.cancel_early = false;
            }
            return self.on_place_status(child, status, now, events);
        };
        let reason = text(error);
        if let Some(placement) = reason.strip_prefix(MODIFY_PLACEMENT_FAILED) {
            if let Some(order) = self.orders.get_mut(&parent) {
                order.cancel_early = false;
            }
            return self.reject(child, placement, Stamp::Local(now), events);
        }
        let parent_early = self
            .orders
            .get(&parent)
            .is_some_and(|order| order.ending.is_none() && (order.placing || order.cancel_early));
        if reason.contains(MODIFY_TARGET_GONE) && !parent_early {
            return self.reject_with(child, RejectReason::ReplacedOrderGone, now, events);
        }
        if let Some(order) = self.orders.get_mut(&parent) {
            order.cancel_early = false;
            order.cancel = CancelState::None;
            events.push(VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now,
                internal_order_id: order.internal_order_id.clone(),
                reason: RejectReason::BatchRolledBack,
                transaction_hash: None,
            }));
        }
        if reason.contains(MODIFY_TARGET_GONE) {
            self.reject_with(child, RejectReason::ReplacedOrderGone, now, events)
        } else {
            self.reject(child, &reason, Stamp::Local(now), events)
        }
    }

    /// The venue refused the placement for `reason`, given directly.
    fn reject_with(
        &mut self,
        cloid: Cloid,
        reason: RejectReason,
        timestamp: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if !self.orders.contains_key(&cloid) {
            return Ok(());
        }
        let order = self.remove(cloid);
        events.push(VenueEvent::local(OrderEvent::Rejected {
            timestamp,
            internal_order_id: order.internal_order_id,
            reason,
            transaction_hash: None,
        }));
        Ok(())
    }
}
