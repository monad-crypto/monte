//! Handling Based REST order replies (`POST /fapi/v1/order`,
//! `DELETE /fapi/v1/order`, `PUT /fapi/v1/order`, `DELETE /fapi/v1/allOpenOrders`).

use super::{
    BasedOrders, CancelState, EndKind, Ending, EventResult, classify_reject, is_ambiguous_reply,
    is_fatal_auth_error,
};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, Timestamp, VenueOrderId};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use serde_json::Value;

/// Outcome of one REST order call (parsed JSON on HTTP 2xx, or structured error).
#[derive(Debug)]
pub(crate) enum RestCallResult {
    Ok(Value),
    ApiError {
        status: Option<u16>,
        code: i64,
        msg: String,
    },
    /// Transport / timeout error: outcome is unknown on Atlas.
    Transport(String),
}

impl BasedOrders {
    pub(crate) fn on_submit_reply(
        &mut self,
        internal_order_id: &InternalOrderId,
        result: RestCallResult,
        now_ns: Timestamp,
    ) -> EventResult {
        match result {
            RestCallResult::Ok(body) => {
                let Some(order) = self.orders.get_mut(internal_order_id) else {
                    return Ok(Vec::new());
                };
                order.placing = false;
                let oid = body["orderId"].as_u64();
                let venue_ms = body["updateTime"]
                    .as_u64()
                    .or_else(|| body["transactTime"].as_u64());
                let stamp = Stamp::from_ms(venue_ms, now_ns);
                if let Some(oid) = oid {
                    order.order_id = Some(oid);
                    self.by_oid.insert(oid, internal_order_id.clone());
                }
                let mut events = Vec::new();
                if !order.accepted && !order.terminal {
                    order.accepted = true;
                    let venue_order_id = oid
                        .map(|id| VenueOrderId::from(id.to_string()))
                        .unwrap_or_else(|| VenueOrderId::from(order.client_order_id.clone()));
                    events.push(stamp.event(OrderEvent::Accepted {
                        timestamp: stamp.timestamp(),
                        internal_order_id: internal_order_id.clone(),
                        venue_order_id,
                        transaction_hash: None,
                    }));
                }
                Ok(events)
            }
            RestCallResult::ApiError { status, code, msg } => {
                if is_fatal_auth_error(code) {
                    return Err(ExecutionError::new(format!(
                        "Based authentication/permission error on submit ({code}): {msg}"
                    )));
                }
                let Some(order) = self.orders.get_mut(internal_order_id) else {
                    return Ok(Vec::new());
                };
                if order.terminal || order.accepted {
                    order.placing = false;
                    return Ok(Vec::new());
                }
                if is_ambiguous_reply(status, code) {
                    self.needs_recovery = Some(format!(
                        "Based submit ambiguous reply for {internal_order_id} \
                         (status={status:?}, code={code}): {msg}; reconciling"
                    ));
                    return Ok(Vec::new());
                }
                order.placing = false;
                order.terminal = true;
                order.rejected = true;
                Ok(vec![VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now_ns,
                    internal_order_id: internal_order_id.clone(),
                    reason: classify_reject(code, &msg, false),
                    transaction_hash: None,
                })])
            }
            RestCallResult::Transport(err) => {
                if self
                    .orders
                    .get(internal_order_id)
                    .is_some_and(|o| !o.terminal && !o.accepted)
                {
                    self.needs_recovery = Some(format!(
                        "Based submit transport error for {internal_order_id}: {err}; reconciling"
                    ));
                }
                Ok(Vec::new())
            }
        }
    }

    pub(crate) fn on_cancel_reply(
        &mut self,
        internal_order_id: &InternalOrderId,
        result: RestCallResult,
        now_ns: Timestamp,
    ) -> EventResult {
        let cloid = {
            let Some(order) = self.orders.get(internal_order_id) else {
                return Ok(Vec::new());
            };
            if order.terminal {
                return Ok(Vec::new());
            }
            order.client_order_id.clone()
        };
        match result {
            RestCallResult::Ok(body) => {
                let venue_ms = body["updateTime"]
                    .as_u64()
                    .or_else(|| body["transactTime"].as_u64());
                let stamp = Stamp::from_ms(venue_ms, now_ns);
                let cum_filled = self.cum_filled_for(&cloid);
                let venue_filled = body["executedQty"]
                    .as_str()
                    .and_then(|s| self.units.qty_from_str(s).ok())
                    .unwrap_or(cum_filled);
                let order = self
                    .orders
                    .get_mut(internal_order_id)
                    .expect("checked above");
                if cum_filled >= venue_filled {
                    order.terminal = true;
                    order.ending = None;
                    return Ok(vec![stamp.event(OrderEvent::CancelAccepted {
                        timestamp: stamp.timestamp(),
                        internal_order_id: internal_order_id.clone(),
                        transaction_hash: None,
                    })]);
                }
                order.ending = Some(Ending {
                    kind: EndKind::Cancelled,
                    venue_filled,
                    at: stamp,
                });
                Ok(Vec::new())
            }
            RestCallResult::ApiError { status, code, msg } => {
                if is_fatal_auth_error(code) {
                    return Err(ExecutionError::new(format!(
                        "Based authentication/permission error on cancel ({code}): {msg}"
                    )));
                }
                if is_ambiguous_reply(status, code) {
                    self.needs_recovery = Some(format!(
                        "Based cancel ambiguous reply for {internal_order_id} \
                         (status={status:?}, code={code}): {msg}; reconciling"
                    ));
                    return Ok(Vec::new());
                }
                let order = self
                    .orders
                    .get_mut(internal_order_id)
                    .expect("checked above");
                if code == -2011 && order.cancel_early && order.placing {
                    order.cancel = CancelState::Deferred;
                    order.cancel_early = false;
                    return Ok(Vec::new());
                }
                order.cancel = CancelState::None;
                order.cancel_early = false;
                Ok(vec![VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: now_ns,
                    internal_order_id: internal_order_id.clone(),
                    reason: classify_reject(code, &msg, true),
                    transaction_hash: None,
                })])
            }
            RestCallResult::Transport(err) => {
                self.needs_recovery = Some(format!(
                    "Based cancel transport error for {internal_order_id}: {err}; reconciling"
                ));
                Ok(Vec::new())
            }
        }
    }

    pub(crate) fn on_modify_reply(
        &mut self,
        parent_id: &InternalOrderId,
        child_id: &InternalOrderId,
        result: RestCallResult,
        now_ns: Timestamp,
    ) -> EventResult {
        match result {
            RestCallResult::Ok(body) => {
                let oid = body["orderId"].as_u64();
                let venue_ms = body["updateTime"].as_u64();
                let orig_qty = body["origQty"]
                    .as_str()
                    .and_then(|q| self.units.qty_from_str(q).ok());
                let stamp = Stamp::from_ms(venue_ms, now_ns);
                Ok(self.transfer_modified_order(parent_id, child_id, oid, orig_qty, stamp))
            }
            RestCallResult::ApiError { status, code, msg } => {
                if is_fatal_auth_error(code) {
                    return Err(ExecutionError::new(format!(
                        "Based authentication/permission error on modify ({code}): {msg}"
                    )));
                }
                if self
                    .orders
                    .get(child_id)
                    .is_some_and(|c| c.accepted || c.terminal)
                {
                    return Ok(Vec::new());
                }
                if is_ambiguous_reply(status, code) {
                    self.needs_recovery = Some(format!(
                        "Based modify ambiguous reply for {parent_id}->{child_id} \
                         (status={status:?}, code={code}): {msg}; reconciling"
                    ));
                    return Ok(Vec::new());
                }
                let mut events = Vec::new();
                if let Some(parent) = self.orders.get_mut(parent_id) {
                    parent.pending_replace = None;
                }
                if let Some(child) = self.orders.get_mut(child_id) {
                    child.placing = false;
                    child.terminal = true;
                    child.rejected = true;
                }
                // Parent already left the book (-2011 / -2013): let the parent's
                // own fill/cancel close it; do not emit CancelRejected(parent).
                if code == -2011 || code == -2013 {
                    events.push(VenueEvent::local(OrderEvent::Rejected {
                        timestamp: now_ns,
                        internal_order_id: child_id.clone(),
                        reason: RejectReason::ReplacedOrderGone,
                        transaction_hash: None,
                    }));
                    return Ok(events);
                }
                // Atlas leaves the parent resting on modify refusal (including
                // `-5022` post-only would cross): roll back the parent's pending
                // cancel with `BatchRolledBack` and reject the child.
                if self
                    .orders
                    .get(parent_id)
                    .is_some_and(|parent| !parent.terminal)
                {
                    events.push(VenueEvent::local(OrderEvent::CancelRejected {
                        timestamp: now_ns,
                        internal_order_id: parent_id.clone(),
                        reason: RejectReason::BatchRolledBack,
                        transaction_hash: None,
                    }));
                }
                events.push(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now_ns,
                    internal_order_id: child_id.clone(),
                    reason: classify_reject(code, &msg, false),
                    transaction_hash: None,
                }));
                Ok(events)
            }
            RestCallResult::Transport(err) => {
                self.needs_recovery = Some(format!(
                    "Based modify transport error for {parent_id}->{child_id}: {err}; reconciling"
                ));
                Ok(Vec::new())
            }
        }
    }

    pub(crate) fn on_cancel_all_reply(
        &mut self,
        internal_order_ids: &[InternalOrderId],
        result: RestCallResult,
        now_ns: Timestamp,
    ) -> EventResult {
        match result {
            RestCallResult::Ok(_) => {
                // Individual `ORDER_TRADE_UPDATE` `CANCELED` events close each
                // order on the User Data Stream.
                Ok(Vec::new())
            }
            RestCallResult::ApiError { status, code, msg } => {
                if is_fatal_auth_error(code) {
                    return Err(ExecutionError::new(format!(
                        "Based authentication/permission error on cancel-all ({code}): {msg}"
                    )));
                }
                if code == -2011 {
                    return Ok(Vec::new());
                }
                if is_ambiguous_reply(status, code) {
                    self.needs_recovery = Some(format!(
                        "Based cancel-all ambiguous reply (status={status:?}, code={code}): {msg}; \
                         reconciling"
                    ));
                    return Ok(Vec::new());
                }
                let reason = classify_reject(code, &msg, true);
                let mut events = Vec::new();
                for id in internal_order_ids {
                    if let Some(order) = self.orders.get_mut(id)
                        && !order.terminal
                    {
                        order.cancel = CancelState::None;
                        events.push(VenueEvent::local(OrderEvent::CancelRejected {
                            timestamp: now_ns,
                            internal_order_id: id.clone(),
                            reason: reason.clone(),
                            transaction_hash: None,
                        }));
                    }
                }
                Ok(events)
            }
            RestCallResult::Transport(err) => {
                self.needs_recovery = Some(format!(
                    "Based cancel-all transport error: {err}; reconciling"
                ));
                Ok(Vec::new())
            }
        }
    }
}
