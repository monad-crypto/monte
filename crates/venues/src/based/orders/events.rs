//! Handling Based User Data Stream events (`ORDER_TRADE_UPDATE` on perpetuals,
//! `executionReport` on spot).

use super::{BasedOrders, CancelState, EndKind, Ending, EventResult, FillInput};
use crate::worker::Stamp;
use monte_core::{Timestamp, VenueOrderId};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use serde_json::Value;

struct StreamOrderUpdate<'a> {
    symbol: &'a str,
    client_order_id: &'a str,
    orig_client_order_id: Option<&'a str>,
    order_id: u64,
    exec_type: &'a str,
    order_status: &'a str,
    last_qty: &'a str,
    last_price: &'a str,
    cum_qty: &'a str,
    orig_qty: Option<&'a str>,
    commission: &'a str,
    commission_asset: Option<&'a str>,
    is_maker: bool,
    trade_id: i64,
    venue_ms: Option<u64>,
}

impl BasedOrders {
    /// Apply one Based User Data Stream JSON frame (`ORDER_TRADE_UPDATE` or
    /// `executionReport`).
    pub(crate) fn on_stream_event(&mut self, msg: &Value, now_ns: Timestamp) -> EventResult {
        match msg["e"].as_str() {
            Some("ORDER_TRADE_UPDATE") => {
                let o = &msg["o"];
                let update = StreamOrderUpdate {
                    symbol: o["s"].as_str().unwrap_or(""),
                    client_order_id: o["c"].as_str().unwrap_or(""),
                    orig_client_order_id: None,
                    order_id: o["i"].as_u64().unwrap_or(0),
                    exec_type: o["x"].as_str().unwrap_or(""),
                    order_status: o["X"].as_str().unwrap_or(""),
                    last_qty: o["l"].as_str().unwrap_or("0"),
                    last_price: o["L"].as_str().unwrap_or("0"),
                    cum_qty: o["z"].as_str().unwrap_or("0"),
                    orig_qty: o["q"].as_str(),
                    commission: o["n"].as_str().unwrap_or("0"),
                    commission_asset: o["N"].as_str(),
                    is_maker: o["m"].as_bool().unwrap_or(false),
                    trade_id: o["t"].as_i64().unwrap_or(-1),
                    venue_ms: o["T"].as_u64().or_else(|| msg["E"].as_u64()),
                };
                self.apply_stream_update(update, now_ns)
            }
            Some("executionReport") => {
                let update = StreamOrderUpdate {
                    symbol: msg["s"].as_str().unwrap_or(""),
                    client_order_id: msg["c"].as_str().unwrap_or(""),
                    orig_client_order_id: msg["C"].as_str().filter(|s| !s.is_empty()),
                    order_id: msg["i"].as_u64().unwrap_or(0),
                    exec_type: msg["x"].as_str().unwrap_or(""),
                    order_status: msg["X"].as_str().unwrap_or(""),
                    last_qty: msg["l"].as_str().unwrap_or("0"),
                    last_price: msg["L"].as_str().unwrap_or("0"),
                    cum_qty: msg["z"].as_str().unwrap_or("0"),
                    orig_qty: msg["q"].as_str(),
                    commission: msg["n"].as_str().unwrap_or("0"),
                    commission_asset: msg["N"].as_str(),
                    is_maker: msg["m"].as_bool().unwrap_or(false),
                    trade_id: msg["t"].as_i64().unwrap_or(-1),
                    venue_ms: msg["T"].as_u64().or_else(|| msg["E"].as_u64()),
                };
                self.apply_stream_update(update, now_ns)
            }
            _ => Ok(Vec::new()),
        }
    }

    fn apply_stream_update(
        &mut self,
        update: StreamOrderUpdate<'_>,
        now_ns: Timestamp,
    ) -> EventResult {
        // Liquidation or ADL on Atlas is always fatal.
        if update.exec_type == "CALCULATED"
            || update.client_order_id.starts_with("autoclose-")
            || update.client_order_id == "adl_autoclose"
        {
            return Err(ExecutionError::new(format!(
                "Based liquidation or ADL on {} (clientOrderId={}, execType={})",
                update.symbol, update.client_order_id, update.exec_type
            )));
        }

        // A fill on another symbol on this account is fatal.
        if update.symbol != self.symbol {
            if update.exec_type == "TRADE" {
                return Err(ExecutionError::new(format!(
                    "Based reported a fill on another symbol {} (expected {})",
                    update.symbol, self.symbol
                )));
            }
            return Ok(Vec::new());
        }

        let internal_order_id = self
            .by_cloid
            .get(update.client_order_id)
            .or_else(|| {
                update
                    .orig_client_order_id
                    .and_then(|orig| self.by_cloid.get(orig))
            })
            .or_else(|| {
                (update.order_id > 0)
                    .then(|| self.by_oid.get(&update.order_id))
                    .flatten()
            })
            .cloned();

        let Some(internal_order_id) = internal_order_id else {
            if update.exec_type == "TRADE" {
                return Err(ExecutionError::new(format!(
                    "Based reported a fill for an order this strategy did not place \
                     (symbol={}, orderId={}, clientOrderId={})",
                    update.symbol, update.order_id, update.client_order_id
                )));
            }
            return Ok(Vec::new());
        };

        let stamp = Stamp::from_ms(update.venue_ms, now_ns);
        let mut events = Vec::new();

        // The User Data Stream can show `AMENDMENT` (or a fill against the
        // modified quantity) before the REST `PUT /fapi/v1/order` reply returns.
        let internal_order_id = match self.in_flight_modify_child(&internal_order_id) {
            Some(child_id) if self.shows_modify_applied(&internal_order_id, &update) => {
                let oid = (update.order_id > 0).then_some(update.order_id);
                let orig_qty = update.orig_qty.and_then(|q| self.units.qty_from_str(q).ok());
                events.extend(self.transfer_modified_order(
                    &internal_order_id,
                    &child_id,
                    oid,
                    orig_qty,
                    stamp,
                ));
                child_id
            }
            _ => internal_order_id,
        };

        if update.order_id > 0 {
            self.by_oid
                .insert(update.order_id, internal_order_id.clone());
            if let Some(order) = self.orders.get_mut(&internal_order_id) {
                order.order_id = Some(update.order_id);
            }
        }

        match update.exec_type {
            "NEW" | "AMENDMENT" => {
                if let Some(order) = self.orders.get_mut(&internal_order_id) {
                    if order.rejected {
                        return Err(ExecutionError::new(format!(
                            "Based reported {} for rejected order {} \
                             (orderId={}, clientOrderId={})",
                            update.exec_type,
                            internal_order_id,
                            update.order_id,
                            update.client_order_id
                        )));
                    }
                    order.placing = false;
                    if !order.accepted && !order.terminal {
                        order.accepted = true;
                        let venue_order_id = if update.order_id > 0 {
                            VenueOrderId::from(update.order_id.to_string())
                        } else {
                            VenueOrderId::from(order.client_order_id.clone())
                        };
                        events.push(stamp.event(OrderEvent::Accepted {
                            timestamp: stamp.timestamp(),
                            internal_order_id: internal_order_id.clone(),
                            venue_order_id,
                            transaction_hash: None,
                        }));
                    }
                }
            }
            "TRADE" => {
                let trade_id = u64::try_from(update.trade_id).unwrap_or(0);
                let price: f64 = update
                    .last_price
                    .parse()
                    .map_err(|e| ExecutionError::new(format!("Based fill price: {e}")))?;
                let commission: f64 = update.commission.parse().unwrap_or(0.0);
                events.extend(self.apply_fill(FillInput {
                    internal_order_id: &internal_order_id,
                    order_id: update.order_id,
                    trade_id,
                    price,
                    qty_str: update.last_qty,
                    commission,
                    commission_asset: update.commission_asset,
                    is_maker: update.is_maker,
                    reported_filled: update.order_status == "FILLED",
                    stamp,
                })?);
            }
            "CANCELED" => {
                let cum_steps = self.units.qty_from_str(update.cum_qty).unwrap_or(0);
                let cloid = match self.orders.get(&internal_order_id) {
                    Some(order) => order.client_order_id.clone(),
                    None => return Ok(events),
                };
                let seen_cum = self.cum_filled_for(&cloid);
                let order = self
                    .orders
                    .get_mut(&internal_order_id)
                    .expect("checked above");
                if order.rejected && cum_steps > 0 {
                    return Err(ExecutionError::new(format!(
                        "Based reported CANCELED with filled qty {} for rejected order {}",
                        update.cum_qty, internal_order_id
                    )));
                }
                if order.terminal {
                    return Ok(events);
                }
                let kind = if order.cancel != CancelState::None || order.pending_replace.is_some() {
                    EndKind::Cancelled
                } else {
                    EndKind::Expired
                };
                if seen_cum >= cum_steps {
                    order.terminal = true;
                    order.ending = None;
                    let ev = match kind {
                        EndKind::Cancelled => OrderEvent::CancelAccepted {
                            timestamp: stamp.timestamp(),
                            internal_order_id: internal_order_id.clone(),
                            transaction_hash: None,
                        },
                        EndKind::Expired => OrderEvent::Expired {
                            timestamp: stamp.timestamp(),
                            internal_order_id: internal_order_id.clone(),
                            transaction_hash: None,
                        },
                    };
                    events.push(stamp.event(ev));
                } else {
                    order.ending = Some(Ending {
                        kind,
                        venue_filled: cum_steps,
                        at: stamp,
                    });
                }
            }
            "EXPIRED" | "EXPIRED_IN_MATCH" => {
                let cum_steps = self.units.qty_from_str(update.cum_qty).unwrap_or(0);
                let cloid = match self.orders.get(&internal_order_id) {
                    Some(order) => order.client_order_id.clone(),
                    None => return Ok(events),
                };
                let seen_cum = self.cum_filled_for(&cloid);
                let order = self
                    .orders
                    .get_mut(&internal_order_id)
                    .expect("checked above");
                if order.terminal {
                    return Ok(events);
                }
                if seen_cum >= cum_steps {
                    order.terminal = true;
                    order.ending = None;
                    events.push(stamp.event(OrderEvent::Expired {
                        timestamp: stamp.timestamp(),
                        internal_order_id: internal_order_id.clone(),
                        transaction_hash: None,
                    }));
                } else {
                    order.ending = Some(Ending {
                        kind: EndKind::Expired,
                        venue_filled: cum_steps,
                        at: stamp,
                    });
                }
            }
            "REJECTED" => {
                if let Some(order) = self.orders.get_mut(&internal_order_id)
                    && !order.terminal
                {
                    order.placing = false;
                    order.terminal = true;
                    order.rejected = true;
                    events.push(stamp.event(OrderEvent::Rejected {
                        timestamp: stamp.timestamp(),
                        internal_order_id: internal_order_id.clone(),
                        reason: RejectReason::VenueError("order rejected by Based".to_owned()),
                        transaction_hash: None,
                    }));
                }
            }
            _ => {}
        }
        Ok(events)
    }

    fn shows_modify_applied(
        &self,
        parent_id: &monte_core::InternalOrderId,
        update: &StreamOrderUpdate<'_>,
    ) -> bool {
        if update.exec_type == "AMENDMENT" {
            return true;
        }
        let Some(parent) = self.orders.get(parent_id) else {
            return false;
        };
        if let Some(orig_qty) = update.orig_qty.and_then(|q| self.units.qty_from_str(q).ok())
            && orig_qty != parent.quantity_steps
        {
            return true;
        }
        if update.exec_type == "TRADE" && update.order_status == "FILLED" {
            let cum = self.units.qty_from_str(update.cum_qty).unwrap_or(0);
            if cum != parent.quantity_steps {
                return true;
            }
        }
        false
    }
}
