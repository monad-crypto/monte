//! Reconnect settlement: applying REST trade history and order status reads to
//! reconcile any fills or cancellations missed while disconnected.

use super::{BinanceOrders, CancelState, EventResult, FillInput};
use crate::worker::{Stamp, VenueEvent};
use algo_mm_core::{InternalOrderId, Timestamp};
use algo_mm_execution::{ExecutionError, OrderEvent, RejectReason};

#[derive(Clone, Debug)]
pub(crate) struct RestTrade {
    pub(crate) trade_id: u64,
    pub(crate) order_id: u64,
    pub(crate) price: f64,
    pub(crate) qty_str: String,
    pub(crate) commission: f64,
    pub(crate) commission_asset: Option<String>,
    pub(crate) is_maker: bool,
    pub(crate) time_ms: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct RestOrderStatus {
    pub(crate) order_id: u64,
    pub(crate) status: String,
    pub(crate) update_time_ms: Option<u64>,
}

impl BinanceOrders {
    /// Apply trades fetched from `/api/v3/myTrades` or `/fapi/v1/userTrades`
    /// during reconnect recovery, deduplicating by trade ID.
    pub(crate) fn settle_trades(
        &mut self,
        trades: &[RestTrade],
        now_ns: Timestamp,
    ) -> EventResult {
        let mut events = Vec::new();
        for trade in trades {
            if self.seen_trades.contains(&trade.trade_id) {
                continue;
            }
            let Some(internal_order_id) = self.by_oid.get(&trade.order_id).cloned() else {
                // Only treat trades placed after this session started as
                // foreign if we have no order for them; caller filters by
                // `startTime` = session start.
                return Err(ExecutionError::new(format!(
                    "Binance recovery found a fill (tradeId={}, orderId={}) for an order this \
                     strategy did not place",
                    trade.trade_id, trade.order_id
                )));
            };
            let stamp = Stamp::from_ms(Some(trade.time_ms), now_ns);
            events.extend(self.apply_fill(FillInput {
                internal_order_id: &internal_order_id,
                order_id: trade.order_id,
                trade_id: trade.trade_id,
                price: trade.price,
                qty_str: &trade.qty_str,
                commission: trade.commission,
                commission_asset: trade.commission_asset.as_deref(),
                is_maker: trade.is_maker,
                reported_filled: false,
                stamp,
            })?);
        }
        Ok(events)
    }

    /// Record the exchange `orderId` learned from REST order query so
    /// [`Self::settle_trades`] can match fills to it.
    pub(crate) fn record_rest_order_id(
        &mut self,
        internal_order_id: &InternalOrderId,
        order_id: u64,
    ) {
        self.by_oid.insert(order_id, internal_order_id.clone());
        if let Some(order) = self.orders.get_mut(internal_order_id) {
            order.order_id = Some(order_id);
        }
    }

    /// Close one open order based on its REST status after cancel-all and trade
    /// settlement. `None` means Binance reported `-2013 Order does not exist`
    /// (never reached the matching engine).
    pub(crate) fn settle_order(
        &mut self,
        internal_order_id: &InternalOrderId,
        rest_status: Option<&RestOrderStatus>,
        now_ns: Timestamp,
    ) -> Vec<VenueEvent> {
        let Some(order) = self.orders.get_mut(internal_order_id) else {
            return Vec::new();
        };
        if order.terminal {
            return Vec::new();
        }
        let Some(info) = rest_status else {
            // Never reached Binance.
            order.terminal = true;
            return vec![VenueEvent::local(OrderEvent::Rejected {
                timestamp: now_ns,
                internal_order_id: internal_order_id.clone(),
                reason: RejectReason::NotSent("order not found after reconnect".to_owned()),
                transaction_hash: None,
            })];
        };
        let stamp = Stamp::from_ms(info.update_time_ms, now_ns);
        match info.status.as_str() {
            "FILLED" => {
                order.terminal = true;
                Vec::new()
            }
            "CANCELED" => {
                order.terminal = true;
                let event = if order.cancel != CancelState::None || order.pending_replace.is_some()
                {
                    OrderEvent::CancelAccepted {
                        timestamp: stamp.timestamp(),
                        internal_order_id: internal_order_id.clone(),
                        transaction_hash: None,
                    }
                } else {
                    OrderEvent::Expired {
                        timestamp: stamp.timestamp(),
                        internal_order_id: internal_order_id.clone(),
                        transaction_hash: None,
                    }
                };
                vec![stamp.event(event)]
            }
            "EXPIRED" | "EXPIRED_IN_MATCH" => {
                order.terminal = true;
                vec![stamp.event(OrderEvent::Expired {
                    timestamp: stamp.timestamp(),
                    internal_order_id: internal_order_id.clone(),
                    transaction_hash: None,
                })]
            }
            "REJECTED" => {
                order.terminal = true;
                vec![stamp.event(OrderEvent::Rejected {
                    timestamp: stamp.timestamp(),
                    internal_order_id: internal_order_id.clone(),
                    reason: RejectReason::VenueError("order rejected by Binance".to_owned()),
                    transaction_hash: None,
                })]
            }
            // Still open (NEW / PARTIALLY_FILLED) — caller will keep polling.
            _ => Vec::new(),
        }
    }
}
