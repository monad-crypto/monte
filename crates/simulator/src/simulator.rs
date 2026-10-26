mod level_queue;

use crate::{
    config::OrderBookExchangeSimulatorConfig,
    csv::write_csv,
    orders::{
        SimulatedCancelRequest, SimulatedExchangeOrder, SimulatedOrder, SimulatedReplaceRequest,
    },
    records::{SimulatedFillLogRecord, SimulatedOrderLogRecord},
    reject_reason::RejectReason,
    util::{
        QTY_EPSILON, ensure_instrument, limit_price_crosses_resting, opposite_side, side_rank,
        trade_price_crosses_order, validate_positive_finite,
    },
};
use algo_mm_core::{
    InstrumentId, InternalOrderId, OrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId,
};
use algo_mm_engine::{
    BookSnapshot, MarketDataPacket, MarketDataUpdate, MarketDataUpdatePayload, SourceExchange,
    TradeOrderUpdate,
};
use algo_mm_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, FillLiquidity, Gateway, GenericCancel,
    GenericOrder, GenericReplace, OrderEvent, ReplaceOrderRequest, SubmitOrderRequest,
};
use algo_mm_feed::{
    BookOrder, CrossingEvidence, FeedBookLevel, OrderBookUpdate, OrderKeyedBook, TradeUpdate,
    remove_orders_crossed_by,
};
pub(crate) use level_queue::LevelQueuePosition;
use level_queue::{LevelBook, QueueModel};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io,
    ops::Bound,
    path::Path,
};

#[derive(Clone, Debug)]
struct PendingSubmission {
    visible_timestamp: Timestamp,
    sequence: u64,
    order: GenericOrder,
    immediate_or_cancel: bool,
    post_only: bool,
}

#[derive(Clone, Debug)]
struct PendingCancel {
    visible_timestamp: Timestamp,
    sequence: u64,
    cancel: GenericCancel,
}

#[derive(Clone, Debug)]
struct PendingReplace {
    visible_timestamp: Timestamp,
    sequence: u64,
    replace: GenericReplace,
    post_only: bool,
}

#[derive(Clone, Debug)]
struct PendingOrderEvent {
    visible_timestamp: Timestamp,
    sequence: u64,
    event: OrderEvent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DueAction {
    Submission(usize),
    Cancel(usize),
    Replace(usize),
    OrderEvent(usize),
}

/// A level's side and price. The price is stored in `f64::total_cmp` order
/// (negative prices first, NaN last), so on each side the keys sort by price
/// for every price, and a price range is one range of keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct LevelKey {
    side: u8,
    price: u64,
}

impl LevelKey {
    const SIGN: u64 = 1 << 63;

    fn new(side: Side, price: f64) -> Self {
        let bits = price.to_bits();
        Self {
            side: side_rank(side),
            price: if bits & Self::SIGN == 0 {
                bits | Self::SIGN
            } else {
                !bits
            },
        }
    }

    fn side(self) -> Side {
        match self.side {
            0 => Side::Buy,
            _ => Side::Sell,
        }
    }

    fn price(self) -> f64 {
        f64::from_bits(if self.price & Self::SIGN == 0 {
            !self.price
        } else {
            self.price & !Self::SIGN
        })
    }

    /// The keys on `side` priced within `prices`. An unbounded end is the
    /// side's first or last key.
    fn range(side: Side, (low, high): (Bound<f64>, Bound<f64>)) -> (Bound<Self>, Bound<Self>) {
        let key = |price| Self::new(side, price);
        let first = Self {
            side: side_rank(side),
            price: 0,
        };
        let last = Self {
            side: side_rank(side),
            price: u64::MAX,
        };
        let bound = |price: Bound<f64>, end| match price {
            Bound::Unbounded => Bound::Included(end),
            price => price.map(key),
        };
        (bound(low, first), bound(high, last))
    }
}

#[derive(Clone, Debug, PartialEq)]
struct RealOrderState {
    key: LevelKey,
    remaining_size: f64,
    aggressed_size: f64,
    queue_sequence: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum QueueEntry {
    Real(OrderId),
    Simulated(InternalOrderId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CrossedRealLiquidity {
    MarketData,
    SimulatedOnly,
}

pub struct OrderBookExchangeSimulator {
    instrument: InstrumentId,
    config: OrderBookExchangeSimulatorConfig,
    queue_model: QueueModel,
    /// The venue's levels, on a level venue. Empty otherwise.
    level_book: LevelBook,
    /// Whether the venue is order-by-order, so updates remove the real orders
    /// they prove stale, as the strategy's feed does.
    removes_stale_orders: bool,
    next_request_sequence: u64,
    next_exchange_order_sequence: u64,
    next_fill_sequence: u64,
    pending_submissions: Vec<PendingSubmission>,
    pending_cancels: Vec<PendingCancel>,
    pending_replaces: Vec<PendingReplace>,
    pending_order_events: Vec<PendingOrderEvent>,
    live_orders: BTreeMap<InternalOrderId, SimulatedOrder>,
    real_queues: BTreeMap<LevelKey, VecDeque<OrderId>>,
    real_order_locations: BTreeMap<OrderId, LevelKey>,
    real_orders: BTreeMap<OrderId, RealOrderState>,
    real_order_aggressed_sizes: BTreeMap<OrderId, f64>,
    simulated_only_real_orders: BTreeSet<OrderId>,
    events: VecDeque<OrderEvent>,
    retain_logs: bool,
    submitted_order_count: usize,
    fill_count: usize,
    order_log: Vec<SimulatedOrderLogRecord>,
    fill_log: Vec<SimulatedFillLogRecord>,
}

impl OrderBookExchangeSimulator {
    pub fn new(
        instrument: impl Into<InstrumentId>,
        config: OrderBookExchangeSimulatorConfig,
    ) -> Self {
        config.assert_valid();
        let instrument = instrument.into();
        Self {
            removes_stale_orders: SourceExchange::from_instrument(&instrument).is_order_by_order(),
            queue_model: QueueModel::for_instrument(&instrument)
                .unwrap_or(QueueModel::OrderByOrder),
            level_book: LevelBook::default(),
            instrument,
            config,
            next_request_sequence: 1,
            next_exchange_order_sequence: 1,
            next_fill_sequence: 1,
            pending_submissions: Vec::new(),
            pending_cancels: Vec::new(),
            pending_replaces: Vec::new(),
            pending_order_events: Vec::new(),
            live_orders: BTreeMap::new(),
            real_queues: BTreeMap::new(),
            real_order_locations: BTreeMap::new(),
            real_orders: BTreeMap::new(),
            real_order_aggressed_sizes: BTreeMap::new(),
            simulated_only_real_orders: BTreeSet::new(),
            events: VecDeque::new(),
            retain_logs: true,
            submitted_order_count: 0,
            fill_count: 0,
            order_log: Vec::new(),
            fill_log: Vec::new(),
        }
    }

    /// Whether the simulator can place an order of ours in this
    /// instrument's queues: an order-by-order venue, or an enabled level
    /// venue (see `QueueModel::for_instrument`). Anywhere else an order would
    /// join an empty queue and fill on every trade at its price.
    pub fn simulates(instrument: &InstrumentId) -> bool {
        QueueModel::for_instrument(instrument).is_some()
    }

    pub fn instrument(&self) -> &InstrumentId {
        &self.instrument
    }

    pub fn config(&self) -> OrderBookExchangeSimulatorConfig {
        self.config
    }

    pub fn live_order(&self, local_order_id: &InternalOrderId) -> Option<&SimulatedOrder> {
        self.live_orders.get(local_order_id)
    }

    pub fn real_queue(&self, side: Side, price: f64) -> Vec<OrderId> {
        self.real_queues
            .get(&LevelKey::new(side, price))
            .map(|queue| queue.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub fn order_log(&self) -> &[SimulatedOrderLogRecord] {
        &self.order_log
    }

    pub fn fill_log(&self) -> &[SimulatedFillLogRecord] {
        &self.fill_log
    }

    pub fn set_log_retention(&mut self, retain_logs: bool) {
        self.retain_logs = retain_logs;
        if !retain_logs {
            self.order_log.clear();
            self.fill_log.clear();
        }
    }

    pub fn submitted_order_count(&self) -> usize {
        self.submitted_order_count
    }

    pub fn fill_count(&self) -> usize {
        self.fill_count
    }

    pub fn write_order_log_csv(&self, path: impl AsRef<Path>) -> io::Result<()> {
        write_csv(
            path.as_ref(),
            &[
                "timestamp",
                "event",
                "local_order_id",
                "exchange_order_id",
                "side",
                "price",
                "size",
                "remaining_size",
                "visible_timestamp",
                "attached_behind_order_id",
                "reason",
            ],
            self.order_log
                .iter()
                .map(SimulatedOrderLogRecord::to_csv_row),
        )
    }

    pub fn write_fill_log_csv(&self, path: impl AsRef<Path>) -> io::Result<()> {
        write_csv(
            path.as_ref(),
            &[
                "timestamp",
                "fill_id",
                "local_order_id",
                "side",
                "price",
                "quantity",
                "fee_quote",
                "remaining_size",
                "fully_filled",
            ],
            self.fill_log.iter().map(SimulatedFillLogRecord::to_csv_row),
        )
    }

    pub fn write_csv_logs(
        &self,
        order_log_path: impl AsRef<Path>,
        fill_log_path: impl AsRef<Path>,
    ) -> io::Result<()> {
        self.write_order_log_csv(order_log_path)?;
        self.write_fill_log_csv(fill_log_path)?;
        Ok(())
    }

    pub fn submit_generic(
        &mut self,
        timestamp: Timestamp,
        order: GenericOrder,
    ) -> Result<SimulatedExchangeOrder, ExecutionError> {
        self.submit_with_mode(timestamp, order, false, false)
    }

    fn submit_ioc_generic(
        &mut self,
        timestamp: Timestamp,
        order: GenericOrder,
    ) -> Result<SimulatedExchangeOrder, ExecutionError> {
        self.submit_with_mode(timestamp, order, true, false)
    }

    fn submit_with_mode(
        &mut self,
        timestamp: Timestamp,
        order: GenericOrder,
        immediate_or_cancel: bool,
        post_only: bool,
    ) -> Result<SimulatedExchangeOrder, ExecutionError> {
        validate_positive_finite("price", order.price)?;
        validate_positive_finite("size", order.size)?;
        let visible_timestamp = timestamp.saturating_add(self.config.submit_latency_ns());
        let exchange_order = SimulatedExchangeOrder {
            timestamp,
            visible_timestamp,
            local_order_id: order.local_order_id.clone(),
            side: order.side,
            price: order.price,
            size: order.size,
        };
        self.submitted_order_count += 1;
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::submit_requested(
                    timestamp,
                    visible_timestamp,
                    &order,
                ));
        }
        let sequence = self.next_sequence();
        self.pending_submissions.push(PendingSubmission {
            visible_timestamp,
            sequence,
            order,
            immediate_or_cancel,
            post_only,
        });
        Ok(exchange_order)
    }

    pub fn cancel_generic(
        &mut self,
        timestamp: Timestamp,
        cancel: GenericCancel,
    ) -> Result<SimulatedCancelRequest, ExecutionError> {
        let visible_timestamp = timestamp.saturating_add(self.config.cancel_latency_ns());
        let request = SimulatedCancelRequest {
            timestamp,
            visible_timestamp,
            local_order_id: cancel.local_order_id.clone(),
            exchange_order_id: cancel.exchange_order_id.clone(),
        };
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::cancel_requested(
                    timestamp,
                    visible_timestamp,
                    &cancel,
                ));
        }
        if self.can_cancel(&cancel.local_order_id) {
            let sequence = self.next_sequence();
            self.pending_cancels.push(PendingCancel {
                visible_timestamp,
                sequence,
                cancel,
            });
        } else {
            let reject_reason = RejectReason::UnknownSimulatedOrder;
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::cancel_rejected(
                        timestamp,
                        cancel.local_order_id.clone(),
                        cancel.exchange_order_id.clone(),
                        reject_reason,
                    ));
            }
            self.events.push_back(OrderEvent::CancelRejected {
                timestamp,
                internal_order_id: cancel.local_order_id,
                reason: reject_reason.id().to_owned(),
                transaction_hash: None,
            });
        }
        Ok(request)
    }

    /// Replace the parent with a new order at the modify latency. The venue
    /// does both or neither: if the parent is gone by then, the new order is
    /// rejected, and a post-only order that would cross leaves the parent.
    pub fn replace_generic(
        &mut self,
        timestamp: Timestamp,
        replace: GenericReplace,
        post_only: bool,
    ) -> Result<SimulatedReplaceRequest, ExecutionError> {
        validate_positive_finite("price", replace.order.price)?;
        validate_positive_finite("size", replace.order.size)?;
        // A replace submits a new order, so it counts like any other submit.
        self.submitted_order_count += 1;
        let visible_timestamp = timestamp.saturating_add(self.config.modify_latency_ns());
        let request = SimulatedReplaceRequest {
            timestamp,
            visible_timestamp,
            parent_local_order_id: replace.parent.local_order_id.clone(),
            parent_exchange_order_id: replace.parent.exchange_order_id.clone(),
            local_order_id: replace.order.local_order_id.clone(),
            side: replace.order.side,
            price: replace.order.price,
            size: replace.order.size,
        };
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::replace_requested(
                    timestamp,
                    visible_timestamp,
                    &replace,
                ));
        }
        if self
            .live_orders
            .contains_key(&replace.parent.local_order_id)
        {
            let sequence = self.next_sequence();
            self.pending_replaces.push(PendingReplace {
                visible_timestamp,
                sequence,
                replace,
                post_only,
            });
        } else {
            self.reject_replace_with_gone_parent(timestamp, &replace);
        }
        Ok(request)
    }

    pub fn poll_events(&mut self) -> Vec<OrderEvent> {
        self.events.drain(..).collect()
    }

    pub fn poll_events_until(&mut self, timestamp: Timestamp) -> Vec<OrderEvent> {
        let mut due = Vec::new();
        let mut pending = VecDeque::new();
        while let Some(event) = self.events.pop_front() {
            if event.timestamp() <= timestamp {
                due.push(event);
            } else {
                pending.push_back(event);
            }
        }
        self.events = pending;
        due.sort_by_key(OrderEvent::timestamp);
        due
    }

    pub fn advance_to(&mut self, timestamp: Timestamp) {
        loop {
            let submit = self.next_due_submission(timestamp);
            let cancel = self.next_due_cancel(timestamp);
            let replace = self.next_due_replace(timestamp);
            let event = self.next_due_order_event(timestamp);
            let due = [
                submit.map(|(index, key)| (DueAction::Submission(index), key)),
                cancel.map(|(index, key)| (DueAction::Cancel(index), key)),
                replace.map(|(index, key)| (DueAction::Replace(index), key)),
                event.map(|(index, key)| (DueAction::OrderEvent(index), key)),
            ]
            .into_iter()
            .flatten()
            .min_by_key(|(_, key)| *key);

            match due {
                Some((DueAction::Submission(submit_index), _)) => {
                    let pending = self.pending_submissions.remove(submit_index);
                    self.activate_submission(pending);
                }
                Some((DueAction::Cancel(cancel_index), _)) => {
                    let pending = self.pending_cancels.remove(cancel_index);
                    self.activate_cancel(pending);
                }
                Some((DueAction::Replace(replace_index), _)) => {
                    let pending = self.pending_replaces.remove(replace_index);
                    self.activate_replace(pending);
                }
                Some((DueAction::OrderEvent(event_index), _)) => {
                    let pending = self.pending_order_events.remove(event_index);
                    self.events.push_back(pending.event);
                }
                None => break,
            }
        }
    }

    pub fn on_market_data_packet(&mut self, packet: &MarketDataPacket) {
        for update in packet.updates() {
            self.on_market_data_update(update);
        }
    }

    pub fn on_market_data_update(&mut self, update: &MarketDataUpdate) {
        self.advance_to(update.timestamp());
        if update.instrument() != &self.instrument {
            return;
        }
        if let Some(snapshot) = update.as_book_snapshot() {
            self.on_book_snapshot(snapshot);
            return;
        }
        if !self.on_trade_order_update(update) {
            if let Some(trade) = update.as_trade_update() {
                self.on_trade_update(update.instrument(), trade);
            }
            if let Some(order_update) = update.as_order_book_update() {
                self.on_order_book_update(update.instrument(), order_update);
            }
        }
        // The rule the strategy's feed applies (`Feed::remove_stale_orders`).
        // Without it a stale order the feed no longer shows would keep
        // rejecting post-only orders that cross it and absorb fills ahead of
        // ours.
        if self.removes_stale_orders {
            for evidence in update.crossing_evidence().into_iter().flatten() {
                remove_orders_crossed_by(self, evidence);
            }
        }
    }

    pub fn on_book_snapshot(&mut self, snapshot: &BookSnapshot) {
        if snapshot.instrument != self.instrument {
            return;
        }
        self.advance_to(snapshot.timestamp);
        if self.queue_model == QueueModel::Levels {
            self.apply_level_image(snapshot);
            return;
        }
        self.real_queues.clear();
        self.real_order_locations.clear();
        self.real_orders.clear();
        self.simulated_only_real_orders.clear();
        self.insert_snapshot_levels(Side::Buy, &snapshot.bids);
        self.insert_snapshot_levels(Side::Sell, &snapshot.asks);
        self.refresh_front_attachments();
    }

    pub fn on_order_book_update(&mut self, instrument: &InstrumentId, update: &OrderBookUpdate) {
        if instrument != &self.instrument {
            return;
        }
        self.advance_to(update.book_update.timestamp);
        self.apply_real_order_update(update);
    }

    pub fn on_trade_update(&mut self, instrument: &InstrumentId, update: &TradeUpdate) {
        if instrument != &self.instrument {
            return;
        }
        self.advance_to(update.timestamp);
        let resting_side = opposite_side(update.side);
        if self.queue_model == QueueModel::Levels {
            self.fill_level_trade(update.timestamp, resting_side, update.price, update.size);
            return;
        }
        self.fill_trade_through_orders(update.timestamp, resting_side, update.price);
        self.fill_front_orders(update.timestamp, resting_side, update.price, update.size);
    }

    fn on_trade_order_update(&mut self, update: &MarketDataUpdate) -> bool {
        match &update.payload {
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)) => {
                self.on_order_trade_update(
                    &update.order_book_update,
                    &update.trade_update,
                    Some(&update.order_book_update.order_id),
                );
                true
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(update)) => {
                self.on_order_trade_update(
                    &update.order_book_update,
                    &update.trade_update,
                    Some(&update.order_book_update.order_id),
                );
                true
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Perpl(update)) => {
                self.on_order_trade_update(
                    &update.order_book_update,
                    &update.trade_update,
                    Some(&update.order_book_update.order_id),
                );
                true
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(update)) => {
                self.on_order_trade_update(
                    &update.order_book_update,
                    &update.trade_update,
                    Some(&update.order_book_update.order_id),
                );
                true
            }
            _ => false,
        }
    }

    fn on_order_trade_update(
        &mut self,
        order_update: &OrderBookUpdate,
        trade_update: &TradeUpdate,
        traded_order_id: Option<&OrderId>,
    ) {
        self.advance_to(trade_update.timestamp);
        let resting_side = opposite_side(trade_update.side);
        self.fill_trade_through_orders(trade_update.timestamp, resting_side, trade_update.price);
        self.fill_queue_at_trade_price(
            trade_update.timestamp,
            resting_side,
            trade_update.price,
            trade_update.size,
            traded_order_id,
        );
        self.apply_trade_order_source_update(order_update);
    }

    fn insert_snapshot_levels(&mut self, side: Side, levels: &[FeedBookLevel]) {
        for level in levels {
            let key = LevelKey::new(side, level.price);
            for order in &level.orders {
                self.insert_snapshot_order(key, order);
            }
        }
    }

    fn insert_snapshot_order(&mut self, key: LevelKey, order: &BookOrder) {
        let Some(order_id) = &order.order_id else {
            return;
        };
        let aggressed_size = self
            .real_order_aggressed_sizes
            .get(order_id)
            .copied()
            .unwrap_or(0.0);
        let remaining_size = (order.quantity - aggressed_size).max(0.0);
        if remaining_size <= QTY_EPSILON {
            return;
        }
        self.real_queues
            .entry(key)
            .or_default()
            .push_back(order_id.clone());
        self.real_order_locations.insert(order_id.clone(), key);
        self.real_orders.insert(
            order_id.clone(),
            RealOrderState {
                key,
                remaining_size,
                aggressed_size,
                queue_sequence: order.queue_sequence,
            },
        );
    }

    fn apply_real_order_update(&mut self, update: &OrderBookUpdate) {
        let order_id = update.order_id.clone();
        if let (Some(previous_side), Some(previous_price)) =
            (update.previous_order_side, update.previous_order_price)
        {
            self.remove_real_order_from_key(
                &order_id,
                LevelKey::new(previous_side, previous_price),
            );
        }

        let key = LevelKey::new(update.book_update.side, update.book_update.price);
        let aggressed_size = self
            .real_order_aggressed_sizes
            .get(&order_id)
            .copied()
            .or_else(|| {
                self.real_orders
                    .get(&order_id)
                    .map(|order| order.aggressed_size)
            })
            .unwrap_or(0.0);
        let remaining_size = (update.order_qty_after - aggressed_size).max(0.0);
        if remaining_size <= QTY_EPSILON {
            self.remove_real_order(&order_id, key);
            return;
        }

        self.simulated_only_real_orders.remove(&order_id);
        if let Some(current_key) = self.real_order_locations.get(&order_id).copied() {
            let loses_priority = update.queue_sequence.is_some_and(|next| {
                self.real_orders
                    .get(&order_id)
                    .and_then(|o| o.queue_sequence)
                    .is_some_and(|previous| previous != next)
            });
            if current_key != key || loses_priority {
                self.remove_real_order_from_key(&order_id, current_key);
            }
        }
        self.insert_real_order_id_if_missing(key, order_id.clone());
        self.real_order_locations.insert(order_id, key);
        let order_id = update.order_id.clone();
        self.real_orders.insert(
            order_id,
            RealOrderState {
                key,
                remaining_size,
                aggressed_size,
                queue_sequence: update.queue_sequence,
            },
        );
    }

    fn apply_trade_order_source_update(&mut self, update: &OrderBookUpdate) {
        let key = LevelKey::new(update.book_update.side, update.book_update.price);
        let order_id = update.order_id.clone();
        let sim_order_is_removed = self
            .real_orders
            .get(&order_id)
            .map(|order| order.remaining_size <= QTY_EPSILON)
            .unwrap_or(true);
        if sim_order_is_removed {
            self.remove_real_order(&order_id, key);
        } else if update.order_qty_after <= QTY_EPSILON {
            self.simulated_only_real_orders.insert(order_id);
        } else {
            self.simulated_only_real_orders.remove(&order_id);
        }
    }

    fn remove_real_order(&mut self, order_id: &OrderId, fallback_key: LevelKey) {
        let key = self
            .real_order_locations
            .remove(order_id)
            .unwrap_or(fallback_key);
        self.remove_real_order_from_key(order_id, key);
    }

    fn remove_real_order_from_key(&mut self, order_id: &OrderId, key: LevelKey) {
        let Some(previous_ahead_order_id) = self.remove_from_queue(order_id, key) else {
            return;
        };
        self.real_order_locations.remove(order_id);
        self.real_orders.remove(order_id);
        self.simulated_only_real_orders.remove(order_id);
        self.reanchor_simulated_orders(order_id, key, previous_ahead_order_id);
    }

    fn remove_from_queue(&mut self, order_id: &OrderId, key: LevelKey) -> Option<Option<OrderId>> {
        let queue = self.real_queues.get_mut(&key)?;
        let index = queue.iter().position(|queued_id| queued_id == order_id)?;
        let previous_ahead_order_id = (index > 0).then(|| queue[index - 1].clone());
        queue.remove(index);
        if queue.is_empty() {
            self.real_queues.remove(&key);
        }
        Some(previous_ahead_order_id)
    }

    fn reanchor_simulated_orders(
        &mut self,
        removed_order_id: &OrderId,
        key: LevelKey,
        previous_ahead_order_id: Option<OrderId>,
    ) {
        for order in self.live_orders.values_mut() {
            if LevelKey::new(order.side, order.price) == key
                && order.attached_behind_order_id.as_ref() == Some(removed_order_id)
            {
                order.attached_behind_order_id = previous_ahead_order_id.clone();
            }
        }
    }

    fn refresh_front_attachments(&mut self) {
        let attachments = self
            .live_orders
            .iter()
            .map(|(local_order_id, order)| {
                let key = LevelKey::new(order.side, order.price);
                let attachment = self
                    .real_queues
                    .get(&key)
                    .and_then(|queue| queue.back().cloned());
                (local_order_id.clone(), attachment)
            })
            .collect::<Vec<_>>();
        for (local_order_id, attachment) in attachments {
            if let Some(order) = self.live_orders.get_mut(&local_order_id) {
                order.attached_behind_order_id = attachment;
            }
        }
    }

    fn insert_real_order_id_if_missing(&mut self, key: LevelKey, order_id: OrderId) {
        let queue = self.real_queues.entry(key).or_default();
        if !queue.iter().any(|queued_id| queued_id == &order_id) {
            queue.push_back(order_id);
        }
    }

    fn fill_trade_through_orders(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        trade_price: f64,
    ) {
        let mut candidates = self
            .live_orders
            .iter()
            .filter_map(|(local_order_id, order)| {
                (order.side == resting_side
                    && trade_price_crosses_order(order.side, trade_price, order.price))
                .then_some((order.sequence, local_order_id.clone(), order.price))
            })
            .collect::<Vec<_>>();
        candidates.sort_by_key(|(sequence, _, _)| *sequence);
        for (_, local_order_id, order_price) in candidates {
            let remaining_size = self
                .live_orders
                .get(&local_order_id)
                .map(|order| order.remaining_size)
                .unwrap_or(0.0);
            self.fill_simulated_order(
                timestamp,
                &local_order_id,
                order_price,
                remaining_size,
                FillLiquidity::Passive,
            );
        }
    }

    fn fill_front_orders(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
    ) {
        if quantity <= QTY_EPSILON {
            return;
        }
        let mut remaining_trade_size = quantity;
        let mut candidates = self
            .live_orders
            .iter()
            .filter_map(|(local_order_id, order)| {
                (order.side == resting_side
                    && order.price.to_bits() == price.to_bits()
                    && order.attached_behind_order_id.is_none())
                .then_some((order.sequence, local_order_id.clone()))
            })
            .collect::<Vec<_>>();
        candidates.sort_by_key(|(sequence, _)| *sequence);

        for (_, local_order_id) in candidates {
            if remaining_trade_size <= QTY_EPSILON {
                break;
            }
            let fill_quantity = self.fill_simulated_order(
                timestamp,
                &local_order_id,
                price,
                remaining_trade_size,
                FillLiquidity::Passive,
            );
            remaining_trade_size -= fill_quantity;
        }
    }

    fn fill_queue_at_trade_price(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
        target_order_id: Option<&OrderId>,
    ) {
        if quantity <= QTY_EPSILON {
            return;
        }
        let key = LevelKey::new(resting_side, price);
        let entries = self.level_queue_entries(key);
        let mut remaining_trade_size = quantity;
        for entry in entries {
            if remaining_trade_size <= QTY_EPSILON {
                break;
            }
            match entry {
                QueueEntry::Simulated(local_order_id) => {
                    let fill_quantity = self.fill_simulated_order(
                        timestamp,
                        &local_order_id,
                        price,
                        remaining_trade_size,
                        FillLiquidity::Passive,
                    );
                    remaining_trade_size -= fill_quantity;
                }
                QueueEntry::Real(order_id) => {
                    if target_order_id.is_none()
                        || target_order_id.is_some_and(|target| target == &order_id)
                    {
                        self.reduce_real_order(&order_id, remaining_trade_size);
                        break;
                    }
                    let consumed = self.reduce_real_order(&order_id, remaining_trade_size);
                    remaining_trade_size -= consumed;
                }
            }
        }
    }

    fn fill_simulated_order(
        &mut self,
        timestamp: Timestamp,
        local_order_id: &InternalOrderId,
        price: f64,
        quantity: f64,
        liquidity: FillLiquidity,
    ) -> f64 {
        if quantity <= QTY_EPSILON {
            return 0.0;
        }
        let Some((fill_quantity, side, remaining_size, fully_filled, accepted_timestamp)) = ({
            let Some(order) = self.live_orders.get_mut(local_order_id) else {
                return 0.0;
            };
            let fill_quantity = order.remaining_size.min(quantity);
            if fill_quantity <= QTY_EPSILON {
                return 0.0;
            }
            order.remaining_size = (order.remaining_size - fill_quantity).max(0.0);
            let fully_filled = order.remaining_size <= QTY_EPSILON;
            if fully_filled {
                order.remaining_size = 0.0;
            }
            Some((
                fill_quantity,
                order.side,
                order.remaining_size,
                fully_filled,
                order.accepted_timestamp,
            ))
        }) else {
            return 0.0;
        };
        let fill_id = self.next_fill_id();
        self.fill_count += 1;
        if self.retain_logs {
            self.order_log.push(SimulatedOrderLogRecord::filled(
                timestamp,
                local_order_id.clone(),
                side,
                price,
                fill_quantity,
                remaining_size,
            ));
            self.fill_log.push(SimulatedFillLogRecord {
                timestamp,
                fill_id: fill_id.clone(),
                local_order_id: local_order_id.clone(),
                side,
                price,
                quantity: fill_quantity,
                fee_quote: 0.0,
                remaining_size,
                fully_filled,
            });
        }
        let visible_timestamp = self
            .config
            .fill_visible_timestamp(timestamp)
            .max(accepted_timestamp);
        let fill_event = OrderEvent::Filled {
            timestamp: visible_timestamp,
            internal_order_id: local_order_id.clone(),
            fill_id,
            liquidity,
            side,
            price,
            quantity: fill_quantity,
            fee_quote: 0.0,
            transaction_hash: None,
        };
        if visible_timestamp <= timestamp {
            self.events.push_back(fill_event);
        } else {
            let sequence = self.next_sequence();
            self.pending_order_events.push(PendingOrderEvent {
                visible_timestamp,
                sequence,
                event: fill_event,
            });
        }
        if fully_filled {
            self.live_orders.remove(local_order_id);
            self.remove_pending_cancels_for(local_order_id);
        }
        fill_quantity
    }

    fn reduce_real_order(&mut self, order_id: &OrderId, quantity: f64) -> f64 {
        if quantity <= QTY_EPSILON {
            return 0.0;
        }
        let Some((key, consumed, remove)) = ({
            let Some(order) = self.real_orders.get_mut(order_id) else {
                return 0.0;
            };
            let consumed = order.remaining_size.min(quantity);
            order.remaining_size = (order.remaining_size - consumed).max(0.0);
            let remove = order.remaining_size <= QTY_EPSILON;
            if remove {
                order.remaining_size = 0.0;
            }
            Some((order.key, consumed, remove))
        }) else {
            return 0.0;
        };
        if remove {
            self.remove_real_order(order_id, key);
        }
        consumed
    }

    fn aggress_real_order(&mut self, order_id: &OrderId, quantity: f64) -> f64 {
        if quantity <= QTY_EPSILON {
            return 0.0;
        }
        let Some((key, consumed, total_aggressed_size, remove)) = ({
            let Some(order) = self.real_orders.get_mut(order_id) else {
                return 0.0;
            };
            let consumed = order.remaining_size.min(quantity);
            order.remaining_size = (order.remaining_size - consumed).max(0.0);
            order.aggressed_size += consumed;
            let total_aggressed_size = order.aggressed_size;
            let remove = order.remaining_size <= QTY_EPSILON;
            if remove {
                order.remaining_size = 0.0;
            }
            Some((order.key, consumed, total_aggressed_size, remove))
        }) else {
            return 0.0;
        };
        self.real_order_aggressed_sizes
            .insert(order_id.clone(), total_aggressed_size);
        if remove {
            self.remove_real_order(order_id, key);
        }
        consumed
    }

    fn level_queue_entries(&self, key: LevelKey) -> Vec<QueueEntry> {
        let mut entries = Vec::new();
        entries.extend(
            self.simulated_orders_after(key, None)
                .into_iter()
                .map(QueueEntry::Simulated),
        );
        if let Some(queue) = self.real_queues.get(&key) {
            for order_id in queue {
                entries.push(QueueEntry::Real(order_id.clone()));
                entries.extend(
                    self.simulated_orders_after(key, Some(order_id))
                        .into_iter()
                        .map(QueueEntry::Simulated),
                );
            }
        }
        entries
    }

    fn simulated_orders_after(
        &self,
        key: LevelKey,
        attached_behind_order_id: Option<&OrderId>,
    ) -> Vec<InternalOrderId> {
        let mut orders = self
            .live_orders
            .iter()
            .filter_map(|(local_order_id, order)| {
                let order_key = LevelKey::new(order.side, order.price);
                (order_key == key
                    && order.attached_behind_order_id.as_ref() == attached_behind_order_id)
                    .then_some((order.sequence, local_order_id.clone()))
            })
            .collect::<Vec<_>>();
        orders.sort_by_key(|(sequence, _)| *sequence);
        orders
            .into_iter()
            .map(|(_, local_order_id)| local_order_id)
            .collect()
    }

    fn activate_submission(&mut self, pending: PendingSubmission) {
        if self.live_orders.contains_key(&pending.order.local_order_id) {
            let reject_reason = RejectReason::DuplicateSimulatedOrder;
            if self.retain_logs {
                self.order_log.push(SimulatedOrderLogRecord::rejected(
                    pending.visible_timestamp,
                    &pending.order,
                    reject_reason,
                ));
            }
            self.events.push_back(OrderEvent::Rejected {
                timestamp: pending.visible_timestamp,
                internal_order_id: pending.order.local_order_id,
                reason: reject_reason.id().to_owned(),
                transaction_hash: None,
            });
            return;
        }
        if pending.post_only
            && let Some(crossed_liquidity) =
                self.crossed_liquidity(pending.order.side, pending.order.price)
        {
            let reject_reason = post_only_reject_reason(crossed_liquidity);
            let local_order_id = pending.order.local_order_id.clone();
            if self.retain_logs {
                self.order_log.push(SimulatedOrderLogRecord::rejected(
                    pending.visible_timestamp,
                    &pending.order,
                    reject_reason,
                ));
            }
            self.events.push_back(OrderEvent::Rejected {
                timestamp: pending.visible_timestamp,
                internal_order_id: local_order_id.clone(),
                reason: reject_reason.id().to_owned(),
                transaction_hash: None,
            });
            self.remove_pending_cancels_for(&local_order_id);
            return;
        }
        let exchange_order_id = self.next_exchange_order_id();
        let (attached_behind_order_id, level_queue) =
            self.queue_back(LevelKey::new(pending.order.side, pending.order.price));
        let order = SimulatedOrder {
            local_order_id: pending.order.local_order_id.clone(),
            exchange_order_id: exchange_order_id.clone(),
            side: pending.order.side,
            price: pending.order.price,
            size: pending.order.size,
            remaining_size: pending.order.size,
            attached_behind_order_id,
            level_queue,
            accepted_timestamp: pending.visible_timestamp,
            sequence: self.next_exchange_order_sequence - 1,
        };
        if self.retain_logs {
            self.order_log.push(SimulatedOrderLogRecord::accepted(
                pending.visible_timestamp,
                &order,
            ));
        }
        let local_order_id = pending.order.local_order_id.clone();
        self.live_orders
            .insert(pending.order.local_order_id.clone(), order);
        self.events.push_back(OrderEvent::Accepted {
            timestamp: pending.visible_timestamp,
            internal_order_id: pending.order.local_order_id.clone(),
            venue_order_id: exchange_order_id,
            transaction_hash: None,
        });
        self.match_crossing_order(pending.visible_timestamp, &local_order_id);
        if pending.immediate_or_cancel {
            self.expire_ioc_remainder(pending.visible_timestamp, &local_order_id);
        }
    }

    fn match_crossing_order(&mut self, timestamp: Timestamp, local_order_id: &InternalOrderId) {
        loop {
            let Some((side, limit_price, remaining_size)) = self
                .live_orders
                .get(local_order_id)
                .map(|order| (order.side, order.price, order.remaining_size))
            else {
                break;
            };
            if remaining_size <= QTY_EPSILON {
                break;
            }
            let fill = match self.queue_model {
                QueueModel::OrderByOrder => self.next_crossed_real_order(side, limit_price).map(
                    |(real_order_id, resting_price)| {
                        (
                            self.aggress_real_order(&real_order_id, remaining_size),
                            resting_price,
                        )
                    },
                ),
                QueueModel::Levels => {
                    self.level_book
                        .next_crossed_level(side, limit_price)
                        .map(|(key, available)| {
                            let quantity = available.min(remaining_size);
                            self.level_book.aggress(key, quantity);
                            (quantity, key.price())
                        })
                }
            };
            let Some((fill_quantity, resting_price)) = fill else {
                break;
            };
            if fill_quantity <= QTY_EPSILON {
                break;
            }
            self.fill_simulated_order(
                timestamp,
                local_order_id,
                resting_price,
                fill_quantity,
                FillLiquidity::Aggressive,
            );
        }
    }

    fn expire_ioc_remainder(&mut self, timestamp: Timestamp, local_order_id: &InternalOrderId) {
        let Some(order) = self.live_orders.remove(local_order_id) else {
            return;
        };
        self.remove_pending_cancels_for(local_order_id);
        if order.remaining_size <= QTY_EPSILON {
            return;
        }

        if self.retain_logs {
            self.order_log.push(SimulatedOrderLogRecord::expired(
                timestamp,
                &order,
                "ioc_unfilled",
            ));
        }
        let has_fill = order.remaining_size < order.size - QTY_EPSILON;
        let visible_timestamp = if has_fill {
            self.config.fill_visible_timestamp(timestamp).max(timestamp)
        } else {
            timestamp
        };
        let event = OrderEvent::Expired {
            timestamp: visible_timestamp,
            internal_order_id: local_order_id.clone(),
            transaction_hash: None,
        };
        if visible_timestamp <= timestamp {
            self.events.push_back(event);
        } else {
            let sequence = self.next_sequence();
            self.pending_order_events.push(PendingOrderEvent {
                visible_timestamp,
                sequence,
                event,
            });
        }
    }

    fn next_crossed_real_order(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<(OrderId, f64)> {
        let resting_side = opposite_side(taker_side);
        let mut levels = self
            .real_queues
            .keys()
            .copied()
            .filter(|key| {
                key.side() == resting_side
                    && limit_price_crosses_resting(taker_side, limit_price, key.price())
            })
            .collect::<Vec<_>>();
        levels.sort_by(|left, right| match taker_side {
            Side::Buy => left
                .price()
                .partial_cmp(&right.price())
                .unwrap_or(std::cmp::Ordering::Equal),
            Side::Sell => right
                .price()
                .partial_cmp(&left.price())
                .unwrap_or(std::cmp::Ordering::Equal),
        });
        for key in levels {
            let Some(queue) = self.real_queues.get(&key) else {
                continue;
            };
            for order_id in queue {
                if self
                    .real_orders
                    .get(order_id)
                    .map(|order| order.remaining_size > QTY_EPSILON)
                    .unwrap_or(false)
                {
                    return Some((order_id.clone(), key.price()));
                }
            }
        }
        None
    }

    fn crossed_liquidity(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<CrossedRealLiquidity> {
        match self.queue_model {
            QueueModel::OrderByOrder => self.crossed_real_liquidity(taker_side, limit_price),
            QueueModel::Levels => self.level_book.crossed_liquidity(taker_side, limit_price),
        }
    }

    /// Where a new order at `key` joins: behind the last real order there on
    /// an order-by-order venue, behind the level's quantity on a level venue.
    fn queue_back(&self, key: LevelKey) -> (Option<OrderId>, Option<LevelQueuePosition>) {
        match self.queue_model {
            QueueModel::OrderByOrder => (
                self.real_queues
                    .get(&key)
                    .and_then(|queue| queue.back().cloned()),
                None,
            ),
            QueueModel::Levels => (
                None,
                Some(LevelQueuePosition::joining(
                    self.level_book.visible_quantity(key),
                )),
            ),
        }
    }

    /// A level venue's book image: each order of ours updates its place in
    /// its own level's queue. Levels without one are not looked at.
    fn apply_level_image(&mut self, snapshot: &BookSnapshot) {
        self.level_book.apply_image(snapshot);
        let exponent = self.config.level_cancel_ahead_exponent;
        for order in self.live_orders.values_mut() {
            let Some(position) = order.level_queue.as_mut() else {
                continue;
            };
            if let Some(quantity) = self
                .level_book
                .visible_quantity(LevelKey::new(order.side, order.price))
            {
                position.on_level(quantity, exponent);
            }
        }
    }

    /// A trade on a level venue. A trade priced through orders of ours fills
    /// them best price first, up to the trade's quantity, and clears the
    /// quantity ahead of them: the venue's taker would have reached our
    /// better price, and taken what rested there, before the one it printed
    /// at. A trade at an order's price takes the quantity ahead of it first.
    fn fill_level_trade(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
    ) {
        // Binance has printed trades with a zero price and size, which say
        // nothing about the book: taking them at face value would clear
        // every level priced better, which is all of one side.
        if !(price > 0.0 && quantity > 0.0) {
            return;
        }
        let mut crossed = self
            .live_orders
            .iter()
            .filter(|(_, order)| {
                order.side == resting_side
                    && trade_price_crosses_order(order.side, price, order.price)
            })
            .map(|(local_order_id, order)| {
                (
                    LevelKey::new(order.side, order.price),
                    order.sequence,
                    local_order_id.clone(),
                )
            })
            .collect::<Vec<_>>();
        // Keys ascend with price on both sides: bids go in reverse, best first.
        crossed.sort_by(|left, right| match resting_side {
            Side::Buy => right.0.cmp(&left.0).then(left.1.cmp(&right.1)),
            Side::Sell => left.0.cmp(&right.0).then(left.1.cmp(&right.1)),
        });
        // The taker took these levels on its way to the price it printed at,
        // as `LevelBook::apply_trade` records for the levels themselves, so
        // nothing real is left ahead of an order of ours on them. This holds
        // whether or not the trade had the quantity left to fill the order.
        for (_, _, local_order_id) in &crossed {
            if let Some(order) = self.live_orders.get_mut(local_order_id)
                && let Some(position) = order.level_queue.as_mut()
            {
                *position = LevelQueuePosition::cleared();
            }
        }
        let mut remaining = quantity;
        for (key, _, local_order_id) in crossed {
            if remaining <= QTY_EPSILON {
                break;
            }
            remaining -= self.fill_simulated_order(
                timestamp,
                &local_order_id,
                key.price(),
                remaining,
                FillLiquidity::Passive,
            );
        }

        let key = LevelKey::new(resting_side, price);
        let mut at_price = self
            .live_orders
            .iter()
            .filter(|(_, order)| LevelKey::new(order.side, order.price) == key)
            .map(|(local_order_id, order)| (order.sequence, local_order_id.clone()))
            .collect::<Vec<_>>();
        at_price.sort_by_key(|(sequence, _)| *sequence);
        // Each order's queue is real quantity only, so a trade that reaches
        // two of ours fills the earlier one first. What the trade filled
        // through above is not there to fill again.
        let mut filled = quantity - remaining;
        for (_, local_order_id) in at_price {
            let Some(reached) = self
                .live_orders
                .get_mut(&local_order_id)
                .and_then(|order| order.level_queue.as_mut())
                .map(|position| position.on_trade(quantity))
            else {
                continue;
            };
            filled += self.fill_simulated_order(
                timestamp,
                &local_order_id,
                price,
                reached.min(quantity) - filled,
                FillLiquidity::Passive,
            );
        }
        self.level_book.apply_trade(resting_side, price, quantity);
    }

    fn crossed_real_liquidity(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<CrossedRealLiquidity> {
        let resting_side = opposite_side(taker_side);
        let mut has_simulated_only_liquidity = false;
        let mut levels = self
            .real_queues
            .keys()
            .copied()
            .filter(|key| {
                key.side() == resting_side
                    && limit_price_crosses_resting(taker_side, limit_price, key.price())
            })
            .collect::<Vec<_>>();
        levels.sort_by(|left, right| match taker_side {
            Side::Buy => left
                .price()
                .partial_cmp(&right.price())
                .unwrap_or(std::cmp::Ordering::Equal),
            Side::Sell => right
                .price()
                .partial_cmp(&left.price())
                .unwrap_or(std::cmp::Ordering::Equal),
        });
        for key in levels {
            let Some(queue) = self.real_queues.get(&key) else {
                continue;
            };
            for order_id in queue {
                if !self
                    .real_orders
                    .get(order_id)
                    .map(|order| order.remaining_size > QTY_EPSILON)
                    .unwrap_or(false)
                {
                    continue;
                }
                if self.simulated_only_real_orders.contains(order_id) {
                    has_simulated_only_liquidity = true;
                } else {
                    return Some(CrossedRealLiquidity::MarketData);
                }
            }
        }
        has_simulated_only_liquidity.then_some(CrossedRealLiquidity::SimulatedOnly)
    }

    fn activate_cancel(&mut self, pending: PendingCancel) {
        if let Some(pending_replace) =
            self.remove_pending_replace_for(&pending.cancel.local_order_id)
        {
            self.cancel_pending_replace(pending.visible_timestamp, pending_replace);
            return;
        }
        if let Some(pending_submission) =
            self.remove_pending_submission(&pending.cancel.local_order_id)
        {
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::pending_cancel_accepted(
                        pending.visible_timestamp,
                        &pending_submission.order,
                    ));
            }
            self.events.push_back(OrderEvent::CancelAccepted {
                timestamp: pending.visible_timestamp,
                internal_order_id: pending.cancel.local_order_id,
                transaction_hash: None,
            });
            return;
        }

        if let Some(order) = self.live_orders.remove(&pending.cancel.local_order_id) {
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::cancel_accepted(
                        pending.visible_timestamp,
                        pending.cancel.local_order_id.clone(),
                        Some(&order),
                    ));
            }
            self.events.push_back(OrderEvent::CancelAccepted {
                timestamp: pending.visible_timestamp,
                internal_order_id: pending.cancel.local_order_id,
                transaction_hash: None,
            });
        } else {
            let reject_reason = RejectReason::UnknownSimulatedOrder;
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::cancel_rejected(
                        pending.visible_timestamp,
                        pending.cancel.local_order_id.clone(),
                        pending.cancel.exchange_order_id.clone(),
                        reject_reason,
                    ));
            }
            self.events.push_back(OrderEvent::CancelRejected {
                timestamp: pending.visible_timestamp,
                internal_order_id: pending.cancel.local_order_id,
                reason: reject_reason.id().to_owned(),
                transaction_hash: None,
            });
        }
    }

    fn activate_replace(&mut self, pending: PendingReplace) {
        let timestamp = pending.visible_timestamp;
        let replace = pending.replace;
        let replacement = replace.replacement();
        let Some(parent) = self.live_orders.get(&replace.parent.local_order_id) else {
            self.reject_replace_with_gone_parent(timestamp, &replace);
            return;
        };
        let exchange_order_id = parent.exchange_order_id.clone();
        if pending.post_only
            && let Some(crossed_liquidity) =
                self.crossed_liquidity(replace.order.side, replace.order.price)
        {
            let reject_reason = post_only_reject_reason(crossed_liquidity);
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::replace_rejected(
                        timestamp,
                        &replace,
                        reject_reason,
                    ));
            }
            self.events
                .extend(replacement.rejected(timestamp, reject_reason.id(), None));
            return;
        }

        self.live_orders.remove(&replace.parent.local_order_id);
        let (attached_behind_order_id, level_queue) =
            self.queue_back(LevelKey::new(replace.order.side, replace.order.price));
        let order = SimulatedOrder {
            local_order_id: replace.order.local_order_id.clone(),
            exchange_order_id: exchange_order_id.clone(),
            side: replace.order.side,
            price: replace.order.price,
            size: replace.order.size,
            remaining_size: replace.order.size,
            attached_behind_order_id,
            level_queue,
            accepted_timestamp: timestamp,
            sequence: pending.sequence,
        };
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::replace_accepted(timestamp, &order));
        }
        self.live_orders.insert(replacement.child.clone(), order);
        self.events
            .extend(replacement.accepted(timestamp, exchange_order_id, None));
        self.match_crossing_order(timestamp, &replacement.child);
    }

    fn reject_replace_with_gone_parent(&mut self, timestamp: Timestamp, replace: &GenericReplace) {
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::replace_rejected(
                    timestamp,
                    replace,
                    RejectReason::ReplacedOrderGone,
                ));
        }
        self.events
            .push_back(replace.replacement().parent_gone(timestamp, None));
    }

    /// A cancel of the new order that arrives before its replace: the replace
    /// never reaches the book, and the parent it would have canceled is
    /// canceled too, since the strategy already let it go.
    fn cancel_pending_replace(&mut self, timestamp: Timestamp, pending: PendingReplace) {
        let replacement = pending.replace.replacement();
        if let Some(parent) = self.live_orders.remove(&replacement.parent) {
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::cancel_accepted(
                        timestamp,
                        replacement.parent.clone(),
                        Some(&parent),
                    ));
            }
            self.events.push_back(OrderEvent::CancelAccepted {
                timestamp,
                internal_order_id: replacement.parent.clone(),
                transaction_hash: None,
            });
        }
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::pending_cancel_accepted(
                    timestamp,
                    &pending.replace.order,
                ));
        }
        self.events.push_back(OrderEvent::CancelAccepted {
            timestamp,
            internal_order_id: replacement.child,
            transaction_hash: None,
        });
    }

    fn next_due_submission(&self, timestamp: Timestamp) -> Option<(usize, (Timestamp, u64))> {
        self.pending_submissions
            .iter()
            .enumerate()
            .filter(|(_, pending)| pending.visible_timestamp <= timestamp)
            .map(|(index, pending)| (index, (pending.visible_timestamp, pending.sequence)))
            .min_by_key(|(_, key)| *key)
    }

    fn next_due_replace(&self, timestamp: Timestamp) -> Option<(usize, (Timestamp, u64))> {
        self.pending_replaces
            .iter()
            .enumerate()
            .filter(|(_, pending)| pending.visible_timestamp <= timestamp)
            .map(|(index, pending)| (index, (pending.visible_timestamp, pending.sequence)))
            .min_by_key(|(_, key)| *key)
    }

    fn next_due_cancel(&self, timestamp: Timestamp) -> Option<(usize, (Timestamp, u64))> {
        self.pending_cancels
            .iter()
            .enumerate()
            .filter(|(_, pending)| pending.visible_timestamp <= timestamp)
            .map(|(index, pending)| (index, (pending.visible_timestamp, pending.sequence)))
            .min_by_key(|(_, key)| *key)
    }

    fn next_due_order_event(&self, timestamp: Timestamp) -> Option<(usize, (Timestamp, u64))> {
        self.pending_order_events
            .iter()
            .enumerate()
            .filter(|(_, pending)| pending.visible_timestamp <= timestamp)
            .map(|(index, pending)| (index, (pending.visible_timestamp, pending.sequence)))
            .min_by_key(|(_, key)| *key)
    }

    fn can_cancel(&self, local_order_id: &InternalOrderId) -> bool {
        self.live_orders.contains_key(local_order_id)
            || self
                .pending_submissions
                .iter()
                .any(|pending| &pending.order.local_order_id == local_order_id)
            || self
                .pending_replaces
                .iter()
                .any(|pending| &pending.replace.order.local_order_id == local_order_id)
    }

    fn remove_pending_submission(
        &mut self,
        local_order_id: &InternalOrderId,
    ) -> Option<PendingSubmission> {
        let index = self
            .pending_submissions
            .iter()
            .position(|pending| &pending.order.local_order_id == local_order_id)?;
        Some(self.pending_submissions.remove(index))
    }

    fn remove_pending_cancels_for(&mut self, local_order_id: &InternalOrderId) {
        self.pending_cancels
            .retain(|pending| &pending.cancel.local_order_id != local_order_id);
    }

    fn remove_pending_replace_for(
        &mut self,
        local_order_id: &InternalOrderId,
    ) -> Option<PendingReplace> {
        let index = self
            .pending_replaces
            .iter()
            .position(|pending| &pending.replace.order.local_order_id == local_order_id)?;
        Some(self.pending_replaces.remove(index))
    }

    fn next_sequence(&mut self) -> u64 {
        let sequence = self.next_request_sequence;
        self.next_request_sequence += 1;
        sequence
    }

    fn next_exchange_order_id(&mut self) -> VenueOrderId {
        let sequence = self.next_exchange_order_sequence;
        self.next_exchange_order_sequence += 1;
        VenueOrderId::from(format!("sim-{sequence}"))
    }

    fn next_fill_id(&mut self) -> String {
        let sequence = self.next_fill_sequence;
        self.next_fill_sequence += 1;
        format!("sim-fill-{sequence}")
    }
}

/// The simulator's real orders, so updates remove the ones they prove stale
/// as the strategy's feed does. Simulated orders queued behind a removed
/// order move up, as on a cancel.
impl OrderKeyedBook for OrderBookExchangeSimulator {
    type OrderKey = OrderId;

    fn resting_orders(&self) -> impl Iterator<Item = (&OrderId, Side, f64)> {
        self.real_queues.iter().flat_map(|(key, queue)| {
            queue
                .iter()
                .map(move |order_id| (order_id, key.side(), key.price()))
        })
    }

    /// Level keys sort by side, then price, so each side's crossed prices
    /// are one range of keys. Each level found is still checked with
    /// `crosses`, so the range only narrows the search: a level the rule
    /// does not cross, such as one priced NaN, is never removed.
    fn orders_crossed_by(&self, evidence: CrossingEvidence) -> Vec<OrderId> {
        [Side::Buy, Side::Sell]
            .into_iter()
            .filter_map(|side| Some((side, evidence.crossed_prices(side)?)))
            .flat_map(|(side, prices)| self.real_queues.range(LevelKey::range(side, prices)))
            .filter(|(key, _)| evidence.crosses(key.side(), key.price()))
            .flat_map(|(_, queue)| queue.iter().cloned())
            .collect()
    }

    fn remove_stale_order(&mut self, order_id: &OrderId) {
        if let Some(key) = self.real_order_locations.get(order_id).copied() {
            self.remove_real_order_from_key(order_id, key);
        }
    }
}

impl Gateway for OrderBookExchangeSimulator {
    type ExchangeOrder = SimulatedExchangeOrder;
    type ExchangeReplace = SimulatedReplaceRequest;
    type ExchangeCancel = SimulatedCancelRequest;

    fn submit_order(
        &mut self,
        timestamp: Timestamp,
        order: GenericOrder,
    ) -> Result<Self::ExchangeOrder, ExecutionError> {
        self.submit_generic(timestamp, order)
    }

    fn replace_order(
        &mut self,
        timestamp: Timestamp,
        replace: GenericReplace,
    ) -> Result<Self::ExchangeReplace, ExecutionError> {
        self.replace_generic(timestamp, replace, false)
    }

    fn cancel_order(
        &mut self,
        timestamp: Timestamp,
        cancel: GenericCancel,
    ) -> Result<Self::ExchangeCancel, ExecutionError> {
        self.cancel_generic(timestamp, cancel)
    }

    fn poll_order_events(&mut self) -> Vec<OrderEvent> {
        self.poll_events()
    }
}

impl ExecutionVenue for OrderBookExchangeSimulator {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        ensure_instrument(&self.instrument, &request.instrument)?;
        match (request.order_type, request.time_in_force) {
            (OrderType::Limit, TimeInForce::Gtc) => {
                self.submit_with_mode(
                    request.timestamp,
                    GenericOrder::from(&request),
                    false,
                    request.post_only,
                )?;
            }
            (OrderType::Ioc, TimeInForce::Ioc) => {
                self.submit_ioc_generic(request.timestamp, GenericOrder::from(&request))?;
            }
            _ => {
                return Err(ExecutionError::new(
                    "simulator only supports GTC limit orders and IOC orders",
                ));
            }
        }
        Ok(())
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        ensure_instrument(&self.instrument, &request.instrument)?;
        self.cancel_generic(request.timestamp, GenericCancel::from(&request))?;
        Ok(())
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        ensure_instrument(&self.instrument, &request.submit.instrument)?;
        if (request.submit.order_type, request.submit.time_in_force)
            != (OrderType::Limit, TimeInForce::Gtc)
        {
            return Err(ExecutionError::new(
                "simulator only replaces orders with GTC limit orders",
            ));
        }
        self.replace_generic(
            request.submit.timestamp,
            GenericReplace::from(&request),
            request.submit.post_only,
        )?;
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.poll_events()
    }
}

fn post_only_reject_reason(crossed_liquidity: CrossedRealLiquidity) -> RejectReason {
    match crossed_liquidity {
        CrossedRealLiquidity::MarketData => RejectReason::PostOnlyWouldCrossRestingLiquidity,
        CrossedRealLiquidity::SimulatedOnly => RejectReason::PostOnlyWouldCrossSimulatedLiquidity,
    }
}
