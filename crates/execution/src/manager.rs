use crate::transitions::{
    apply_accepted, apply_cancel_accepted, apply_cancel_rejected, apply_expired, apply_fill,
    apply_left_book, apply_rejected, validate_positive_finite,
};
use crate::{
    CancelOrderIdentifier, CancelOrderRequest, LiveOrder, OrderEvent, OrderManagerError,
    OrderRequest, OrderStatus, ReplaceOrderRequest, SubmitOrderRequest,
};
use algo_mm_actors::{ActorOrderStatus, InFlightIoc, OrderIntent, RestingOrder};
use algo_mm_core::venue_capabilities::{VenueCapabilities, venue_capabilities_for_instrument};
use algo_mm_core::{
    ActorId, InstrumentId, InternalOrderId, OrderType, Side, StrategyId, TimeInForce, Timestamp,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// How long an order that ended without filling completely (`Canceled`,
/// `Rejected`, or `Expired`) stays in the order manager. A fill can still
/// arrive for a canceled order after the cancel (see
/// `apply_fill_after_cancel`), so it is kept well past that; then it is
/// pruned, or a long run would keep every order it ever placed.
pub const PRUNED_ORDER_RETENTION_NS: Timestamp = 120 * 1_000_000_000;

pub struct OrderManager {
    strategy_id: StrategyId,
    next_nonce: u64,
    default_cancel_identifier: CancelOrderIdentifier,
    cancel_identifiers_by_instrument: BTreeMap<InstrumentId, CancelOrderIdentifier>,
    /// Venue capabilities that replace the table's for an instrument.
    venue_capabilities_by_instrument: BTreeMap<InstrumentId, VenueCapabilities>,
    orders: BTreeMap<InternalOrderId, LiveOrder>,
    resting_order_ids_by_actor_instrument:
        BTreeMap<RestingOrderIndexKey, BTreeSet<InternalOrderId>>,
    open_ioc_ids_by_actor_instrument: BTreeMap<RestingOrderIndexKey, BTreeSet<InternalOrderId>>,
    /// Orders in the order they ended without filling completely, with
    /// when, for pruning.
    ended_unfilled: VecDeque<(Timestamp, InternalOrderId)>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct RestingOrderIndexKey {
    actor_id: ActorId,
    instrument: InstrumentId,
}

struct OrderDraft {
    actor_id: ActorId,
    instrument: InstrumentId,
    side: Side,
    order_type: OrderType,
    time_in_force: TimeInForce,
    price: f64,
    quantity: f64,
    post_only: bool,
}

impl OrderManager {
    pub fn new(strategy_id: impl Into<StrategyId>) -> Self {
        Self {
            strategy_id: strategy_id.into(),
            next_nonce: 1,
            default_cancel_identifier: CancelOrderIdentifier::default(),
            cancel_identifiers_by_instrument: BTreeMap::new(),
            venue_capabilities_by_instrument: BTreeMap::new(),
            orders: BTreeMap::new(),
            resting_order_ids_by_actor_instrument: BTreeMap::new(),
            open_ioc_ids_by_actor_instrument: BTreeMap::new(),
            ended_unfilled: VecDeque::new(),
        }
    }

    pub fn with_cancel_identifier(mut self, cancel_identifier: CancelOrderIdentifier) -> Self {
        self.default_cancel_identifier = cancel_identifier;
        self
    }

    pub fn with_cancel_identifier_for_instrument(
        mut self,
        instrument: impl Into<InstrumentId>,
        cancel_identifier: CancelOrderIdentifier,
    ) -> Self {
        self.cancel_identifiers_by_instrument
            .insert(instrument.into(), cancel_identifier);
        self
    }

    /// Use `capabilities` for `instrument` instead of its venue's entry in the
    /// venue capability table, for a harness that exercises a capability no
    /// venue has yet.
    pub fn with_venue_capabilities_for_instrument(
        mut self,
        instrument: impl Into<InstrumentId>,
        capabilities: VenueCapabilities,
    ) -> Self {
        self.venue_capabilities_by_instrument
            .insert(instrument.into(), capabilities);
        self
    }

    fn venue_capabilities_for(&self, instrument: &InstrumentId) -> VenueCapabilities {
        self.venue_capabilities_by_instrument
            .get(instrument)
            .copied()
            .unwrap_or_else(|| venue_capabilities_for_instrument(instrument))
    }

    pub fn strategy_id(&self) -> &StrategyId {
        &self.strategy_id
    }

    pub fn cancel_identifier(&self) -> CancelOrderIdentifier {
        self.default_cancel_identifier
    }

    pub fn cancel_identifier_for(&self, instrument: &InstrumentId) -> CancelOrderIdentifier {
        self.cancel_identifiers_by_instrument
            .get(instrument)
            .copied()
            .unwrap_or(self.default_cancel_identifier)
    }

    pub fn orders(&self) -> &BTreeMap<InternalOrderId, LiveOrder> {
        &self.orders
    }

    pub fn live_order(&self, internal_order_id: &InternalOrderId) -> Option<&LiveOrder> {
        self.orders.get(internal_order_id)
    }

    pub fn resting_orders_for(
        &self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
    ) -> Vec<RestingOrder> {
        self.resting_order_ids(actor_id, instrument)
            .filter_map(|internal_order_id| self.orders.get(internal_order_id))
            .map(resting_order_from_live_order)
            .collect()
    }

    /// The actor's open IOC orders on `instrument`, per side: their unfilled
    /// quantity and their most aggressive limit.
    pub fn in_flight_ioc_for(&self, actor_id: &ActorId, instrument: &InstrumentId) -> InFlightIoc {
        let key = RestingOrderIndexKey {
            actor_id: actor_id.clone(),
            instrument: instrument.clone(),
        };
        let mut in_flight = InFlightIoc::default();
        for order in self
            .open_ioc_ids_by_actor_instrument
            .get(&key)
            .into_iter()
            .flatten()
            .filter_map(|internal_order_id| self.orders.get(internal_order_id))
        {
            match order.side {
                Side::Buy => {
                    in_flight.buy += order.remaining_quantity;
                    in_flight.buy_limit = Some(
                        in_flight
                            .buy_limit
                            .map_or(order.price, |p| p.max(order.price)),
                    );
                }
                Side::Sell => {
                    in_flight.sell += order.remaining_quantity;
                    in_flight.sell_limit = Some(
                        in_flight
                            .sell_limit
                            .map_or(order.price, |p| p.min(order.price)),
                    );
                }
            }
        }
        in_flight
    }

    pub fn apply_intents(
        &mut self,
        intents: impl IntoIterator<Item = OrderIntent>,
        timestamp: Timestamp,
    ) -> Result<Vec<OrderRequest>, OrderManagerError> {
        self.prune_ended_unfilled(timestamp);
        let mut requests = Vec::new();
        for intent in intents {
            match intent {
                OrderIntent::SubmitLimit {
                    actor_id,
                    instrument,
                    side,
                    price,
                    quantity,
                    post_only,
                } => {
                    requests.push(self.submit_order(
                        OrderDraft {
                            actor_id,
                            instrument,
                            side,
                            order_type: OrderType::Limit,
                            time_in_force: TimeInForce::Gtc,
                            price,
                            quantity,
                            post_only,
                        },
                        timestamp,
                    )?);
                }
                OrderIntent::SubmitIoc {
                    actor_id,
                    instrument,
                    side,
                    limit_price,
                    quantity,
                } => {
                    requests.push(self.submit_order(
                        OrderDraft {
                            actor_id,
                            instrument,
                            side,
                            order_type: OrderType::Ioc,
                            time_in_force: TimeInForce::Ioc,
                            price: limit_price,
                            quantity,
                            post_only: false,
                        },
                        timestamp,
                    )?);
                }
                OrderIntent::ModifyLimit {
                    actor_id,
                    instrument,
                    side,
                    price,
                    quantity,
                } => {
                    if let Some(request) =
                        self.replace_one(&actor_id, &instrument, side, price, quantity, timestamp)?
                    {
                        requests.push(request);
                    }
                }
                OrderIntent::Cancel {
                    actor_id,
                    instrument,
                    side,
                } => {
                    if let Some(request) =
                        self.cancel_one(&actor_id, &instrument, side, timestamp)?
                    {
                        requests.push(request);
                    }
                }
                OrderIntent::CancelOrder {
                    actor_id,
                    instrument,
                    internal_order_id,
                } => {
                    if let Some(request) =
                        self.cancel_order(&actor_id, &instrument, &internal_order_id, timestamp)?
                    {
                        requests.push(request);
                    }
                }
                OrderIntent::CancelAllForActor {
                    actor_id,
                    instrument,
                } => {
                    requests.extend(self.cancel_all_for_actor(
                        &actor_id,
                        &instrument,
                        timestamp,
                    )?);
                }
            }
        }
        Ok(requests)
    }

    pub fn apply_order_event(
        &mut self,
        event: OrderEvent,
    ) -> Result<Option<OrderEvent>, OrderManagerError> {
        let internal_order_id = event.internal_order_id().clone();
        if !self.orders.contains_key(&internal_order_id) && self.was_pruned(&internal_order_id) {
            return Ok(None);
        }
        let index_update = {
            let order = self
                .orders
                .get_mut(&internal_order_id)
                .ok_or_else(|| OrderManagerError::UnknownOrder(internal_order_id.clone()))?;
            let was_ended_unfilled = is_pruned_status(order.status);
            let key = RestingOrderIndexKey::from_order(order);
            let was_resting = order.is_resting();
            let was_open_ioc = order.is_open_ioc();

            let changed = match &event {
                OrderEvent::Accepted {
                    timestamp,
                    venue_order_id,
                    ..
                } => apply_accepted(order, *timestamp, venue_order_id.clone())?,
                OrderEvent::Rejected {
                    timestamp, reason, ..
                } => apply_rejected(order, *timestamp, reason)?,
                OrderEvent::CancelAccepted { timestamp, .. } => {
                    apply_cancel_accepted(order, *timestamp)?
                }
                OrderEvent::CancelRejected {
                    timestamp, reason, ..
                } => apply_cancel_rejected(order, *timestamp, reason)?,
                OrderEvent::Filled {
                    timestamp,
                    fill_id,
                    side,
                    price,
                    quantity,
                    fee_quote,
                    left_book,
                    ..
                } => {
                    let filled = apply_fill(
                        order, *timestamp, fill_id, *side, *price, *quantity, *fee_quote,
                    )?;
                    if *left_book {
                        apply_left_book(order, *timestamp) || filled
                    } else {
                        filled
                    }
                }
                OrderEvent::Expired { timestamp, .. } => apply_expired(order, *timestamp)?,
            };
            if !was_ended_unfilled && is_pruned_status(order.status) {
                self.ended_unfilled
                    .push_back((event.timestamp(), internal_order_id.clone()));
            }

            RestingIndexUpdate {
                key,
                internal_order_id: internal_order_id.clone(),
                was_resting,
                is_resting: order.is_resting(),
                was_open_ioc,
                is_open_ioc: order.is_open_ioc(),
                changed,
            }
        };

        let changed = index_update.changed;
        self.apply_resting_index_update(index_update);
        Ok(changed.then_some(event))
    }

    /// Drop orders that ended without filling completely at least
    /// [`PRUNED_ORDER_RETENTION_NS`] before `now`. Such an order rests
    /// nowhere, so no index refers to it.
    fn prune_ended_unfilled(&mut self, now: Timestamp) {
        while let Some((ended_at, _)) = self.ended_unfilled.front() {
            if ended_at.saturating_add(PRUNED_ORDER_RETENTION_NS) > now {
                break;
            }
            let (_, internal_order_id) = self.ended_unfilled.pop_front().expect("front exists");
            if self
                .orders
                .get(&internal_order_id)
                .is_some_and(|order| is_pruned_status(order.status))
            {
                self.orders.remove(&internal_order_id);
            }
        }
    }

    /// Whether `internal_order_id` names an order this manager created that
    /// is no longer kept: its id has this strategy's prefix and a nonce
    /// already issued. A late event for one is ignored rather than failing.
    fn was_pruned(&self, internal_order_id: &InternalOrderId) -> bool {
        let Some(rest) = internal_order_id
            .as_str()
            .strip_prefix(self.strategy_id.as_str())
            .and_then(|rest| rest.strip_prefix('|'))
        else {
            return false;
        };
        rest.rsplit('|')
            .next()
            .and_then(|nonce| nonce.parse::<u64>().ok())
            .is_some_and(|nonce| nonce < self.next_nonce)
    }

    fn submit_order(
        &mut self,
        draft: OrderDraft,
        timestamp: Timestamp,
    ) -> Result<OrderRequest, OrderManagerError> {
        validate_positive_finite("price", draft.price)?;
        validate_positive_finite("quantity", draft.quantity)?;

        Ok(OrderRequest::Submit(
            self.insert_pending_submit(draft, None, timestamp),
        ))
    }

    /// Record a new order as pending submit and build its submit request.
    fn insert_pending_submit(
        &mut self,
        draft: OrderDraft,
        parent_internal_order_id: Option<InternalOrderId>,
        timestamp: Timestamp,
    ) -> SubmitOrderRequest {
        let internal_order_id = self.next_internal_order_id(&draft.actor_id, draft.side);
        let order = LiveOrder {
            internal_order_id: internal_order_id.clone(),
            venue_order_id: None,
            strategy_id: self.strategy_id.clone(),
            actor_id: draft.actor_id.clone(),
            instrument: draft.instrument.clone(),
            side: draft.side,
            order_type: draft.order_type,
            time_in_force: draft.time_in_force,
            post_only: draft.post_only,
            price: draft.price,
            quantity: draft.quantity,
            remaining_quantity: draft.quantity,
            filled_quantity: 0.0,
            fee_quote: 0.0,
            status: OrderStatus::PendingSubmit,
            created_timestamp: timestamp,
            updated_timestamp: timestamp,
            parent_internal_order_id,
            replaced_by: None,
            fill_ids: BTreeSet::new(),
        };
        self.index_resting_order(&order);
        if order.is_open_ioc() {
            self.open_ioc_ids_by_actor_instrument
                .entry(RestingOrderIndexKey::from_order(&order))
                .or_default()
                .insert(order.internal_order_id.clone());
        }
        self.orders.insert(internal_order_id.clone(), order);

        SubmitOrderRequest {
            timestamp,
            internal_order_id,
            actor_id: draft.actor_id,
            instrument: draft.instrument,
            side: draft.side,
            order_type: draft.order_type,
            time_in_force: draft.time_in_force,
            price: draft.price,
            quantity: draft.quantity,
            post_only: draft.post_only,
        }
    }

    fn cancel_one(
        &mut self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        side: Side,
        timestamp: Timestamp,
    ) -> Result<Option<OrderRequest>, OrderManagerError> {
        let Some(internal_order_id) = self
            .resting_order_ids(actor_id, instrument)
            .find(|internal_order_id| {
                self.orders
                    .get(*internal_order_id)
                    .is_some_and(|order| order.side == side && self.is_cancelable(order))
            })
            .cloned()
        else {
            return Ok(None);
        };

        self.cancel_by_id(&internal_order_id, timestamp).map(Some)
    }

    fn cancel_order(
        &mut self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        internal_order_id: &InternalOrderId,
        timestamp: Timestamp,
    ) -> Result<Option<OrderRequest>, OrderManagerError> {
        let Some(order) = self.orders.get(internal_order_id) else {
            return Ok(None);
        };
        if &order.actor_id != actor_id
            || &order.instrument != instrument
            || !self.is_cancelable(order)
        {
            return Ok(None);
        }

        self.cancel_by_id(internal_order_id, timestamp).map(Some)
    }

    fn replace_one(
        &mut self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        side: Side,
        price: f64,
        quantity: f64,
        timestamp: Timestamp,
    ) -> Result<Option<OrderRequest>, OrderManagerError> {
        validate_positive_finite("price", price)?;
        validate_positive_finite("quantity", quantity)?;

        let Some(internal_order_id) = self
            .resting_order_ids(actor_id, instrument)
            .find(|internal_order_id| {
                self.orders
                    .get(*internal_order_id)
                    .is_some_and(|order| order.side == side && self.is_replaceable(order))
            })
            .cloned()
        else {
            return Ok(None);
        };

        self.replace_by_id(&internal_order_id, price, quantity, timestamp)
            .map(Some)
    }

    fn cancel_all_for_actor(
        &mut self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        timestamp: Timestamp,
    ) -> Result<Vec<OrderRequest>, OrderManagerError> {
        let internal_order_ids = self
            .resting_order_ids(actor_id, instrument)
            .filter(|internal_order_id| {
                self.orders
                    .get(*internal_order_id)
                    .is_some_and(|order| self.is_cancelable(order))
            })
            .cloned()
            .collect::<Vec<_>>();

        internal_order_ids
            .iter()
            .map(|internal_order_id| self.cancel_by_id(internal_order_id, timestamp))
            .collect()
    }

    fn cancel_by_id(
        &mut self,
        internal_order_id: &InternalOrderId,
        timestamp: Timestamp,
    ) -> Result<OrderRequest, OrderManagerError> {
        let cancel_identifier = self
            .orders
            .get(internal_order_id)
            .map(|order| self.cancel_identifier_for(&order.instrument))
            .ok_or_else(|| OrderManagerError::UnknownOrder(internal_order_id.clone()))?;

        let order = self
            .orders
            .get_mut(internal_order_id)
            .ok_or_else(|| OrderManagerError::UnknownOrder(internal_order_id.clone()))?;

        if !order.is_cancelable_with(cancel_identifier) {
            return Err(OrderManagerError::InvalidTransition {
                internal_order_id: internal_order_id.clone(),
                status: order.status,
                event: "cancel",
            });
        }

        order.status = if order.status == OrderStatus::PendingSubmit {
            OrderStatus::PendingSubmitAndCancel
        } else {
            OrderStatus::PendingCancel
        };
        order.updated_timestamp = timestamp;

        Ok(OrderRequest::Cancel(cancel_request(order, timestamp)))
    }

    /// A modify: the resting parent goes to `PendingCancel` and a new order,
    /// which names the parent, goes to `PendingSubmit`.
    fn replace_by_id(
        &mut self,
        internal_order_id: &InternalOrderId,
        price: f64,
        quantity: f64,
        timestamp: Timestamp,
    ) -> Result<OrderRequest, OrderManagerError> {
        let replaceable = self
            .orders
            .get(internal_order_id)
            .map(|order| self.is_replaceable(order))
            .ok_or_else(|| OrderManagerError::UnknownOrder(internal_order_id.clone()))?;
        let parent = self.orders.get_mut(internal_order_id).unwrap();

        if !replaceable {
            return Err(OrderManagerError::InvalidTransition {
                internal_order_id: internal_order_id.clone(),
                status: parent.status,
                event: "replace",
            });
        }

        // A pipelined modify replaces an order whose own modify is unanswered:
        // it is cancelled before its ack, as a cancel of a pending submit is.
        parent.status = if parent.status == OrderStatus::PendingSubmit {
            OrderStatus::PendingSubmitAndCancel
        } else {
            OrderStatus::PendingCancel
        };
        parent.updated_timestamp = timestamp;
        let cancel = cancel_request(parent, timestamp);
        let draft = OrderDraft {
            actor_id: parent.actor_id.clone(),
            instrument: parent.instrument.clone(),
            side: parent.side,
            order_type: parent.order_type,
            time_in_force: parent.time_in_force,
            price,
            quantity,
            post_only: parent.post_only,
        };
        let submit = self.insert_pending_submit(draft, Some(internal_order_id.clone()), timestamp);
        self.orders.get_mut(internal_order_id).unwrap().replaced_by =
            Some(submit.internal_order_id.clone());
        Ok(OrderRequest::Replace(ReplaceOrderRequest {
            cancel,
            submit,
        }))
    }

    fn next_internal_order_id(&mut self, actor_id: &ActorId, side: Side) -> InternalOrderId {
        let nonce = self.next_nonce;
        self.next_nonce += 1;
        InternalOrderId::from(format!(
            "{}|{}|{}|{}",
            self.strategy_id,
            actor_id,
            side.as_str(),
            nonce
        ))
    }

    /// A replace cancels its parent, so the parent must be cancelable too: a
    /// venue that cancels by venue order ID needs the ack first.
    ///
    /// On a venue that pipelines modifies (the venue capability table), the
    /// new order of a modify can be modified again before the venue answers:
    /// the venue applies the second modify to whichever order the first one
    /// left. Any other order must be resting.
    fn is_replaceable(&self, order: &LiveOrder) -> bool {
        let modifiable = order.is_modifiable()
            || (order.status == OrderStatus::PendingSubmit
                && order.parent_internal_order_id.is_some()
                && order.order_type == OrderType::Limit
                && order.time_in_force == TimeInForce::Gtc
                && self
                    .venue_capabilities_for(&order.instrument)
                    .pipelines_modifies());
        modifiable && self.is_cancelable(order)
    }

    fn is_cancelable(&self, order: &LiveOrder) -> bool {
        order.is_cancelable_with(self.cancel_identifier_for(&order.instrument))
    }

    fn resting_order_ids(
        &self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
    ) -> impl Iterator<Item = &InternalOrderId> {
        let key = RestingOrderIndexKey {
            actor_id: actor_id.clone(),
            instrument: instrument.clone(),
        };
        self.resting_order_ids_by_actor_instrument
            .get(&key)
            .into_iter()
            .flatten()
    }

    fn index_resting_order(&mut self, order: &LiveOrder) {
        if !order.is_resting() {
            return;
        }
        self.add_resting_order_id(
            RestingOrderIndexKey::from_order(order),
            order.internal_order_id.clone(),
        );
    }

    fn add_resting_order_id(
        &mut self,
        key: RestingOrderIndexKey,
        internal_order_id: InternalOrderId,
    ) {
        self.resting_order_ids_by_actor_instrument
            .entry(key)
            .or_default()
            .insert(internal_order_id);
    }

    fn remove_resting_order_id(
        &mut self,
        key: &RestingOrderIndexKey,
        internal_order_id: &InternalOrderId,
    ) {
        if let Some(internal_order_ids) = self.resting_order_ids_by_actor_instrument.get_mut(key) {
            internal_order_ids.remove(internal_order_id);
            if internal_order_ids.is_empty() {
                self.resting_order_ids_by_actor_instrument.remove(key);
            }
        }
    }

    fn apply_resting_index_update(&mut self, update: RestingIndexUpdate) {
        if update.was_open_ioc && !update.is_open_ioc {
            if let Some(ids) = self.open_ioc_ids_by_actor_instrument.get_mut(&update.key) {
                ids.remove(&update.internal_order_id);
                if ids.is_empty() {
                    self.open_ioc_ids_by_actor_instrument.remove(&update.key);
                }
            }
        }
        match (update.was_resting, update.is_resting) {
            (false, true) => self.add_resting_order_id(update.key, update.internal_order_id),
            (true, false) => self.remove_resting_order_id(&update.key, &update.internal_order_id),
            _ => {}
        }
    }
}

impl RestingOrderIndexKey {
    fn from_order(order: &LiveOrder) -> Self {
        Self {
            actor_id: order.actor_id.clone(),
            instrument: order.instrument.clone(),
        }
    }
}

struct RestingIndexUpdate {
    key: RestingOrderIndexKey,
    internal_order_id: InternalOrderId,
    was_resting: bool,
    is_resting: bool,
    was_open_ioc: bool,
    is_open_ioc: bool,
    changed: bool,
}

fn cancel_request(order: &LiveOrder, timestamp: Timestamp) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp,
        internal_order_id: order.internal_order_id.clone(),
        venue_order_id: order.venue_order_id.clone(),
        actor_id: order.actor_id.clone(),
        instrument: order.instrument.clone(),
        side: order.side,
    }
}

/// The terminal statuses an order is pruned from: it ended without filling
/// completely. A `Filled` order is kept.
fn is_pruned_status(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::Canceled | OrderStatus::Rejected | OrderStatus::Expired
    )
}

fn resting_order_from_live_order(order: &LiveOrder) -> RestingOrder {
    RestingOrder {
        internal_order_id: order.internal_order_id.clone(),
        side: order.side,
        price: order.price,
        quantity: order.remaining_quantity,
        status: actor_order_status(order.status),
        parent_internal_order_id: order.parent_internal_order_id.clone(),
    }
}

/// An order's status as actors see it. Actors do not distinguish a cancel
/// sent before the submit's ack from any other pending cancel, nor an order
/// waiting for the fill its cancel was refused for: both are leaving the book
/// and cannot be cancelled again.
pub fn actor_order_status(status: OrderStatus) -> ActorOrderStatus {
    match status {
        OrderStatus::PendingSubmit => ActorOrderStatus::PendingSubmit,
        OrderStatus::Resting => ActorOrderStatus::Resting,
        OrderStatus::Filled => ActorOrderStatus::Filled,
        OrderStatus::PendingCancel
        | OrderStatus::PendingSubmitAndCancel
        | OrderStatus::PendingFill => ActorOrderStatus::PendingCancel,
        OrderStatus::Canceled => ActorOrderStatus::Canceled,
        OrderStatus::Rejected => ActorOrderStatus::Rejected,
        OrderStatus::Expired => ActorOrderStatus::Expired,
    }
}
