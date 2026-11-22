mod reconcile;
use super::{
    ChainReceipt, ChainTransport, PerplCall, PerplMarketParams, Result, error, invalid_order,
    not_live,
};
use algo_mm_core::{InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId};
use algo_mm_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest, TimedActionLifecycle,
};
use reconcile::apply;
use std::collections::{BTreeMap, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub(super) struct Order {
    side: Side,
    /// The exchange's order ID, once the order rests. A change keeps it, so
    /// the parent and its replacement share one.
    order_id: Option<u64>,
    raw_price: u128,
    /// The lot still resting, in raw units.
    raw_lot: u128,
    remaining: f64,
    live: bool,
    ioc: bool,
}

/// What a pending transaction does to the order it is keyed by. A replace is
/// keyed by the new order, which takes over the parent's order ID once the
/// change lands.
#[derive(Clone)]
pub(super) enum Action {
    Submit,
    Cancel,
    Replace { parent: InternalOrderId },
}

#[derive(Clone)]
pub(super) struct Pending {
    id: InternalOrderId,
    action: Action,
    /// The request's `orderDescId`, which its log echoes.
    desc_id: u64,
}

#[derive(Clone, Default)]
pub(super) struct State {
    orders: BTreeMap<InternalOrderId, Order>,
    pending: HashMap<String, Pending>,
}

/// Perpl order entry for one perpetual on one account.
///
/// Each request is its own transaction: `execOrders` with one order that
/// logs, rather than reverts, when it fails. Submission returns once the
/// transaction is sent; its receipt, and other users' fills of this account's
/// orders, arrive through poll.
///
/// Use a dedicated account with no resting orders. Internal order IDs are never
/// reused during a session. The exchange numbers resting orders itself and
/// reuses a number once its order leaves the book, so an order is only ever
/// found by number while it rests.
///
/// A replace changes the resting order in place: the parent and its
/// replacement share the exchange's order ID, but only one of them is live at
/// a time. The parent is live until the change's receipt is applied, so a fill
/// confirmed before it belongs to the parent and one after it to the
/// replacement.
pub struct PerplExecutionVenue<T> {
    transport: T,
    params: PerplMarketParams,
    exchange: String,
    account_id: u64,
    leverage_hdths: u128,
    state: State,
    /// The next request's `orderDescId`: milliseconds since the epoch when the
    /// venue started, then one more per request, so a restart does not repeat
    /// one.
    next_desc_id: u64,
    health: Option<ExecutionError>,
    /// Send times not yet taken, keyed by the order each action is for.
    timings: Vec<TimedActionLifecycle>,
}

impl<T: ChainTransport> PerplExecutionVenue<T> {
    /// `account_id` is the exchange account the transport's signer owns;
    /// orders use `leverage_hdths`, the leverage in hundredths.
    pub fn new(
        transport: T,
        params: PerplMarketParams,
        exchange: String,
        account_id: u64,
        leverage_hdths: u128,
    ) -> Result<Self> {
        params.validate()?;
        crate::evm::hex::parse_contract_address(&exchange)?;
        if account_id == 0 || leverage_hdths == 0 {
            return Err(error("Perpl venue needs an account and a leverage"));
        }
        let next_desc_id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(1, |since| since.as_millis() as u64);
        Ok(Self {
            transport,
            params,
            exchange,
            account_id,
            leverage_hdths,
            state: State::default(),
            next_desc_id,
            health: None,
            timings: Vec::new(),
        })
    }
    pub fn transport(&self) -> &T {
        &self.transport
    }
    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }
    pub fn market(&self) -> &PerplMarketParams {
        &self.params
    }

    fn has_pending(&self, id: &InternalOrderId) -> bool {
        self.state.pending.values().any(|pending| {
            &pending.id == id
                || matches!(&pending.action, Action::Replace { parent } if parent == id)
        })
    }

    /// The order was resting and has since left the book (filled, cancelled,
    /// or removed) with nothing pending for it: a confirmed terminal state the
    /// strategy may not have seen yet.
    pub fn has_left_book(&self, id: &InternalOrderId) -> bool {
        self.state
            .orders
            .get(id)
            .is_some_and(|order| !order.live && !order.ioc && !self.has_pending(id))
    }

    /// The resting order a cancel or replace names, and its exchange order ID.
    fn existing(
        &self,
        id: &InternalOrderId,
        venue_id: &Option<VenueOrderId>,
        instrument: &algo_mm_core::InstrumentId,
        side: Side,
    ) -> Result<u64> {
        if instrument != &self.params.instrument {
            return Err(invalid_order("Perpl instrument mismatch"));
        }
        let order = self
            .state
            .orders
            .get(id)
            .ok_or_else(|| invalid_order("unknown internal order ID"))?;
        let order_id = order
            .order_id
            .filter(|_| order.live && !order.ioc && order.side == side)
            .ok_or_else(|| not_live("Perpl order is not resting on this side"))?;
        if venue_id
            .as_ref()
            .is_some_and(|v| v.as_str() != order_id.to_string())
        {
            return Err(invalid_order("Perpl venue order ID mismatch"));
        }
        if self.has_pending(id) {
            return Err(invalid_order("Perpl order already has a pending action"));
        }
        Ok(order_id)
    }

    /// Poll without treating a transport failure as fatal.
    ///
    /// The transport leaves its block cursor in place when a poll fails, so
    /// the next poll rereads the same blocks; the caller decides how many
    /// failures in a row to tolerate. A receipt that cannot be reconciled still
    /// stops the venue, since its state can no longer be trusted.
    pub fn try_poll(&mut self) -> Result<Vec<OrderEvent>> {
        if self.health.is_some() {
            return Ok(Vec::new());
        }
        let receipts = self.transport.poll()?;
        // Before the receipts are applied: applying one forgets which order
        // its transaction was for.
        self.collect_timings();
        let mut events = Vec::new();
        for receipt in receipts {
            let mut staged = self.state.clone();
            match apply(&mut staged, &self.context(), receipt) {
                Ok(new) => {
                    self.state = staged;
                    events.extend(new);
                }
                Err(e) => {
                    self.health = Some(e);
                    break;
                }
            }
        }
        Ok(events)
    }

    /// When each sent action's call started and returned, for the strategy's
    /// action records. A replace is timed under its new order.
    pub fn take_action_timings(&mut self) -> Vec<TimedActionLifecycle> {
        self.collect_timings();
        std::mem::take(&mut self.timings)
    }

    fn collect_timings(&mut self) {
        for (hash, timing) in self.transport.send_timings() {
            if let Some(pending) = self.state.pending.get(&hash) {
                self.timings
                    .push(TimedActionLifecycle::new(pending.id.clone(), timing));
            }
        }
    }

    fn send(&mut self, id: InternalOrderId, action: Action, call: PerplCall) -> Result<()> {
        let desc_id = self.next_desc_id;
        let data = call.encode(self.params.perp_id, desc_id, self.leverage_hdths);
        // A send that fails (fetching the nonce, signing) leaves nothing on
        // chain; one that stops sending faults the transport, which
        // check_health reports.
        let hash = self
            .transport
            .send(data, call.gas_limit())
            .map_err(|error| error.rejecting_as(RejectReason::NotSent))?;
        self.next_desc_id += 1;
        let pending = Pending {
            id,
            action,
            desc_id,
        };
        if self.state.pending.insert(hash, pending).is_some() {
            self.health = Some(error("duplicate Perpl transaction hash"));
            // The transaction has already been submitted. Do not report a safe
            // rejection to the order manager; check_health stops the runner.
        }
        Ok(())
    }
}

impl<T: ChainTransport> ExecutionVenue for PerplExecutionVenue<T> {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<()> {
        self.check_health()?;
        if request.instrument != self.params.instrument {
            return Err(invalid_order("Perpl instrument mismatch"));
        }
        if self.state.orders.contains_key(&request.internal_order_id) {
            return Err(invalid_order("internal order ID cannot be reused"));
        }
        let ioc = request.order_type == OrderType::Ioc || request.time_in_force == TimeInForce::Ioc;
        if ioc && request.post_only {
            return Err(invalid_order("IOC cannot be post-only"));
        }
        if !ioc && !request.post_only {
            return Err(invalid_order(
                "Perpl GTC requires post_only=true; use IOC for taking liquidity",
            ));
        }
        let price = self
            .params
            .raw_price(request.price)
            .map_err(|error| error.rejecting_as(RejectReason::InvalidPrice))?;
        let lot = self
            .params
            .raw_lot(request.quantity)
            .map_err(|error| error.rejecting_as(RejectReason::InvalidSize))?;
        let side = request.side;
        let call = if ioc {
            PerplCall::Ioc { side, price, lot }
        } else {
            PerplCall::Place { side, price, lot }
        };
        self.send(request.internal_order_id.clone(), Action::Submit, call)?;
        self.state.orders.insert(
            request.internal_order_id,
            Order {
                side,
                order_id: None,
                raw_price: price,
                raw_lot: lot,
                remaining: request.quantity,
                live: false,
                ioc,
            },
        );
        Ok(())
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<()> {
        self.check_health()?;
        let order_id = self.existing(
            &request.internal_order_id,
            &request.venue_order_id,
            &request.instrument,
            request.side,
        )?;
        self.send(
            request.internal_order_id,
            Action::Cancel,
            PerplCall::Cancel { order_id },
        )
    }

    /// One `Change` request: the exchange moves the parent to the new price
    /// and size under the same order ID, or leaves it as it was.
    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<()> {
        self.check_health()?;
        let ReplaceOrderRequest { cancel, submit } = request;
        if submit.instrument != self.params.instrument {
            return Err(invalid_order("Perpl instrument mismatch"));
        }
        if self.state.orders.contains_key(&submit.internal_order_id) {
            return Err(invalid_order("internal order ID cannot be reused"));
        }
        if submit.side != cancel.side
            || submit.order_type != OrderType::Limit
            || submit.time_in_force != TimeInForce::Gtc
            || !submit.post_only
        {
            return Err(invalid_order(
                "Perpl replaces a resting order with a post-only GTC limit on the same side",
            ));
        }
        let order_id = self.existing(
            &cancel.internal_order_id,
            &cancel.venue_order_id,
            &cancel.instrument,
            cancel.side,
        )?;
        let price = self
            .params
            .raw_price(submit.price)
            .map_err(|error| error.rejecting_as(RejectReason::InvalidPrice))?;
        let lot = self
            .params
            .raw_lot(submit.quantity)
            .map_err(|error| error.rejecting_as(RejectReason::InvalidSize))?;
        self.send(
            submit.internal_order_id.clone(),
            Action::Replace {
                parent: cancel.internal_order_id,
            },
            PerplCall::Change {
                order_id,
                price,
                lot,
            },
        )?;
        self.state.orders.insert(
            submit.internal_order_id,
            Order {
                side: submit.side,
                order_id: Some(order_id),
                raw_price: price,
                raw_lot: lot,
                remaining: submit.quantity,
                live: false,
                ioc: false,
            },
        );
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        match self.try_poll() {
            Ok(events) => events,
            Err(error) => {
                self.health = Some(error);
                Vec::new()
            }
        }
    }

    fn check_health(&mut self) -> Result<()> {
        if self.health.is_none() {
            self.health = self.transport.fault();
        }
        self.health.clone().map_or(Ok(()), Err)
    }
}

/// What reconciling a receipt needs from the venue besides its state.
impl<T> PerplExecutionVenue<T> {
    fn context(&self) -> reconcile::Context<'_> {
        reconcile::Context {
            params: &self.params,
            exchange: &self.exchange,
            account_id: self.account_id,
        }
    }
}
