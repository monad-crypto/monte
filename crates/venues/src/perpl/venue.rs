mod forwarding;
mod reconcile;
use super::{
    ChainReceipt, ChainTransport, PerplCall, PerplMarketParams, Result, error, invalid_order,
    not_live,
};
use crate::worker::VenueEvent;
use algo_mm_core::{InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId};
use algo_mm_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest, TimedActionLifecycle,
};
pub(super) use forwarding::Forwarding;
use reconcile::apply;
use std::collections::{BTreeMap, HashMap, HashSet};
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
    /// The request's `orderDescId`, which its log echoes: for a forwarded
    /// request, its request ID (0 until it is sent).
    desc_id: u64,
    call: PerplCall,
    /// The last block a forwarded request may execute in.
    last_block: Option<u64>,
    /// A forwarded request already resent once under a new request ID.
    retried: bool,
}

#[derive(Clone, Default)]
pub(super) struct State {
    orders: BTreeMap<InternalOrderId, Order>,
    pending: HashMap<String, Pending>,
    /// Forwarded requests the API reported failed, already rejected, by
    /// request ID, until polling loads their last block. The API also reports
    /// a request that executed on chain and failed there, such as a change of
    /// an order a fill took first, so its request log can still arrive.
    refused: HashMap<u64, Pending>,
    /// Forwarded requests rejected as not sent once polling loaded their last
    /// block, by request ID. The forwarder can still put one on chain after
    /// that block; the exchange then refuses it as `ExceedsLastExecutionBlock`
    /// and it changes nothing. Only requests that expire are kept, so the set
    /// stays small.
    expired: HashSet<u64>,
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
    /// Requests go through Perpl's order forwarding rather than this
    /// account's own transactions.
    forwarding: Option<Box<Forwarding>>,
    /// Cancels whatever the account rests on the perpetual, once, after a
    /// fatal error (see [`Self::sweep_after_fatal`]).
    fatal_sweep: Option<FatalSweep<T>>,
}

/// How a venue cancels the account's resting orders after a fatal error:
/// the startup cancels, through its own transactions or the forwarder.
pub(super) type FatalSweep<T> =
    Box<dyn FnOnce(&mut PerplExecutionVenue<T>) -> Result<usize> + Send>;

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
            forwarding: None,
            fatal_sweep: None,
        })
    }

    /// Cancel the account's resting orders with `sweep` after a fatal error.
    pub(super) fn with_fatal_sweep(mut self, sweep: FatalSweep<T>) -> Self {
        self.fatal_sweep = Some(sweep);
        self
    }

    /// After a fatal error, cancel whatever the account rests on the
    /// perpetual and confirm none is left, as startup does. The venue's own
    /// state cannot be trusted by then, so this reads the account rather than
    /// cancelling the orders it knows of; that also takes a change or
    /// placement that landed after the error. Runs once; `None` when the
    /// venue has no sweep or has already run it.
    pub fn sweep_after_fatal(&mut self) -> Result<Option<usize>> {
        let Some(sweep) = self.fatal_sweep.take() else {
            return Ok(None);
        };
        sweep(self).map(Some)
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
        Ok(self
            .try_poll_timed()?
            .into_iter()
            .map(|event| event.event)
            .collect())
    }

    /// [`Self::try_poll`], each event with the venue's time where it has
    /// one: the block's, for what a receipt shows. Refusals before the chain
    /// and orders settled off the API's reports are on our clock.
    pub(crate) fn try_poll_timed(&mut self) -> Result<Vec<VenueEvent>> {
        if self.health.is_some() {
            return Ok(Vec::new());
        }
        // The chain first: a failed poll returns before the API's reports are
        // taken, so they stay queued for the next poll rather than being
        // settled with their events dropped.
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
                    events.extend(new.into_iter().map(VenueEvent::venue));
                }
                Err(e) => {
                    self.health = Some(e);
                    break;
                }
            }
        }
        // Then refusals before the chain and the API's order IDs, which
        // settling waiting cancels and changes needs. A request the chain
        // already settled ignores its refusal.
        if self.health.is_none() {
            events.extend(
                self.apply_forward_reports()
                    .into_iter()
                    .map(VenueEvent::local),
            );
        }
        if self.health.is_none() {
            events.extend(self.settle_forwarded().into_iter().map(VenueEvent::local));
        }
        Ok(events)
    }

    /// When each sent action's call started and returned, for the strategy's
    /// action records. A replace is timed under its new order.
    pub fn take_action_timings(&mut self) -> Vec<TimedActionLifecycle> {
        self.collect_timings();
        self.time_abandoned_waits();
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
        if self.forwarding.is_some() {
            return self.forward(Pending {
                id,
                action,
                desc_id: 0,
                call,
                last_block: None,
                retried: false,
            });
        }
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
            call,
            last_block: None,
            retried: false,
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
        if self.health.is_none() {
            self.health = self.forwarding.as_ref().and_then(|f| f.fault());
        }
        self.health.clone().map_or(Ok(()), Err)
    }
}

/// What reconciling a receipt needs from the venue besides its state.
impl<T> PerplExecutionVenue<T> {
    fn context(&self) -> reconcile::Context<'_> {
        static NONE: std::sync::OnceLock<std::collections::HashSet<u64>> =
            std::sync::OnceLock::new();
        reconcile::Context {
            params: &self.params,
            exchange: &self.exchange,
            account_id: self.account_id,
            forwarded: self.forwarding.is_some(),
            startup_desc_ids: self.forwarding.as_ref().map_or_else(
                || NONE.get_or_init(Default::default),
                |f| f.startup_desc_ids(),
            ),
        }
    }
}
