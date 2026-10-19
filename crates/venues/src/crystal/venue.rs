mod reconcile;
use super::{
    CrystalCall, CrystalEvent, CrystalMarketParams, CrystalReceipt, CrystalTransport, Result, error,
};
use algo_mm_core::{ClientOrderId, OrderType, Side, TimeInForce, VenueOrderId};
use algo_mm_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, FillLiquidity, ModifyOrderRequest,
    OrderEvent, SubmitOrderRequest,
};
use reconcile::apply;
use std::collections::{BTreeMap, HashMap};

#[derive(Clone)]
pub(super) struct Order {
    cloid: u16,
    side: Side,
    raw_price: u128,
    raw_size: u128,
    remaining: f64,
    live: bool,
    ioc: bool,
}
#[derive(Clone)]
pub(super) enum Action {
    Submit,
    Cancel,
    Modify {
        price: u128,
        size: u128,
        quantity: f64,
    },
}
#[derive(Clone, Default)]
pub(super) struct State {
    orders: BTreeMap<ClientOrderId, Order>,
    pending: HashMap<String, (ClientOrderId, Action)>,
    next_cloid: u16,
}

/// Synchronous submission; confirmation and maker fills arrive through poll.
/// Use a dedicated account with no pre-existing orders. Client IDs are never
/// reused during a session. Crystal cloIds are reused only after confirmation
/// of a terminal state and resolution of all pending actions for that order.
pub struct CrystalExecutionVenue<T> {
    transport: T,
    params: CrystalMarketParams,
    router: String,
    owner: String,
    deposited_balances: bool,
    state: State,
    health: Option<ExecutionError>,
}

impl<T: CrystalTransport> CrystalExecutionVenue<T> {
    pub fn new(
        transport: T,
        params: CrystalMarketParams,
        router: String,
        owner: String,
        deposited_balances: bool,
    ) -> Result<Self> {
        params.validate()?;
        super::abi::address(&router)?;
        super::abi::address(&owner)?;
        Ok(Self {
            transport,
            params,
            router,
            owner,
            deposited_balances,
            state: State {
                next_cloid: 1,
                ..State::default()
            },
            health: None,
        })
    }
    pub fn transport(&self) -> &T {
        &self.transport
    }
    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }
    pub fn market(&self) -> &CrystalMarketParams {
        &self.params
    }

    fn existing(
        &self,
        id: &ClientOrderId,
        venue_id: &Option<VenueOrderId>,
        instrument: &algo_mm_core::InstrumentId,
        side: Side,
    ) -> Result<&Order> {
        if instrument != &self.params.instrument {
            return Err(error("Crystal instrument mismatch"));
        }
        let order = self
            .state
            .orders
            .get(id)
            .ok_or_else(|| error("unknown Crystal client order ID"))?;
        if !order.live || order.ioc || order.side != side {
            return Err(error("Crystal order is not live on this side"));
        }
        if venue_id
            .as_ref()
            .is_some_and(|v| v.as_str() != order.cloid.to_string())
        {
            return Err(error("Crystal venue order ID mismatch"));
        }
        if self
            .state
            .pending
            .values()
            .any(|(pending, _)| pending == id)
        {
            return Err(error("Crystal order already has a pending action"));
        }
        Ok(order)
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
        let mut events = Vec::new();
        for receipt in receipts {
            let mut staged = self.state.clone();
            match apply(
                &mut staged,
                &self.params,
                &self.router,
                &self.owner,
                receipt,
            ) {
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

    fn send(&mut self, id: ClientOrderId, action: Action, call: CrystalCall) -> Result<()> {
        let data = call.encode(&self.params.market_address, self.deposited_balances)?;
        let hash = self.transport.send(data)?;
        if self.state.pending.insert(hash, (id, action)).is_some() {
            self.health = Some(error("duplicate Crystal transaction hash"));
            // The transaction has already been submitted. Do not report a safe
            // rejection to the order manager; check_health stops the runner.
        }
        Ok(())
    }
}

impl<T: CrystalTransport> ExecutionVenue for CrystalExecutionVenue<T> {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<()> {
        self.check_health()?;
        if request.instrument != self.params.instrument {
            return Err(error("Crystal instrument mismatch"));
        }
        if self.state.orders.contains_key(&request.client_order_id) {
            return Err(error("Crystal client order ID cannot be reused"));
        }
        let ioc = request.order_type == OrderType::Ioc || request.time_in_force == TimeInForce::Ioc;
        if ioc && request.post_only {
            return Err(error("IOC cannot be post-only"));
        }
        if !ioc && !request.post_only {
            return Err(error(
                "Crystal GTC requires post_only=true; use IOC for taking liquidity",
            ));
        }
        let price = self.params.raw_price(request.price)?;
        let base = self.params.raw_base(request.quantity)?;
        let cloid = if ioc {
            0
        } else {
            (0..1023)
                .map(|offset| 1 + (self.state.next_cloid - 1 + offset) % 1023)
                .find(|candidate| {
                    !self.state.orders.iter().any(|(id, order)| {
                        order.cloid == *candidate
                            && (order.live
                                || self
                                    .state
                                    .pending
                                    .values()
                                    .any(|(pending, _)| pending == id))
                    })
                })
                .ok_or_else(|| error("all 1023 Crystal client order IDs are in use"))?
        };
        let size = if ioc {
            base
        } else {
            self.params.resting_size(request.side, price, base)?
        };
        let call = if ioc {
            CrystalCall::Ioc {
                side: request.side,
                price,
                base_size: base,
            }
        } else {
            CrystalCall::Limit {
                side: request.side,
                price,
                size,
                cloid,
            }
        };
        self.send(request.client_order_id.clone(), Action::Submit, call)?;
        if !ioc {
            self.state.next_cloid = 1 + cloid % 1023;
        }
        self.state.orders.insert(
            request.client_order_id,
            Order {
                cloid,
                side: request.side,
                raw_price: price,
                raw_size: size,
                remaining: request.quantity,
                live: false,
                ioc,
            },
        );
        Ok(())
    }
    fn cancel(&mut self, request: CancelOrderRequest) -> Result<()> {
        self.check_health()?;
        let cloid = self
            .existing(
                &request.client_order_id,
                &request.venue_order_id,
                &request.instrument,
                request.side,
            )?
            .cloid;
        self.send(
            request.client_order_id,
            Action::Cancel,
            CrystalCall::Cancel { cloid },
        )
    }
    fn modify(&mut self, request: ModifyOrderRequest) -> Result<()> {
        self.check_health()?;
        let cloid = self
            .existing(
                &request.client_order_id,
                &request.venue_order_id,
                &request.instrument,
                request.side,
            )?
            .cloid;
        let price = self.params.raw_price(request.price)?;
        let base = self.params.raw_base(request.quantity)?;
        let size = self.params.resting_size(request.side, price, base)?;
        self.send(
            request.client_order_id,
            Action::Modify {
                price,
                size,
                quantity: request.quantity,
            },
            CrystalCall::Replace { cloid, price, size },
        )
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
