use algo_mm_core::{
    ActorId, ClientOrderId, InstrumentId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId,
};

#[derive(Clone, Debug, PartialEq)]
pub enum OrderRequest {
    Submit(SubmitOrderRequest),
    Modify(ModifyOrderRequest),
    Cancel(CancelOrderRequest),
}

impl OrderRequest {
    pub fn client_order_id(&self) -> &ClientOrderId {
        match self {
            Self::Submit(request) => &request.client_order_id,
            Self::Modify(request) => &request.client_order_id,
            Self::Cancel(request) => &request.client_order_id,
        }
    }

    pub fn side(&self) -> Side {
        match self {
            Self::Submit(request) => request.side,
            Self::Modify(request) => request.side,
            Self::Cancel(request) => request.side,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SubmitOrderRequest {
    pub timestamp: Timestamp,
    pub client_order_id: ClientOrderId,
    pub actor_id: ActorId,
    pub instrument: InstrumentId,
    pub side: Side,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    pub price: f64,
    pub quantity: f64,
    pub post_only: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ModifyOrderRequest {
    pub timestamp: Timestamp,
    pub client_order_id: ClientOrderId,
    pub venue_order_id: Option<VenueOrderId>,
    pub actor_id: ActorId,
    pub instrument: InstrumentId,
    pub side: Side,
    pub price: f64,
    pub quantity: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CancelOrderRequest {
    pub timestamp: Timestamp,
    pub client_order_id: ClientOrderId,
    pub venue_order_id: Option<VenueOrderId>,
    pub actor_id: ActorId,
    pub instrument: InstrumentId,
    pub side: Side,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GenericOrder {
    pub local_order_id: ClientOrderId,
    pub side: Side,
    pub price: f64,
    pub size: f64,
}

impl GenericOrder {
    pub fn new(
        local_order_id: impl Into<ClientOrderId>,
        side: Side,
        price: f64,
        size: f64,
    ) -> Self {
        Self {
            local_order_id: local_order_id.into(),
            side,
            price,
            size,
        }
    }
}

impl From<&SubmitOrderRequest> for GenericOrder {
    fn from(request: &SubmitOrderRequest) -> Self {
        Self::new(
            request.client_order_id.clone(),
            request.side,
            request.price,
            request.quantity,
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct GenericModify {
    pub local_order_id: ClientOrderId,
    pub exchange_order_id: Option<VenueOrderId>,
    pub side: Side,
    pub price: f64,
    pub size: f64,
}

impl GenericModify {
    pub fn new(
        local_order_id: impl Into<ClientOrderId>,
        exchange_order_id: Option<VenueOrderId>,
        side: Side,
        price: f64,
        size: f64,
    ) -> Self {
        Self {
            local_order_id: local_order_id.into(),
            exchange_order_id,
            side,
            price,
            size,
        }
    }
}

impl From<&ModifyOrderRequest> for GenericModify {
    fn from(request: &ModifyOrderRequest) -> Self {
        Self::new(
            request.client_order_id.clone(),
            request.venue_order_id.clone(),
            request.side,
            request.price,
            request.quantity,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenericCancel {
    pub local_order_id: ClientOrderId,
    pub exchange_order_id: Option<VenueOrderId>,
}

impl GenericCancel {
    pub fn new(
        local_order_id: impl Into<ClientOrderId>,
        exchange_order_id: Option<VenueOrderId>,
    ) -> Self {
        Self {
            local_order_id: local_order_id.into(),
            exchange_order_id,
        }
    }
}

impl From<&CancelOrderRequest> for GenericCancel {
    fn from(request: &CancelOrderRequest) -> Self {
        Self::new(
            request.client_order_id.clone(),
            request.venue_order_id.clone(),
        )
    }
}
