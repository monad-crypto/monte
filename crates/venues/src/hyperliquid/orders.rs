//! The order state behind Hyperliquid order entry, with no I/O: requests in,
//! signed websocket `post`s out; venue messages in, order events out.
//!
//! Each order gets a cloid, our 128-bit client order ID, before it is sent:
//! this run's start time in the high 64 bits and a counter in the low 64, so
//! no run reuses one and an update for another run's order is never taken
//! for ours. The venue's `oid` comes from the placement reply or the first
//! order update, and fills name only the `oid`.
//!
//! Requests queue until the session flushes them, then go out as few actions
//! as possible: one `cancelByCloid` for every queued cancel, and one `order`
//! per time in force (post-only orders apart, as the venue prioritizes
//! batches of only them). Each action takes one action nonce and one
//! signature however many orders it carries. It does not spare the address
//! request budget: the venue counts each order in a batch.
//!
//! Three streams speak about an order, in no guaranteed order between them:
//! the placement reply, `orderUpdates`, and `userFills`. So:
//!
//! - an order is accepted by whichever of the reply and an update names its
//!   `oid` first;
//! - an update that ends an order (canceled, or filled) carries how much of
//!   it filled, and the order ends only once its fills add up to that: a
//!   cancel can overtake the last fill's report;
//! - a fill for an `oid` not yet known waits while any placement is
//!   unacknowledged, since it may be that order's; otherwise it is a fill
//!   this strategy did not place, which is fatal.
//!
//! An IOC that matches nothing expires rather than being rejected: the venue
//! calls it a rejection, but it is no fault of the order's.
//!
//! A cancel requested while its order's placement is unacknowledged waits for
//! the acknowledgment, so the cancel can never reach the exchange first and
//! leave the order resting. At most one cancel per order is in flight.
//!
//! A replace is one `batchModify` entry: it names the old order by cloid and
//! gives the new order its own cloid, so the venue cancels the one and rests
//! the other, the order manager's parent and child. It goes out at once, even
//! while the old order's own placement or modify is unanswered: the venue
//! applies it to whichever order holds that cloid when it arrives. A modify
//! that overtakes the placement it names finds no order and is refused, which
//! reads as a rollback that leaves the old order to arrive and rest. A new
//! order the venue refuses after cancelling the old one (`Error placing new
//! order during modify`, such as a post-only order that would cross) leaves
//! the old order's cancel to its own update.

mod modify;
mod replies;
mod settle;

use super::signing::HyperliquidSigner;
use super::units::OrderUnits;
use super::wire::Wire;
use algo_mm_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use algo_mm_execution::{
    CancelOrderRequest, ExecutionError, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

/// Posts awaiting a reply, below the venue's limit of 100 per connection.
pub(crate) const MAX_POSTS_IN_FLIGHT: usize = 64;

/// The venue's reply to a cancel whose order already left the book.
const ORDER_GONE: &str = "never placed, already canceled, or filled";
/// The start of the venue's reply to a post-only order that would cross.
const WOULD_CROSS: &str = "Post only order would have immediately matched";
/// The start of the venue's reply to an IOC that found nothing to match.
const IOC_MISSED: &str = "Order could not immediately match against any resting orders";
/// The start of the venue's reply to a price off its tick (`tickRejected`).
const OFF_TICK: &str = "Price must be divisible by tick size";
/// The start of the venue's reply to an order worth less than its minimum
/// value (`minTradeNtlRejected`).
const BELOW_MINIMUM_VALUE: &str = "Order must have minimum value";
/// The venue's reply to a modify whose old order it does not hold: never
/// placed yet, already cancelled, or filled.
const MODIFY_TARGET_GONE: &str = "Cannot modify canceled or filled order";
/// The start of the venue's reply to a modify whose old order it cancelled
/// but whose new order it refused; the reason follows.
const MODIFY_PLACEMENT_FAILED: &str = "Error placing new order during modify: ";

pub(crate) type Cloid = u128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CancelState {
    None,
    /// Requested while the placement was unacknowledged.
    Deferred,
    /// Waiting for the next flush.
    Queued,
    Sent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EndKind {
    Filled,
    /// By our cancel, or by the venue on its own.
    Cancelled,
}

#[derive(Clone, Copy, Debug)]
struct Ending {
    kind: EndKind,
    /// How much the venue says the order filled before it ended, in lots.
    venue_filled: u64,
    timestamp: Timestamp,
}

#[derive(Debug)]
struct Order {
    internal_order_id: InternalOrderId,
    side: Side,
    tif: &'static str,
    price: String,
    /// In lots.
    quantity: u64,
    submitted_ms: u64,
    oid: Option<u64>,
    /// The placement has had no reply or update yet.
    placing: bool,
    accepted: bool,
    cancel: CancelState,
    /// Filled so far, in lots.
    filled: u64,
    ending: Option<Ending>,
}

/// What a sent post carried, to read its reply by.
#[derive(Debug)]
enum Batch {
    Place(Vec<Cloid>),
    Cancel(Vec<Cloid>),
    /// Each modify's old and new order.
    Modify(Vec<(Cloid, Cloid)>),
}

impl Batch {
    fn len(&self) -> usize {
        match self {
            Self::Place(cloids) | Self::Cancel(cloids) => cloids.len(),
            Self::Modify(pairs) => pairs.len(),
        }
    }
}

/// What to do with a cancel request.
#[derive(Debug, PartialEq)]
pub(crate) enum CancelAction {
    /// Queued for the next flush.
    Queued,
    /// Waits on the placement's acknowledgment, or a cancel already sent.
    Deferred,
    /// Nothing will be sent: the reason for a cancel rejection.
    Refused(RejectReason),
}

pub(crate) struct HyperliquidOrders {
    instrument: InstrumentId,
    units: OrderUnits,
    signer: HyperliquidSigner,
    /// The account traded, lowercase: a fill liquidating it is fatal.
    account: String,
    /// The high 64 bits of every cloid this run issues.
    session: u64,
    next_sequence: u64,
    orders: HashMap<Cloid, Order>,
    cloids: HashMap<InternalOrderId, Cloid>,
    oids: HashMap<u64, Cloid>,
    queued_places: Vec<Cloid>,
    queued_cancels: Vec<Cloid>,
    /// Each queued modify's old and new order.
    queued_modifies: Vec<(Cloid, Cloid)>,
    in_flight: HashMap<u64, Batch>,
    next_post_id: u64,
    /// Trade IDs already counted, so a fill that two streams report (or a
    /// recovery reads again) counts once.
    seen_fills: HashSet<u64>,
    /// Fills for an `oid` not yet known, while a placement is unacknowledged.
    parked_fills: Vec<Value>,
    /// The account's signed position, in lots: as read at startup, then moved
    /// by every fill counted.
    position: i128,
}

impl HyperliquidOrders {
    pub(crate) fn new(
        instrument: InstrumentId,
        units: OrderUnits,
        signer: HyperliquidSigner,
        account: &str,
        now: Timestamp,
    ) -> Self {
        Self {
            instrument,
            units,
            signer,
            account: account.to_ascii_lowercase(),
            session: now,
            next_sequence: 1,
            orders: HashMap::new(),
            cloids: HashMap::new(),
            oids: HashMap::new(),
            queued_places: Vec::new(),
            queued_cancels: Vec::new(),
            queued_modifies: Vec::new(),
            in_flight: HashMap::new(),
            next_post_id: 1,
            seen_fills: HashSet::new(),
            parked_fills: Vec::new(),
            position: 0,
        }
    }

    pub(crate) fn units(&self) -> &OrderUnits {
        &self.units
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        !self.orders.is_empty()
    }

    pub(crate) fn position(&self) -> i128 {
        self.position
    }

    /// Start counting from the account's position as the venue reports it.
    pub(crate) fn set_position(&mut self, position: i128) {
        self.position = position;
    }

    /// Queue `request`, or say why it cannot be sent.
    pub(crate) fn submit(
        &mut self,
        request: &SubmitOrderRequest,
        now: Timestamp,
    ) -> Result<(), RejectReason> {
        let cloid = self.open_order(request, now)?;
        self.queued_places.push(cloid);
        Ok(())
    }

    /// Validate `request` and open it under a new cloid, not yet queued.
    pub(super) fn open_order(
        &mut self,
        request: &SubmitOrderRequest,
        now: Timestamp,
    ) -> Result<Cloid, RejectReason> {
        if request.instrument != self.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "Hyperliquid venue trades {}, not {}",
                self.instrument, request.instrument
            )));
        }
        if self.cloids.contains_key(&request.internal_order_id) {
            return Err(RejectReason::InvalidOrder(format!(
                "duplicate internal order ID {}",
                request.internal_order_id
            )));
        }
        let resting = matches!(
            (request.order_type, request.time_in_force),
            (OrderType::Limit, TimeInForce::Gtc)
        );
        let tif = match (resting, request.post_only) {
            (true, true) => "Alo",
            (true, false) => "Gtc",
            (false, false) => "Ioc",
            (false, true) => {
                return Err(RejectReason::InvalidOrder(
                    "Hyperliquid post-only orders must rest".to_owned(),
                ));
            }
        };
        let price = self
            .units
            .price(request.price)
            .map_err(RejectReason::InvalidPrice)?;
        let quantity = self
            .units
            .quantity(request.quantity)
            .map_err(RejectReason::InvalidSize)?;
        let cloid = (Cloid::from(self.session) << 64) | Cloid::from(self.next_sequence);
        self.next_sequence += 1;
        self.cloids.insert(request.internal_order_id.clone(), cloid);
        self.orders.insert(
            cloid,
            Order {
                internal_order_id: request.internal_order_id.clone(),
                side: request.side,
                tif,
                price,
                quantity,
                submitted_ms: now / 1_000_000,
                oid: None,
                placing: true,
                accepted: false,
                cancel: CancelState::None,
                filled: 0,
                ending: None,
            },
        );
        Ok(cloid)
    }

    pub(crate) fn cancel(&mut self, request: &CancelOrderRequest) -> CancelAction {
        let Some(&cloid) = self.cloids.get(&request.internal_order_id) else {
            return CancelAction::Refused(RejectReason::OrderNotLive(format!(
                "Hyperliquid order {} is not open",
                request.internal_order_id
            )));
        };
        let order = self
            .orders
            .get_mut(&cloid)
            .expect("indexed orders are open");
        match order.cancel {
            CancelState::None if order.placing => {
                order.cancel = CancelState::Deferred;
                CancelAction::Deferred
            }
            CancelState::None => {
                order.cancel = CancelState::Queued;
                self.queued_cancels.push(cloid);
                CancelAction::Queued
            }
            // The cancel already requested decides the outcome.
            CancelState::Deferred | CancelState::Queued | CancelState::Sent => {
                CancelAction::Deferred
            }
        }
    }

    /// Whether a flush has anything to send.
    pub(crate) fn has_queued(&self) -> bool {
        !self.queued_places.is_empty()
            || !self.queued_cancels.is_empty()
            || !self.queued_modifies.is_empty()
    }

    /// Sign the queued requests into websocket posts, cancels first. Requests
    /// past the in-flight limit wait for replies. An error is fatal: the
    /// signer refused to sign.
    pub(crate) fn take_posts(&mut self, now: Timestamp) -> Result<Vec<String>, String> {
        let mut posts = Vec::new();
        let cancels: Vec<Cloid> = std::mem::take(&mut self.queued_cancels)
            .into_iter()
            .filter(|cloid| {
                self.orders
                    .get(cloid)
                    .is_some_and(|order| order.cancel == CancelState::Queued)
            })
            .collect();
        if !cancels.is_empty() {
            if self.in_flight.len() >= MAX_POSTS_IN_FLIGHT {
                self.queued_cancels = cancels;
            } else {
                for cloid in &cancels {
                    self.orders.get_mut(cloid).expect("filtered open").cancel = CancelState::Sent;
                }
                let action = self.cancel_action(&cancels);
                posts.push(self.post(action, Some(Batch::Cancel(cancels)), now)?);
            }
        }
        if let Some(post) = self.modify_post(now)? {
            posts.push(post);
        }
        for tif in ["Alo", "Gtc", "Ioc"] {
            if self.in_flight.len() >= MAX_POSTS_IN_FLIGHT {
                break;
            }
            let (batch, rest): (Vec<Cloid>, Vec<Cloid>) = std::mem::take(&mut self.queued_places)
                .into_iter()
                .filter(|cloid| self.orders.contains_key(cloid))
                .partition(|cloid| self.orders[cloid].tif == tif);
            self.queued_places = rest;
            if batch.is_empty() {
                continue;
            }
            let orders = batch.iter().map(|cloid| self.order_wire(*cloid)).collect();
            let action = Wire::Map(vec![
                ("type", Wire::str("order")),
                ("orders", Wire::Array(orders)),
                ("grouping", Wire::str("na")),
            ]);
            posts.push(self.post(action, Some(Batch::Place(batch)), now)?);
        }
        Ok(posts)
    }

    fn order_wire(&self, cloid: Cloid) -> Wire {
        let order = &self.orders[&cloid];
        Wire::Map(vec![
            ("a", Wire::UInt(u64::from(self.units.asset))),
            ("b", Wire::Bool(order.side == Side::Buy)),
            ("p", Wire::str(order.price.clone())),
            ("s", Wire::str(self.units.quantity_text(order.quantity))),
            ("r", Wire::Bool(false)),
            (
                "t",
                Wire::Map(vec![(
                    "limit",
                    Wire::Map(vec![("tif", Wire::str(order.tif))]),
                )]),
            ),
            ("c", Wire::Str(cloid_text(cloid))),
        ])
    }

    fn cancel_action(&self, cloids: &[Cloid]) -> Wire {
        let cancels = cloids
            .iter()
            .map(|cloid| {
                Wire::Map(vec![
                    ("asset", Wire::UInt(u64::from(self.units.asset))),
                    ("cloid", Wire::Str(cloid_text(*cloid))),
                ])
            })
            .collect();
        Wire::Map(vec![
            ("type", Wire::str("cancelByCloid")),
            ("cancels", Wire::Array(cancels)),
        ])
    }

    /// Sign `action` as a websocket post, remembering what it carried if its
    /// reply is to be read here.
    fn post(
        &mut self,
        action: Wire,
        batch: Option<Batch>,
        now: Timestamp,
    ) -> Result<String, String> {
        let signed = self.signer.sign(action, now / 1_000_000)?;
        let id = self.next_post_id;
        self.next_post_id += 1;
        if let Some(batch) = batch {
            self.in_flight.insert(id, batch);
        }
        Ok(post_message(id, signed.payload()))
    }

    /// The body of a POST to `/exchange` carrying `action`, signed now.
    pub(crate) fn exchange_body(&mut self, action: Wire, now: Timestamp) -> Result<String, String> {
        Ok(self
            .signer
            .sign(action, now / 1_000_000)?
            .payload()
            .to_json())
    }

    /// Apply one message from the websocket. An error is fatal: the venue did
    /// something this state cannot account for, such as filling an order this
    /// strategy did not place.
    pub(crate) fn on_message(
        &mut self,
        message: &Value,
        now: Timestamp,
    ) -> Result<Vec<OrderEvent>, ExecutionError> {
        let mut events = Vec::new();
        let data = &message["data"];
        match message["channel"].as_str() {
            Some("post") => self.on_post(data, now, &mut events)?,
            Some("orderUpdates") => {
                for update in data.as_array().into_iter().flatten() {
                    self.on_order_update(update, &mut events)?;
                }
            }
            // The snapshot on subscribing repeats fills from before this
            // session; recovery reads the ones it missed itself.
            Some("userFills") if data["isSnapshot"] != true => {
                for fill in data["fills"].as_array().into_iter().flatten() {
                    self.apply_fill(fill, &mut events)?;
                }
            }
            Some("error") => {
                return Err(fatal(format!("Hyperliquid websocket error: {data}")));
            }
            _ => {}
        }
        self.check_parked_fills()?;
        Ok(events)
    }

    /// The venue has the order, as `oid`: accept it, release a cancel waiting
    /// on the placement, and count fills that waited for its `oid`.
    fn acknowledge(
        &mut self,
        cloid: Cloid,
        oid: u64,
        timestamp: Timestamp,
        events: &mut Vec<OrderEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(order) = self.orders.get_mut(&cloid) else {
            return Ok(());
        };
        match order.oid {
            None => {
                order.oid = Some(oid);
                self.oids.insert(oid, cloid);
            }
            Some(known) if known != oid => {
                return Err(fatal(format!(
                    "Hyperliquid reported order {} as oid {oid} after {known}",
                    order.internal_order_id
                )));
            }
            Some(_) => {}
        }
        if !order.accepted {
            order.accepted = true;
            events.push(OrderEvent::Accepted {
                timestamp,
                internal_order_id: order.internal_order_id.clone(),
                venue_order_id: oid.to_string().into(),
                transaction_hash: None,
            });
        }
        if order.placing {
            order.placing = false;
            if order.cancel == CancelState::Deferred {
                order.cancel = CancelState::Queued;
                self.queued_cancels.push(cloid);
            }
        }
        let (waiting, rest): (Vec<Value>, Vec<Value>) = std::mem::take(&mut self.parked_fills)
            .into_iter()
            .partition(|fill| fill["oid"].as_u64() == Some(oid));
        self.parked_fills = rest;
        for fill in &waiting {
            self.apply_fill(fill, events)?;
        }
        Ok(())
    }

    /// The venue refused the placement.
    fn reject(
        &mut self,
        cloid: Cloid,
        reason: &str,
        timestamp: Timestamp,
        events: &mut Vec<OrderEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(order) = self.orders.get(&cloid) else {
            return Ok(());
        };
        if order.accepted {
            return Err(fatal(format!(
                "Hyperliquid rejected order {} after accepting it: {reason}",
                order.internal_order_id
            )));
        }
        let order = self.remove(cloid);
        let text = format!("Hyperliquid: {reason}");
        let reason = if reason.starts_with(WOULD_CROSS) || reason == "badAloPxRejected" {
            RejectReason::PostOnlyWouldCross("post-only order would have crossed".to_owned())
        } else if reason.starts_with(OFF_TICK) || reason == "tickRejected" {
            // The same order fails the same way every time, so these count
            // as local checks and stop a strategy that keeps sending them.
            RejectReason::InvalidPrice(text)
        } else if reason.starts_with(BELOW_MINIMUM_VALUE) || reason == "minTradeNtlRejected" {
            RejectReason::BelowMinimumValue(text)
        } else {
            // Insufficient margin, a rate limit, or any other refusal.
            RejectReason::VenueError(text)
        };
        events.push(OrderEvent::Rejected {
            timestamp,
            internal_order_id: order.internal_order_id,
            reason,
            transaction_hash: None,
        });
        Ok(())
    }

    /// One `orderUpdates` entry, or the `order` of an `orderStatus` reply,
    /// which has the same shape.
    fn on_order_update(
        &mut self,
        update: &Value,
        events: &mut Vec<OrderEvent>,
    ) -> Result<(), ExecutionError> {
        let order = &update["order"];
        if order["coin"].as_str() != Some(self.units.coin.as_str()) {
            return Ok(());
        }
        let Some(cloid) = order["cloid"].as_str().and_then(parse_cloid) else {
            return Ok(());
        };
        if !self.orders.contains_key(&cloid) {
            // Another run's order, or one of ours that has ended.
            return Ok(());
        }
        let status = update["status"].as_str().unwrap_or_default();
        let timestamp = update["statusTimestamp"]
            .as_u64()
            .map_or(0, |ms| ms * 1_000_000);
        let Some(oid) = order["oid"].as_u64() else {
            return Err(fatal(format!(
                "Hyperliquid order update without oid: {update}"
            )));
        };
        let kind = match status {
            "open" => return self.acknowledge(cloid, oid, timestamp, events),
            "filled" => EndKind::Filled,
            "liquidatedCanceled" => {
                return Err(fatal(format!(
                    "Hyperliquid cancelled an order in a liquidation: {update}"
                )));
            }
            // An IOC that found nothing to match expires; it is no reject.
            "canceled" | "scheduledCancel" | "iocCancelRejected" => EndKind::Cancelled,
            status if status.ends_with("Canceled") => EndKind::Cancelled,
            status if status == "rejected" || status.ends_with("Rejected") => {
                return self.reject(cloid, status, timestamp, events);
            }
            // Trigger orders only.
            _ => return Ok(()),
        };
        let lots = |field: &str| {
            order[field]
                .as_str()
                .ok_or_else(|| format!("no {field}"))
                .and_then(|text| self.units.reported_quantity(text))
                .map_err(|error| fatal(format!("Hyperliquid order update {error}: {update}")))
        };
        let (original, remaining) = (lots("origSz")?, lots("sz")?);
        let quantity = self.orders[&cloid].quantity;
        if original != quantity || remaining > original {
            return Err(fatal(format!(
                "Hyperliquid order update does not match the order's size {}: {update}",
                self.units.quantity_text(quantity)
            )));
        }
        self.acknowledge(cloid, oid, timestamp, events)?;
        if let Some(order) = self.orders.get_mut(&cloid) {
            order.ending = Some(Ending {
                kind,
                venue_filled: original - remaining,
                timestamp,
            });
        }
        self.try_finish(cloid, events)
    }

    /// End an order the venue has ended, once its fills add up to what the
    /// venue says it filled.
    fn try_finish(
        &mut self,
        cloid: Cloid,
        events: &mut Vec<OrderEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(order) = self.orders.get(&cloid) else {
            return Ok(());
        };
        let Some(ending) = order.ending else {
            return Ok(());
        };
        if order.filled < ending.venue_filled {
            return Ok(());
        }
        if order.filled > ending.venue_filled {
            return Err(fatal(format!(
                "Hyperliquid says order {} filled {}, but its fills add up to {}",
                order.internal_order_id,
                self.units.quantity_text(ending.venue_filled),
                self.units.quantity_text(order.filled)
            )));
        }
        let requested = order.cancel != CancelState::None;
        let order = self.remove(cloid);
        match ending.kind {
            // The fills ended it.
            EndKind::Filled if order.filled == order.quantity => {}
            EndKind::Filled => {
                return Err(fatal(format!(
                    "Hyperliquid says order {} filled, but only {} of {} did",
                    order.internal_order_id,
                    self.units.quantity_text(order.filled),
                    self.units.quantity_text(order.quantity)
                )));
            }
            // Anything we did not ask for, such as self-trade prevention or
            // margin, left the book on the venue's own.
            EndKind::Cancelled => events.push(if requested {
                OrderEvent::CancelAccepted {
                    timestamp: ending.timestamp,
                    internal_order_id: order.internal_order_id,
                    transaction_hash: None,
                }
            } else {
                OrderEvent::Expired {
                    timestamp: ending.timestamp,
                    internal_order_id: order.internal_order_id,
                    transaction_hash: None,
                }
            }),
        }
        Ok(())
    }

    /// Count one fill, from `userFills` or the fill history.
    fn apply_fill(
        &mut self,
        fill: &Value,
        events: &mut Vec<OrderEvent>,
    ) -> Result<(), ExecutionError> {
        // A fill against someone else's liquidation, such as one that took a
        // resting quote, names that user and is an ordinary fill.
        if let Some(liquidation) = fill.get("liquidation").filter(|value| !value.is_null())
            && liquidation["liquidatedUser"]
                .as_str()
                .is_none_or(|user| user.eq_ignore_ascii_case(&self.account))
        {
            return Err(fatal(format!("Hyperliquid liquidated the account: {fill}")));
        }
        if fill["coin"].as_str() != Some(self.units.coin.as_str()) {
            return Ok(());
        }
        let Some(tid) = fill["tid"].as_u64() else {
            return Err(fatal(format!("Hyperliquid fill without tid: {fill}")));
        };
        if self.seen_fills.contains(&tid) {
            return Ok(());
        }
        let Some(&cloid) = fill["oid"].as_u64().and_then(|oid| self.oids.get(&oid)) else {
            if self.orders.values().any(|order| order.oid.is_none()) {
                self.parked_fills.push(fill.clone());
                return Ok(());
            }
            return Err(fatal(format!(
                "Hyperliquid filled an order this strategy did not place: {fill}"
            )));
        };
        let order = self
            .orders
            .get_mut(&cloid)
            .expect("indexed orders are open");
        let side = match fill["side"].as_str() {
            Some("B") => Side::Buy,
            Some("A") => Side::Sell,
            _ => return Err(fatal(format!("Hyperliquid fill without a side: {fill}"))),
        };
        if side != order.side {
            return Err(fatal(format!(
                "Hyperliquid fill side does not match order {}: {fill}",
                order.internal_order_id
            )));
        }
        let lots = fill["sz"]
            .as_str()
            .ok_or_else(|| "no sz".to_owned())
            .and_then(|text| self.units.reported_quantity(text))
            .map_err(|error| fatal(format!("Hyperliquid fill {error}: {fill}")))?;
        order.filled += lots;
        if order.filled > order.quantity {
            return Err(fatal(format!(
                "Hyperliquid filled order {} past its size: {fill}",
                order.internal_order_id
            )));
        }
        self.seen_fills.insert(tid);
        self.position += match side {
            Side::Buy => i128::from(lots),
            Side::Sell => -i128::from(lots),
        };
        events.push(OrderEvent::Filled {
            timestamp: fill["time"].as_u64().map_or(0, |ms| ms * 1_000_000),
            internal_order_id: order.internal_order_id.clone(),
            fill_id: tid.to_string(),
            liquidity: match fill["crossed"].as_bool() {
                Some(true) => FillLiquidity::Aggressive,
                Some(false) => FillLiquidity::Passive,
                None => FillLiquidity::Unknown,
            },
            side,
            price: decimal(fill, "px")?,
            quantity: decimal(fill, "sz")?,
            // Negative for a maker rebate.
            fee_quote: decimal(fill, "fee")?,
            transaction_hash: None,
            left_book: false,
        });
        if order.filled == order.quantity {
            self.remove(cloid);
            return Ok(());
        }
        self.try_finish(cloid, events)
    }

    /// A fill can wait for its `oid` only while some placement has none yet.
    fn check_parked_fills(&self) -> Result<(), ExecutionError> {
        match self.parked_fills.first() {
            Some(fill) if !self.orders.values().any(|order| order.oid.is_none()) => Err(fatal(
                format!("Hyperliquid filled an order this strategy did not place: {fill}"),
            )),
            _ => Ok(()),
        }
    }

    fn remove(&mut self, cloid: Cloid) -> Order {
        let order = self.orders.remove(&cloid).expect("removed orders are open");
        self.cloids.remove(&order.internal_order_id);
        if let Some(oid) = order.oid {
            self.oids.remove(&oid);
        }
        order
    }
}

/// A websocket post of a signed action.
fn post_message(id: u64, payload: Wire) -> String {
    Wire::Map(vec![
        ("method", Wire::str("post")),
        ("id", Wire::UInt(id)),
        (
            "request",
            Wire::Map(vec![("type", Wire::str("action")), ("payload", payload)]),
        ),
    ])
    .to_json()
}

pub(crate) fn cloid_text(cloid: Cloid) -> String {
    format!("0x{cloid:032x}")
}

fn parse_cloid(text: &str) -> Option<Cloid> {
    let digits = text.strip_prefix("0x")?;
    (digits.len() == 32)
        .then(|| Cloid::from_str_radix(digits, 16).ok())
        .flatten()
}

/// A venue message's text: the string itself, or the JSON of anything else.
fn text(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned)
}

fn decimal(fill: &Value, field: &str) -> Result<f64, ExecutionError> {
    fill[field]
        .as_str()
        .and_then(|text| text.parse::<f64>().ok())
        .filter(|value| value.is_finite())
        .ok_or_else(|| fatal(format!("Hyperliquid fill has no valid {field}: {fill}")))
}

fn fatal(message: String) -> ExecutionError {
    ExecutionError::new(message)
}
