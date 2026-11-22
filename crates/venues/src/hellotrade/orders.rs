//! The order state behind HelloTrade order entry, with no I/O: requests in,
//! signed websocket messages out; venue messages in, order events out.
//!
//! Each order gets a trader order ID, our ID that the venue echoes on every
//! reply and execution report, and that cancels can name before the venue has
//! assigned its own order ID. It is the only key this state uses.
//!
//! Execution reports, not request replies, drive the order's state, because
//! they arrive in order on one stream: `Add` (or a first fill) accepts it,
//! `Executed` fills it, and `Cancelled` ends it. A post-only order that would
//! cross is cancelled before it is ever added; that is reported as a
//! rejection, as the exchange simulator and the other venues report it.
//!
//! At most one request per order is in flight, so an error reply, which names
//! only the trader order ID, is never ambiguous: a cancel requested before
//! the venue has processed the order's placement (its reply or any execution
//! report for it) waits until it has.
//!
//! Each order also counts what it has filled, and the state counts the
//! account's position, so that after a lost connection the venue's order
//! history and account can settle what the missed reports would have said.

mod settle;

use super::instrument::OrderUnits;
use super::signing::{HelloTradeSigner, NonceClock, OrderFields};
use algo_mm_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use algo_mm_execution::{
    CancelOrderRequest, ExecutionError, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;

/// Signed deadlines, in seconds from now. The venue's minimums are 7 days for
/// resting orders, and 1 hour for immediate orders, cancels, and leverage
/// updates.
const RESTING_DEADLINE_SECS: u64 = 30 * 86_400;
const IMMEDIATE_DEADLINE_SECS: u64 = 2 * 3_600;
const CANCEL_DEADLINE_SECS: u64 = 2 * 3_600;
const LEVERAGE_DEADLINE_SECS: u64 = 2 * 3_600;
/// Authentication and mass cancels only need to survive the round trip.
const SIMPLE_DEADLINE_SECS: u64 = 300;

/// Trader order IDs count centiseconds from 2026-01-01 UTC, so a restarted
/// strategy never reuses one: the venue refuses a reused ID, and fits them in
/// 36 bits (21 years). One order per centisecond is far above the venue's
/// request rate, so the counter cannot run ahead of the clock.
const TRADER_ORDER_ID_EPOCH_SECS: u64 = 1_767_225_600;
const MAX_TRADER_ORDER_ID: u64 = (1 << 36) - 1;

/// The venue's code for a cancel or replace whose order already left the book.
const ORDER_NOT_FOUND: i64 = 4041;

/// Fees charged at execution, as a fraction of notional. Fills do not report
/// their fee, so the venue applies these.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct HelloTradeFeeRates {
    pub maker: f64,
    pub taker: f64,
}

impl Default for HelloTradeFeeRates {
    /// HelloTrade's tier 0, which every fill pays at execution; higher tiers
    /// are rebated the next day.
    fn default() -> Self {
        Self {
            maker: 0.0,
            taker: 0.0002,
        }
    }
}

#[derive(Debug)]
enum CancelState {
    None,
    /// Requested while the placement was in flight; sent once it is acknowledged.
    Deferred,
    Sent,
}

#[derive(Debug)]
struct Order {
    internal_order_id: InternalOrderId,
    side: Side,
    post_only: bool,
    /// The placement has had no reply yet.
    placing: bool,
    accepted: bool,
    cancel: CancelState,
    /// Filled so far, in quantity units, and its quote notional.
    filled: u64,
    filled_notional: f64,
}

/// What a venue message implies: order events, and requests now due.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Reaction {
    pub events: Vec<OrderEvent>,
    pub send: Vec<Value>,
}

/// What to do with a cancel request.
#[derive(Debug, PartialEq)]
pub(crate) enum CancelAction {
    Send(Value),
    /// Waits for the placement's acknowledgment; nothing to send yet.
    Deferred,
    /// Nothing will be sent: the reason for a cancel rejection.
    Refused(RejectReason),
}

pub(crate) struct HelloTradeOrders {
    instrument: InstrumentId,
    units: OrderUnits,
    signer: HelloTradeSigner,
    fees: HelloTradeFeeRates,
    nonces: NonceClock,
    /// Orders still open, by trader order ID.
    orders: HashMap<u64, Order>,
    trader_order_ids: HashMap<InternalOrderId, u64>,
    /// IDs from here up were issued by this process: an unknown one in that
    /// range is an order that has already ended, not someone else's.
    first_trader_order_id: u64,
    next_trader_order_id: u64,
    /// The account's signed position, in quantity units: as read at startup,
    /// then moved by every fill reported.
    position: i128,
}

impl HelloTradeOrders {
    pub(crate) fn new(
        instrument: InstrumentId,
        units: OrderUnits,
        signer: HelloTradeSigner,
        fees: HelloTradeFeeRates,
        now: Timestamp,
    ) -> Self {
        let first = trader_order_id_floor(now);
        Self {
            instrument,
            units,
            signer,
            fees,
            nonces: NonceClock::default(),
            orders: HashMap::new(),
            trader_order_ids: HashMap::new(),
            first_trader_order_id: first,
            next_trader_order_id: first,
            position: 0,
        }
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        !self.orders.is_empty()
    }

    /// The trader order IDs of every open order.
    pub(crate) fn open_orders(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self.orders.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    pub(crate) fn position(&self) -> i128 {
        self.position
    }

    /// This instrument's position in an `account_summary` reply, in quantity
    /// units. No entry means no position.
    pub(crate) fn summary_position(&self, summary: &Value) -> Result<i128, String> {
        let positions = summary["assetPositions"]
            .as_array()
            .ok_or_else(|| format!("account summary without assetPositions: {summary}"))?;
        let mut total = 0i128;
        for position in positions {
            if position["instrument"].as_str() != Some(self.units.native_id.as_str()) {
                continue;
            }
            let size = position["szi"]
                .as_str()
                .ok_or_else(|| format!("account position without szi: {position}"))?;
            let (negative, magnitude) = match size.strip_prefix('-') {
                Some(magnitude) => (true, magnitude),
                None => (false, size),
            };
            let lots = i128::from(self.units.reported_quantity(magnitude)?);
            total += if negative { -lots } else { lots };
        }
        Ok(total)
    }

    /// This instrument's cross-margin leverage in an `account_summary` reply,
    /// or `None` while the account holds no position in it: the summary lists
    /// leverage only beside a position.
    pub(crate) fn summary_leverage(&self, summary: &Value) -> Result<Option<f64>, String> {
        let positions = summary["assetPositions"]
            .as_array()
            .ok_or_else(|| format!("account summary without assetPositions: {summary}"))?;
        let Some(position) = positions.iter().find(|position| {
            position["instrument"].as_str() == Some(self.units.native_id.as_str())
                && position["marginMode"] == "Cross"
        }) else {
            return Ok(None);
        };
        position["leverage"]
            .as_f64()
            .map(Some)
            .ok_or_else(|| format!("account position without leverage: {position}"))
    }

    /// Start counting from the account's position as the venue reports it.
    pub(crate) fn set_position(&mut self, position: i128) {
        self.position = position;
    }

    pub(crate) fn position_text(&self, position: i128) -> String {
        let text = self.units.quantity_text(position.unsigned_abs() as u64);
        if position < 0 {
            format!("-{text}")
        } else {
            text
        }
    }

    /// The signed `placeOrder` for `request`, or why it cannot be sent.
    pub(crate) fn submit(
        &mut self,
        request: &SubmitOrderRequest,
        now: Timestamp,
    ) -> Result<Value, RejectReason> {
        if request.instrument != self.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "HelloTrade venue trades {}, not {}",
                self.instrument, request.instrument
            )));
        }
        if self
            .trader_order_ids
            .contains_key(&request.internal_order_id)
        {
            return Err(RejectReason::InvalidOrder(format!(
                "duplicate internal order ID {}",
                request.internal_order_id
            )));
        }
        let (time_in_force, deadline_secs) = match (request.order_type, request.time_in_force) {
            (OrderType::Limit, TimeInForce::Gtc) => ("GTC", RESTING_DEADLINE_SECS),
            (_, TimeInForce::Ioc) | (OrderType::Ioc, _) => ("IOC", IMMEDIATE_DEADLINE_SECS),
        };
        if request.post_only && time_in_force != "GTC" {
            return Err(RejectReason::InvalidOrder(
                "HelloTrade post-only orders must rest (GTC)".to_owned(),
            ));
        }
        let price = self
            .units
            .price(request.price)
            .map_err(RejectReason::InvalidPrice)?;
        let quantity = self
            .units
            .quantity(request.quantity)
            .map_err(RejectReason::InvalidSize)?;
        let size = match request.side {
            Side::Buy => i128::from(quantity),
            Side::Sell => -i128::from(quantity),
        };
        let trader_order_id = self
            .allocate_trader_order_id(now)
            .map_err(RejectReason::InvalidOrder)?;
        let signature = self
            .signer
            .order(&OrderFields {
                market: self.units.market,
                size,
                limit_price: self.units.signed_price(price),
                nonce: self.nonces.next(now / 1_000_000),
                deadline: now / 1_000_000_000 + deadline_secs,
            })
            .map_err(RejectReason::InvalidOrder)?;
        let mut message = json!({
            "type": "placeOrder",
            "traderOrderId": trader_order_id,
            "orderType": "Limit",
            "side": side_text(request.side),
            "instrument": self.units.native_id,
            "quantity": self.units.quantity_text(quantity),
            "timeInForce": time_in_force,
            "limitPrice": self.units.price_text(price),
            "marginMode": "Cross",
            "signature": signature.to_json(),
        });
        if request.post_only {
            message["instructions"] = json!(["PostOnly"]);
        }
        self.next_trader_order_id = trader_order_id + 1;
        self.trader_order_ids
            .insert(request.internal_order_id.clone(), trader_order_id);
        self.orders.insert(
            trader_order_id,
            Order {
                internal_order_id: request.internal_order_id.clone(),
                side: request.side,
                post_only: request.post_only,
                placing: true,
                accepted: false,
                cancel: CancelState::None,
                filled: 0,
                filled_notional: 0.0,
            },
        );
        Ok(message)
    }

    pub(crate) fn cancel(&mut self, request: &CancelOrderRequest, now: Timestamp) -> CancelAction {
        let Some(&trader_order_id) = self.trader_order_ids.get(&request.internal_order_id) else {
            return CancelAction::Refused(RejectReason::OrderNotLive(format!(
                "HelloTrade order {} is not open",
                request.internal_order_id
            )));
        };
        let order = self
            .orders
            .get_mut(&trader_order_id)
            .expect("indexed orders are open");
        match order.cancel {
            CancelState::None if order.placing => {
                order.cancel = CancelState::Deferred;
                CancelAction::Deferred
            }
            CancelState::None => match self.cancel_message(trader_order_id, now) {
                Ok(message) => {
                    self.orders
                        .get_mut(&trader_order_id)
                        .expect("indexed orders are open")
                        .cancel = CancelState::Sent;
                    CancelAction::Send(message)
                }
                Err(reason) => CancelAction::Refused(RejectReason::InvalidOrder(reason)),
            },
            // The cancel already sent decides the outcome.
            CancelState::Deferred | CancelState::Sent => CancelAction::Deferred,
        }
    }

    /// A signed `cancelAll` for this instrument.
    pub(crate) fn cancel_all(&mut self, now: Timestamp) -> Result<Value, String> {
        let signature = self.signer.simple(
            self.nonces.next(now / 1_000_000),
            now / 1_000_000_000 + SIMPLE_DEADLINE_SECS,
        )?;
        Ok(json!({
            "type": "cancelAll",
            "targetScope": "Instrument",
            "instrument": self.units.native_id,
            "signature": signature.to_json(),
        }))
    }

    /// The body of a signed REST `update_leverage` setting this instrument's
    /// cross-margin leverage. The body takes whole leverage (5 for 5x), not
    /// the hundredths HelloTrade's docs give: a body of 500 is refused as
    /// above the instrument's maximum. The signature takes hundredths (500),
    /// as the signature docs say; mainnet accepts that pair.
    pub(crate) fn leverage_update(
        &mut self,
        leverage: u32,
        now: Timestamp,
    ) -> Result<Value, String> {
        let hundredths = leverage
            .checked_mul(100)
            .ok_or_else(|| format!("leverage {leverage} is out of range"))?;
        let signature = self.signer.leverage_update(
            self.units.market,
            hundredths,
            self.nonces.next(now / 1_000_000),
            now / 1_000_000_000 + LEVERAGE_DEADLINE_SECS,
        )?;
        Ok(json!({
            "leverage": leverage,
            "instrument": self.units.native_id,
            "marginMode": "Cross",
            "signature": signature.to_json(),
        }))
    }

    /// A signed `authenticate`. It draws on the same nonces as orders, which
    /// the venue requires to be unique per wallet.
    pub(crate) fn authenticate(&mut self, now: Timestamp) -> Result<Value, String> {
        let signature = self.signer.simple(
            self.nonces.next(now / 1_000_000),
            now / 1_000_000_000 + SIMPLE_DEADLINE_SECS,
        )?;
        Ok(json!({"type": "authenticate", "signature": signature.to_json()}))
    }

    /// Apply one message from the trading websocket. An error is fatal: the
    /// venue did something this state cannot account for, such as filling an
    /// order this strategy did not place or busting a fill.
    pub(crate) fn on_message(
        &mut self,
        message: &Value,
        now: Timestamp,
    ) -> Result<Reaction, ExecutionError> {
        let mut reaction = Reaction::default();
        match message["type"].as_str() {
            Some("orderPlaced") => self.on_placed(message, now, &mut reaction)?,
            Some("error") => self.on_error(message, now, &mut reaction)?,
            Some("executionReport") => self.on_report(message, now, &mut reaction)?,
            // Acknowledged cancels end with their `Cancelled` report; session
            // replies are handled where the session is opened.
            _ => {}
        }
        Ok(reaction)
    }

    fn on_placed(
        &mut self,
        message: &Value,
        now: Timestamp,
        reaction: &mut Reaction,
    ) -> Result<(), ExecutionError> {
        let Some(trader_order_id) = message["traderOrderId"].as_u64() else {
            return Err(fatal(format!(
                "orderPlaced without traderOrderId: {message}"
            )));
        };
        if self.orders.contains_key(&trader_order_id) {
            self.placement_done(trader_order_id, now, reaction);
        }
        Ok(())
    }

    /// The venue has processed the order's placement, so a cancel waiting on
    /// it can go: no error reply for the placement can follow.
    fn placement_done(&mut self, trader_order_id: u64, now: Timestamp, reaction: &mut Reaction) {
        let order = self
            .orders
            .get_mut(&trader_order_id)
            .expect("order is open");
        if !order.placing {
            return;
        }
        order.placing = false;
        if !matches!(order.cancel, CancelState::Deferred) {
            return;
        }
        match self.cancel_message(trader_order_id, now) {
            Ok(cancel) => {
                reaction.send.push(cancel);
                self.orders
                    .get_mut(&trader_order_id)
                    .expect("order is open")
                    .cancel = CancelState::Sent;
            }
            Err(reason) => {
                let order = self
                    .orders
                    .get_mut(&trader_order_id)
                    .expect("order is open");
                order.cancel = CancelState::None;
                reaction.events.push(OrderEvent::CancelRejected {
                    timestamp: now,
                    internal_order_id: order.internal_order_id.clone(),
                    reason: RejectReason::InvalidOrder(reason),
                    transaction_hash: None,
                });
            }
        }
    }

    fn on_error(
        &mut self,
        message: &Value,
        now: Timestamp,
        reaction: &mut Reaction,
    ) -> Result<(), ExecutionError> {
        let code = message["code"].as_i64().unwrap_or_default();
        let reason = format!(
            "HelloTrade error {code}: {}",
            message["message"].as_str().unwrap_or_default()
        );
        let Some(trader_order_id) = message["traderOrderId"].as_u64() else {
            // Only a request this state did not send, or could not be parsed,
            // fails without naming its order.
            return Err(fatal(reason));
        };
        // Insufficient margin, a rate limit, or any other refusal the venue
        // reports by code.
        let reason = RejectReason::VenueError(reason);
        let Some(order) = self.orders.get_mut(&trader_order_id) else {
            // A reply about an order that has ended, such as a cancel that
            // raced its fill.
            return Ok(());
        };
        if order.placing {
            let order = self.remove(trader_order_id);
            reaction.events.push(OrderEvent::Rejected {
                timestamp: now,
                internal_order_id: order.internal_order_id,
                reason,
                transaction_hash: None,
            });
        } else if matches!(order.cancel, CancelState::Sent) {
            order.cancel = CancelState::None;
            // A cancel that raced a fill finds nothing; the fill's report
            // ends the order.
            if code != ORDER_NOT_FOUND {
                reaction.events.push(OrderEvent::CancelRejected {
                    timestamp: now,
                    internal_order_id: order.internal_order_id.clone(),
                    reason,
                    transaction_hash: None,
                });
            }
        }
        Ok(())
    }

    fn on_report(
        &mut self,
        report: &Value,
        now: Timestamp,
        reaction: &mut Reaction,
    ) -> Result<(), ExecutionError> {
        let kind = report["messageType"].as_str().unwrap_or_default();
        let ours = report["instrument"].as_str() == Some(self.units.native_id.as_str());
        match kind {
            "Add" | "Modified" | "Suspended" | "OrderStatus" | "Executed" | "Cancelled" => {}
            "TradeCancel" if ours => {
                return Err(fatal(format!(
                    "HelloTrade busted a fill (match {}); the position no longer matches the venue",
                    report["matchId"]
                )));
            }
            "Liquidation" | "ManualLiquidation" => {
                return Err(fatal(format!(
                    "HelloTrade liquidated the account: {}",
                    report["message"]
                )));
            }
            _ => return Ok(()),
        }
        if !ours {
            return Ok(());
        }
        let trader_order_id = report["traderOrderId"].as_u64();
        let Some(trader_order_id) = trader_order_id.filter(|id| self.orders.contains_key(id))
        else {
            let issued_here = trader_order_id.is_some_and(|id| {
                (self.first_trader_order_id..self.next_trader_order_id).contains(&id)
            });
            if kind == "Executed" && !issued_here {
                return Err(fatal(format!(
                    "HelloTrade filled an order this strategy did not place: {report}"
                )));
            }
            return Ok(());
        };
        let timestamp = report["eventTimestamp"].as_u64().unwrap_or_default();
        let venue_order_id = report["orderId"].as_u64();
        let order = self
            .orders
            .get_mut(&trader_order_id)
            .expect("order is open");
        if kind == "Cancelled"
            && !order.accepted
            && report["cancelReason"].as_str() == Some("PostOnly")
        {
            let order = self.remove(trader_order_id);
            reaction.events.push(OrderEvent::Rejected {
                timestamp,
                internal_order_id: order.internal_order_id,
                reason: RejectReason::PostOnlyWouldCross(
                    "post-only order would have crossed".to_owned(),
                ),
                transaction_hash: None,
            });
            return Ok(());
        }
        if !order.accepted {
            let Some(venue_order_id) = venue_order_id else {
                return Err(fatal(format!(
                    "HelloTrade report without orderId: {report}"
                )));
            };
            order.accepted = true;
            reaction.events.push(OrderEvent::Accepted {
                timestamp,
                internal_order_id: order.internal_order_id.clone(),
                venue_order_id: venue_order_id.to_string().into(),
                transaction_hash: None,
            });
        }
        match kind {
            "Executed" => {
                let fill = fill_event(self.fees, order, report, timestamp)?;
                let OrderEvent::Filled {
                    side,
                    price,
                    quantity,
                    ..
                } = &fill
                else {
                    unreachable!("fill_event makes fills");
                };
                let lots = report["lastFilledQuantity"]
                    .as_str()
                    .ok_or_else(|| fatal(format!("HelloTrade fill without quantity: {report}")))
                    .and_then(|text| self.units.reported_quantity(text).map_err(fatal))?;
                order.filled += lots;
                order.filled_notional += price * quantity;
                self.position += signed(*side, lots);
                reaction.events.push(fill);
                if decimal(report, "remainingOpenQuantity")? <= 0.0 {
                    self.remove(trader_order_id);
                }
            }
            "Cancelled" => {
                let requested = !matches!(order.cancel, CancelState::None);
                let order = self.remove(trader_order_id);
                // Anything we did not ask for, such as self-trade prevention
                // or a reduce-only resize, left the book on the venue's own.
                reaction.events.push(if requested {
                    OrderEvent::CancelAccepted {
                        timestamp,
                        internal_order_id: order.internal_order_id,
                        transaction_hash: None,
                    }
                } else {
                    OrderEvent::Expired {
                        timestamp,
                        internal_order_id: order.internal_order_id,
                        transaction_hash: None,
                    }
                });
            }
            _ => {}
        }
        if self.orders.contains_key(&trader_order_id) {
            self.placement_done(trader_order_id, now, reaction);
        }
        Ok(())
    }

    fn cancel_message(&mut self, trader_order_id: u64, now: Timestamp) -> Result<Value, String> {
        let signature = self.signer.cancel(
            self.units.market,
            trader_order_id,
            self.nonces.next(now / 1_000_000),
            now / 1_000_000_000 + CANCEL_DEADLINE_SECS,
        )?;
        Ok(json!({
            "type": "cancelOrder",
            "traderOrderId": trader_order_id,
            "instrument": self.units.native_id,
            "signature": signature.to_json(),
        }))
    }

    fn allocate_trader_order_id(&self, now: Timestamp) -> Result<u64, String> {
        let id = self.next_trader_order_id.max(trader_order_id_floor(now));
        if id > MAX_TRADER_ORDER_ID {
            return Err("HelloTrade trader order IDs are exhausted".to_owned());
        }
        Ok(id)
    }

    fn remove(&mut self, trader_order_id: u64) -> Order {
        let order = self
            .orders
            .remove(&trader_order_id)
            .expect("removed orders are open");
        self.trader_order_ids.remove(&order.internal_order_id);
        order
    }
}

fn fill_event(
    fees: HelloTradeFeeRates,
    order: &Order,
    report: &Value,
    timestamp: Timestamp,
) -> Result<OrderEvent, ExecutionError> {
    let side = match report["side"].as_str() {
        Some("Buy") => Side::Buy,
        Some("Sell") => Side::Sell,
        _ => return Err(fatal(format!("HelloTrade fill without a side: {report}"))),
    };
    if side != order.side {
        return Err(fatal(format!(
            "HelloTrade fill side does not match order {}: {report}",
            order.internal_order_id
        )));
    }
    let Some(match_id) = report["matchId"].as_u64() else {
        return Err(fatal(format!("HelloTrade fill without matchId: {report}")));
    };
    let price = decimal(report, "lastFilledPrice")?;
    let quantity = decimal(report, "lastFilledQuantity")?;
    let (liquidity, rate) = match report["makerTaker"].as_str() {
        Some("Maker") => (FillLiquidity::Passive, fees.maker),
        Some("Taker") => (FillLiquidity::Aggressive, fees.taker),
        _ => (FillLiquidity::Unknown, fees.taker),
    };
    Ok(OrderEvent::Filled {
        timestamp,
        internal_order_id: order.internal_order_id.clone(),
        fill_id: match_id.to_string(),
        liquidity,
        side,
        price,
        quantity,
        fee_quote: price * quantity * rate,
        transaction_hash: None,
        left_book: false,
    })
}

/// `quantity` as a change in position.
fn signed(side: Side, quantity: u64) -> i128 {
    match side {
        Side::Buy => i128::from(quantity),
        Side::Sell => -i128::from(quantity),
    }
}

fn trader_order_id_floor(now: Timestamp) -> u64 {
    (now / 10_000_000).saturating_sub(TRADER_ORDER_ID_EPOCH_SECS * 100)
}

fn side_text(side: Side) -> &'static str {
    match side {
        Side::Buy => "Buy",
        Side::Sell => "Sell",
    }
}

fn decimal(report: &Value, field: &str) -> Result<f64, ExecutionError> {
    report[field]
        .as_str()
        .and_then(|text| text.parse::<f64>().ok())
        .filter(|value| value.is_finite())
        .ok_or_else(|| fatal(format!("HelloTrade report has no valid {field}: {report}")))
}

fn fatal(message: String) -> ExecutionError {
    ExecutionError::new(message)
}
