use super::*;
use crate::perpl::abi::OrderDescType;
use crate::perpl::events::{PerplEvent, decode};
use algo_mm_execution::{FillLiquidity, RejectReason, Replacement};

/// What reconciling a receipt needs from the venue besides its state.
pub(in crate::perpl) struct Context<'a> {
    pub(super) params: &'a PerplMarketParams,
    pub(super) exchange: &'a str,
    pub(super) account_id: u64,
}

/// What this account's own request in the receipt did.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcome {
    None,
    Placed,
    Changed,
    Cancelled,
}

pub(super) fn apply(
    state: &mut State,
    cx: &Context<'_>,
    receipt: ChainReceipt,
) -> Result<Vec<OrderEvent>> {
    let pending = state.pending.remove(&receipt.transaction_hash);
    let timestamp = receipt.timestamp;
    let tx = Some(receipt.transaction_hash.clone());
    let mut events = Vec::new();
    // For a replace, the parent and the new order that shares its order ID.
    let replacement = match &pending {
        Some(Pending {
            id,
            action: Action::Replace { parent },
            ..
        }) => Some(Replacement {
            parent: parent.clone(),
            child: id.clone(),
        }),
        _ => None,
    };
    if !receipt.success {
        let reverted = || RejectReason::Reverted("Perpl transaction reverted".to_owned());
        match (&pending, &replacement) {
            (_, Some(replacement)) if !state.orders[&replacement.parent].live => {
                events.push(replacement.parent_gone(timestamp, tx));
            }
            (_, Some(replacement)) => {
                events.extend(replacement.rejected(timestamp, reverted(), tx))
            }
            (Some(pending), None) => events.push(rejected(pending, timestamp, tx, reverted())),
            (None, None) => {}
        }
        return Ok(events);
    }

    let mut decoded = Vec::new();
    let mut last_index = None;
    for log in &receipt.logs {
        let index = crate::evm::hex::parse_hex_u64(&log.log_index)?;
        if last_index.is_some_and(|prev| index <= prev) {
            return Err(error("Perpl logs duplicate or out of order"));
        }
        last_index = Some(index);
        if let Some(event) = decode(log, cx.exchange)? {
            decoded.push((index, event));
        }
    }

    // Inside this account's own request: the logs after its request log, up
    // to the next request or the batch's end.
    let mut in_request = false;
    let mut request_seen = false;
    let mut outcome = Outcome::None;
    let mut errors: Vec<&'static str> = Vec::new();
    // Other makers' fills against this account's IOC, until its taker fill.
    let mut takes: Vec<(u64, u128, u128)> = Vec::new();
    // Orders a removal named. They still take fills logged later in the
    // transaction, and leave the book at its end.
    let mut removed: Vec<InternalOrderId> = Vec::new();
    for (index, event) in decoded {
        match event {
            PerplEvent::Request {
                perp_id,
                account_id,
                desc_id,
                order_id,
                order_type,
                price,
                lot,
            } => {
                in_request = false;
                if account_id != cx.account_id {
                    continue;
                }
                let Some(pending) = &pending else {
                    return Err(error(
                        "Perpl request from this account in a transaction this venue did not send",
                    ));
                };
                if request_seen || desc_id != pending.desc_id || perp_id != cx.params.perp_id {
                    return Err(error("Perpl request log differs from the request sent"));
                }
                check_request(state, pending, order_id, order_type, price, lot)?;
                request_seen = true;
                in_request = true;
                if let Action::Submit = pending.action {
                    let order = state.orders.get_mut(&pending.id).unwrap();
                    if order.ioc {
                        order.live = true;
                        events.push(OrderEvent::Accepted {
                            timestamp,
                            internal_order_id: pending.id.clone(),
                            venue_order_id: VenueOrderId::from(receipt.transaction_hash.clone()),
                            transaction_hash: tx.clone(),
                        });
                    }
                }
            }
            PerplEvent::BatchCompleted => in_request = false,
            PerplEvent::Placed { order_id, lot } if in_request => {
                let pending = pending.as_ref().unwrap();
                let order = &state.orders[&pending.id];
                if !matches!(pending.action, Action::Submit)
                    || order.ioc
                    || outcome != Outcome::None
                    || lot != order.raw_lot
                {
                    return Err(error("Perpl placement differs from the request"));
                }
                if owner(state, order_id)?.is_some() {
                    return Err(error(
                        "Perpl placed an order under a number this venue holds",
                    ));
                }
                let order = state.orders.get_mut(&pending.id).unwrap();
                order.order_id = Some(order_id);
                order.live = true;
                outcome = Outcome::Placed;
                events.push(OrderEvent::Accepted {
                    timestamp,
                    internal_order_id: pending.id.clone(),
                    venue_order_id: VenueOrderId::from(order_id.to_string()),
                    transaction_hash: tx.clone(),
                });
            }
            PerplEvent::Changed {
                order_id,
                price,
                lot,
            } if in_request => {
                let replacement = replacement
                    .as_ref()
                    .filter(|_| outcome == Outcome::None)
                    .ok_or_else(|| error("unexpected Perpl order change"))?;
                // The order number can only have moved to another of this
                // account's orders if the parent left the book first, and then
                // the change moved that order instead.
                if owner(state, order_id)? != Some(replacement.parent.clone()) {
                    return Err(error(
                        "Perpl change landed on an order other than the one replaced",
                    ));
                }
                let child = &state.orders[&replacement.child];
                if price != child.raw_price || lot != child.raw_lot {
                    return Err(error("Perpl change differs from the request"));
                }
                state.orders.get_mut(&replacement.parent).unwrap().live = false;
                state.orders.get_mut(&replacement.child).unwrap().live = true;
                outcome = Outcome::Changed;
                events.extend(replacement.accepted(
                    timestamp,
                    VenueOrderId::from(order_id.to_string()),
                    tx.clone(),
                ));
            }
            PerplEvent::Cancelled if in_request => {
                let pending = pending.as_ref().unwrap();
                if !matches!(pending.action, Action::Cancel) || outcome != Outcome::None {
                    return Err(error("unexpected Perpl cancel"));
                }
                let order_id = state.orders[&pending.id]
                    .order_id
                    .ok_or_else(|| error("Perpl cancel of an order with no number"))?;
                let gone = owner(state, order_id)?
                    .ok_or_else(|| error("Perpl cancelled an order this venue does not hold"))?;
                state.orders.get_mut(&gone).unwrap().live = false;
                outcome = Outcome::Cancelled;
                if gone == pending.id {
                    events.push(OrderEvent::CancelAccepted {
                        timestamp,
                        internal_order_id: gone,
                        transaction_hash: tx.clone(),
                    });
                } else {
                    // The order cancelled had left the book and its number
                    // gone to a later one, which the cancel took instead.
                    events.push(OrderEvent::Expired {
                        timestamp,
                        internal_order_id: gone,
                        transaction_hash: tx.clone(),
                    });
                }
            }
            PerplEvent::MakerFilled {
                perp_id,
                account_id,
                order_id,
                price,
                lot,
                fee,
            } => {
                if perp_id == cx.params.perp_id && account_id == cx.account_id {
                    let id = owner(state, order_id)?
                        .ok_or_else(|| error("Perpl fill of an order this venue does not hold"))?;
                    events.push(maker_fill(
                        state,
                        cx,
                        &id,
                        Trade { price, lot, fee },
                        At {
                            timestamp,
                            hash: &receipt.transaction_hash,
                            index,
                        },
                    )?);
                }
                if in_request {
                    takes.push((index, price, lot));
                }
            }
            PerplEvent::TakerFilled { lot, fee } if in_request => {
                let pending = pending.as_ref().unwrap();
                let order = &state.orders[&pending.id];
                if !order.ioc
                    || takes.is_empty()
                    || takes.iter().map(|(_, _, lot)| lot).sum::<u128>() != lot
                {
                    return Err(error("unexpected Perpl taker fill"));
                }
                // The taker fill's fee covers every maker it matched; split it
                // by size.
                let mut fee_left = fee;
                let count = takes.len();
                for (position, (index, price, part)) in takes.drain(..).enumerate() {
                    let fee_part = if position + 1 == count {
                        fee_left
                    } else {
                        fee * part / lot
                    };
                    fee_left -= fee_part;
                    events.push(taker_fill(
                        state,
                        cx,
                        &pending.id,
                        Trade {
                            price,
                            lot: part,
                            fee: fee_part,
                        },
                        At {
                            timestamp,
                            hash: &receipt.transaction_hash,
                            index,
                        },
                    )?);
                }
            }
            PerplEvent::Removed {
                perp_id,
                account_id,
                order_id,
            } => {
                if perp_id == cx.params.perp_id
                    && account_id == cx.account_id
                    && let Some(id) = owner(state, order_id)?
                    && !removed.contains(&id)
                {
                    removed.push(id);
                }
            }
            PerplEvent::RequestError { name } if in_request => errors.push(name),
            // Another account's request, or a log this venue does not track.
            _ => {}
        }
    }
    for id in removed {
        let order = state.orders.get_mut(&id).unwrap();
        if order.live {
            order.live = false;
            events.push(OrderEvent::Expired {
                timestamp,
                internal_order_id: id,
                transaction_hash: tx.clone(),
            });
        }
    }

    let Some(pending) = pending else {
        return Ok(events);
    };
    if !request_seen {
        return Err(error(
            "successful Perpl transaction has no request from this account",
        ));
    }
    let reason = request_failure(&errors);
    match &pending.action {
        Action::Submit => {
            let order = state.orders.get_mut(&pending.id).unwrap();
            if order.ioc {
                order.live = false;
                if order.raw_lot > 0 {
                    events.push(OrderEvent::Expired {
                        timestamp,
                        internal_order_id: pending.id,
                        transaction_hash: tx,
                    });
                }
            } else if outcome != Outcome::Placed {
                events.push(rejected(&pending, timestamp, tx, reason.clone()));
            }
        }
        Action::Cancel if outcome != Outcome::Cancelled => {
            if state.orders[&pending.id].live {
                events.push(rejected(&pending, timestamp, tx, reason.clone()));
            } else {
                // A fill or removal took the order off the book first.
                events.push(OrderEvent::CancelAccepted {
                    timestamp,
                    internal_order_id: pending.id,
                    transaction_hash: tx,
                });
            }
        }
        Action::Replace { .. } if outcome != Outcome::Changed => {
            let replacement = replacement.unwrap();
            if state.orders[&replacement.parent].live {
                events.extend(replacement.rejected(timestamp, reason, tx));
            } else {
                // A fill already made the parent terminal before this change.
                events.push(replacement.parent_gone(timestamp, tx));
            }
        }
        Action::Cancel | Action::Replace { .. } => {}
    }
    Ok(events)
}

/// The request log of this account's own transaction must say what was sent.
fn check_request(
    state: &State,
    pending: &Pending,
    order_id: u64,
    order_type: u8,
    price: u128,
    lot: u128,
) -> Result<()> {
    let order = &state.orders[&pending.id];
    let matches = match &pending.action {
        Action::Submit => {
            order_type == OrderDescType::open(order.side) as u8
                && order_id == 0
                && price == order.raw_price
                && lot == order.raw_lot
        }
        Action::Cancel => {
            order_type == OrderDescType::Cancel as u8 && Some(order_id) == order.order_id
        }
        Action::Replace { .. } => {
            order_type == OrderDescType::Change as u8
                && Some(order_id) == order.order_id
                && price == order.raw_price
                && lot == order.raw_lot
        }
    };
    if !matches {
        return Err(error("Perpl request log differs from the request sent"));
    }
    Ok(())
}

/// The order of this account that rests under exchange order ID `order_id`.
/// Only one can: a change leaves its parent or its replacement live, never
/// both.
fn owner(state: &State, order_id: u64) -> Result<Option<InternalOrderId>> {
    let mut owners = state
        .orders
        .iter()
        .filter(|(_, order)| order.live && !order.ioc && order.order_id == Some(order_id))
        .map(|(id, _)| id);
    let owner = owners.next().cloned();
    if owners.next().is_some() {
        return Err(error("two tracked Perpl orders share a live order ID"));
    }
    Ok(owner)
}

/// One trade, in raw units: `fee` is in collateral.
struct Trade {
    price: u128,
    lot: u128,
    fee: u128,
}

/// Where a fill was logged.
struct At<'a> {
    timestamp: u64,
    hash: &'a str,
    index: u64,
}

/// Another user's order traded against this account's resting order `id`.
fn maker_fill(
    state: &mut State,
    cx: &Context<'_>,
    id: &InternalOrderId,
    trade: Trade,
    at: At<'_>,
) -> Result<OrderEvent> {
    let order = state.orders.get_mut(id).unwrap();
    if trade.price != order.raw_price {
        return Err(error("Perpl fill differs from tracked order"));
    }
    fill(order, cx, id, trade, FillLiquidity::Passive, at)
}

/// This account's IOC `id` took a maker's order.
fn taker_fill(
    state: &mut State,
    cx: &Context<'_>,
    id: &InternalOrderId,
    trade: Trade,
    at: At<'_>,
) -> Result<OrderEvent> {
    let order = state.orders.get_mut(id).unwrap();
    let within_limit = match order.side {
        Side::Buy => trade.price <= order.raw_price,
        Side::Sell => trade.price >= order.raw_price,
    };
    if !within_limit {
        return Err(error("Perpl IOC fill is outside its limit"));
    }
    fill(order, cx, id, trade, FillLiquidity::Aggressive, at)
}

fn fill(
    order: &mut Order,
    cx: &Context<'_>,
    id: &InternalOrderId,
    trade: Trade,
    liquidity: FillLiquidity,
    at: At<'_>,
) -> Result<OrderEvent> {
    let left = order
        .raw_lot
        .checked_sub(trade.lot)
        .filter(|_| trade.lot > 0)
        .ok_or_else(|| error("Perpl fill exceeds remaining quantity"))?;
    // The last fill takes exactly what is left, so the order ends at zero.
    let quantity = if left == 0 {
        order.remaining
    } else {
        cx.params.lot(trade.lot)
    };
    if quantity <= 0.0 || quantity > order.remaining {
        return Err(error("Perpl fill exceeds remaining quantity"));
    }
    order.remaining -= quantity;
    order.raw_lot = left;
    if left == 0 {
        order.live = false;
    }
    Ok(OrderEvent::Filled {
        timestamp: at.timestamp,
        internal_order_id: id.clone(),
        fill_id: format!("{}:{}", at.hash, at.index),
        liquidity,
        side: order.side,
        price: cx.params.price(trade.price),
        quantity,
        fee_quote: cx.params.collateral(trade.fee),
        transaction_hash: Some(at.hash.to_owned()),
        left_book: false,
    })
}

/// Why a request that ran changed none of our orders, from the request
/// errors the exchange logged: a book that moved under it when every error
/// says so, else an error the exchange reported.
fn request_failure(errors: &[&str]) -> RejectReason {
    if errors.is_empty() {
        return RejectReason::VenueError("Perpl request made no matching order change".to_owned());
    }
    let message = format!("Perpl request failed: {}", errors.join(", "));
    let all = |names: &[&str]| errors.iter().all(|error| names.contains(error));
    if all(&["CrossesBook"]) {
        RejectReason::PostOnlyWouldCross(message)
    } else if all(&["OrderDoesNotExist", "UnableToCancelOrder"]) {
        RejectReason::OrderNotLive(message)
    } else {
        RejectReason::VenueError(message)
    }
}

fn rejected(
    pending: &Pending,
    timestamp: u64,
    transaction_hash: Option<String>,
    reason: RejectReason,
) -> OrderEvent {
    let internal_order_id = pending.id.clone();
    match pending.action {
        Action::Submit | Action::Replace { .. } => OrderEvent::Rejected {
            timestamp,
            internal_order_id,
            reason,
            transaction_hash,
        },
        Action::Cancel => OrderEvent::CancelRejected {
            timestamp,
            internal_order_id,
            reason,
            transaction_hash,
        },
    }
}
