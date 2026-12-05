//! Order entry through Perpl's order forwarding: requests go to a fake
//! forwarder, and what they did comes from receipts in the forwarder's own
//! transactions, found by request ID.

use super::*;
use crate::perpl::forward::{ForwardReport, ForwardedOrder, OrderForwarder, RATE_LIMITED};
use crate::perpl::venue::Forwarding;
use crate::worker::VenueEvent;
use algo_mm_execution::RejectReason;
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};

/// Requests start here: above the account's last forwarded ID.
const FIRST_RQ: u64 = 1_000;
const TTL: u64 = 20;
const HEAD: u64 = 500;
/// The API's ID for the resting order.
const API_OID: u64 = 8_276_084_326_400;

#[derive(Default)]
struct FakeState {
    sent: Vec<ForwardedOrder>,
    reports: VecDeque<ForwardReport>,
    refuse: bool,
}

#[derive(Clone, Default)]
struct FakeForwarder(Arc<Mutex<FakeState>>);

impl OrderForwarder for FakeForwarder {
    fn send(&mut self, order: ForwardedOrder) -> crate::perpl::Result<()> {
        let mut state = self.0.lock().unwrap();
        if state.refuse {
            return Err(error("socket down"));
        }
        state.sent.push(order);
        Ok(())
    }
    fn take_reports(&mut self) -> Vec<ForwardReport> {
        self.0.lock().unwrap().reports.drain(..).collect()
    }
    fn head_block(&self) -> u64 {
        HEAD
    }
    fn fault(&self) -> Option<ExecutionError> {
        None
    }
    fn on_report(&mut self, _waker: crate::evm::transport::SendWaker) {}
}

impl FakeForwarder {
    fn sent(&self) -> Vec<ForwardedOrder> {
        self.0.lock().unwrap().sent.clone()
    }
    fn last(&self) -> ForwardedOrder {
        self.sent().last().cloned().expect("a request")
    }
    fn report(&self, report: ForwardReport) {
        self.0.lock().unwrap().reports.push_back(report);
    }
}

fn forwarded_venue(startup: HashSet<u64>) -> (PerplExecutionVenue<Mock>, FakeForwarder) {
    let fake = FakeForwarder::default();
    let venue = venue().with_forwarding(
        Forwarding::new(Box::new(fake.clone()), TTL, FIRST_RQ - 10, startup),
        FIRST_RQ,
    );
    (venue, fake)
}

/// The forwarder's transaction carrying our request `rq`.
fn forwarder_receipt(tx: u64, logs: Vec<ChainLog>) -> ChainReceipt {
    receipt(10_000 + tx, logs)
}

/// Forward a post-only buy, land it as exchange order `ORDER_ID`, and have
/// the API report its ID.
fn accept_forwarded(venue: &mut PerplExecutionVenue<Mock>, fake: &FakeForwarder) -> u64 {
    venue.submit(submit(Side::Buy)).unwrap();
    let rq = fake.last().rq;
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        1,
        vec![
            request_log(ACCOUNT, rq, 0, 0, PRICE, LOT, 0),
            placed_log(ORDER_ID, LOT, 1),
            batch_completed_log(2),
        ],
    ));
    fake.report(ForwardReport::Order {
        rq,
        oid: API_OID,
        status: 2,
        reason: 35,
    });
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::Accepted { venue_order_id, .. }] if venue_order_id.as_str() == "30"),
        "{events:?}"
    );
    rq
}

#[test]
fn a_forwarded_order_goes_to_the_api_and_lands_by_request_id() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    accept_forwarded(&mut venue, &fake);
    // Nothing went out as this account's own transaction.
    assert!(venue.transport().sent.is_empty());
    let sent = fake.last();
    assert_eq!(
        sent.frame(),
        serde_json::json!({"mt": 22, "rq": FIRST_RQ, "mkt": PERP, "acc": ACCOUNT, "t": 1, "p": PRICE as u64,
                           "s": LOT as u64, "fl": 1, "lv": LEVERAGE as u64, "lb": HEAD + TTL})
    );
    // The send is timed, so the strategy's action record has it.
    assert_eq!(venue.take_action_timings().len(), 1);
}

/// The forwarder can put several of our requests in one transaction.
#[test]
fn two_requests_in_one_forwarder_transaction_each_land() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    venue
        .submit(SubmitOrderRequest {
            internal_order_id: InternalOrderId::from("second"),
            side: Side::Sell,
            price: 0.016,
            ..submit(Side::Sell)
        })
        .unwrap();
    let (first, second) = (fake.sent()[0].rq, fake.sent()[1].rq);
    assert_eq!(second, first + 1);
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        1,
        vec![
            request_log(ACCOUNT, first, 0, 0, PRICE, LOT, 0),
            placed_log(ORDER_ID, LOT, 1),
            request_log(OTHER, 7, 0, 0, PRICE, LOT, 2),
            placed_log(99, LOT, 3),
            request_log(ACCOUNT, second, 0, 1, 16_000, LOT, 4),
            placed_log(ORDER_ID + 1, LOT, 5),
            batch_completed_log(6),
        ],
    ));
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::Accepted { internal_order_id: a, .. }, OrderEvent::Accepted { internal_order_id: b, .. }]
            if a.as_str() == "test-order" && b.as_str() == "second"),
        "{events:?}"
    );
}

/// Another account's request too wide to read still ends our request's logs
/// in a forwarder transaction: its placement is not taken for ours.
#[test]
fn another_accounts_unreadable_request_in_a_batch_ends_ours() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    venue
        .submit(SubmitOrderRequest {
            internal_order_id: InternalOrderId::from("second"),
            side: Side::Sell,
            price: 0.016,
            ..submit(Side::Sell)
        })
        .unwrap();
    let (first, second) = (fake.sent()[0].rq, fake.sent()[1].rq);
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        1,
        vec![
            request_log(ACCOUNT, first, 0, 0, PRICE, LOT, 0),
            placed_log(ORDER_ID, LOT, 1),
            wide_request_log(u(u128::from(OTHER)), 2),
            // Its placement: were it taken for ours, it would differ from
            // our request and stop the venue.
            placed_log(99, LOT + 1, 3),
            request_log(ACCOUNT, second, 0, 1, 16_000, LOT, 4),
            placed_log(ORDER_ID + 1, LOT, 5),
            batch_completed_log(6),
        ],
    ));
    let events = venue.try_poll().unwrap();
    assert!(
        matches!(&events[..], [OrderEvent::Accepted { internal_order_id: a, .. }, OrderEvent::Accepted { internal_order_id: b, .. }]
            if a.as_str() == "test-order" && b.as_str() == "second"),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok());
}

#[test]
fn a_refusal_before_the_chain_rejects_with_its_reason() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    fake.report(ForwardReport::Order {
        rq: fake.last().rq,
        oid: 0,
        status: 7,
        reason: 13,
    });
    let events = venue.poll();
    assert!(
        matches!(
            &events[..],
            [OrderEvent::Rejected {
                reason: RejectReason::PostOnlyWouldCross(_),
                ..
            }]
        ),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok());
    // A late failure of the same request changes nothing.
    fake.report(ForwardReport::Order {
        rq: FIRST_RQ,
        oid: 0,
        status: 7,
        reason: 13,
    });
    assert!(venue.poll().is_empty());
}

/// What a receipt shows carries its block's time as the venue's time; a
/// refusal the API reports before the chain carries none.
#[test]
fn chain_events_carry_their_block_time_and_api_refusals_none() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    let rq = fake.last().rq;
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        1,
        vec![
            request_log(ACCOUNT, rq, 0, 0, PRICE, LOT, 0),
            placed_log(ORDER_ID, LOT, 1),
            batch_completed_log(2),
        ],
    ));
    fake.report(ForwardReport::Order {
        rq,
        oid: API_OID,
        status: 2,
        reason: 35,
    });
    let accepted = venue.try_poll_timed().unwrap();
    assert!(
        matches!(
            &accepted[..],
            [VenueEvent { event: OrderEvent::Accepted { timestamp, .. }, venue_ts, .. }]
                if *venue_ts == Some(*timestamp)
        ),
        "{accepted:?}"
    );
    venue
        .submit(SubmitOrderRequest {
            internal_order_id: InternalOrderId::from("second"),
            ..submit(Side::Buy)
        })
        .unwrap();
    fake.report(ForwardReport::Order {
        rq: fake.last().rq,
        oid: 0,
        status: 7,
        reason: 13,
    });
    let refused = venue.try_poll_timed().unwrap();
    assert!(
        matches!(
            &refused[..],
            [VenueEvent {
                event: OrderEvent::Rejected { .. },
                venue_ts: None,
                ..
            }]
        ),
        "{refused:?}"
    );
}

#[test]
fn a_rate_limited_request_rejects_as_rate_limited() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    fake.report(ForwardReport::Order {
        rq: fake.last().rq,
        oid: 0,
        status: 7,
        reason: RATE_LIMITED,
    });
    let events = venue.poll();
    assert!(
        matches!(
            &events[..],
            [OrderEvent::Rejected {
                reason: RejectReason::RateLimited(_),
                ..
            }]
        ),
        "{events:?}"
    );
}

/// A chain poll that fails leaves the API's reports queued: the refusal
/// still reaches the strategy on the next poll that succeeds.
#[test]
fn a_refusal_survives_a_failed_chain_poll() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    fake.report(ForwardReport::Order {
        rq: fake.last().rq,
        oid: 0,
        status: 7,
        reason: 13,
    });
    venue.transport_mut().fail_poll = true;
    assert!(venue.try_poll().is_err());
    venue.transport_mut().fail_poll = false;
    let events = venue.try_poll().unwrap();
    assert!(
        matches!(
            &events[..],
            [OrderEvent::Rejected {
                reason: RejectReason::PostOnlyWouldCross(_),
                ..
            }]
        ),
        "{events:?}"
    );
}

/// Forwarding not allowed, an account frozen: every later request would
/// fail the same way.
#[test]
fn a_refusal_every_request_would_get_stops_the_venue() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    fake.report(ForwardReport::Order {
        rq: fake.last().rq,
        oid: 0,
        status: 7,
        reason: 34,
    });
    venue.poll();
    let error = venue.check_health().unwrap_err();
    assert!(
        error.message().contains("OrderForwardingNotAllowed"),
        "{error}"
    );
}

#[test]
fn forwarding_turned_off_stops_the_venue() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    fake.report(ForwardReport::Account {
        forwarding: false,
        last_forwarded: 0,
    });
    venue.poll();
    assert!(
        venue
            .check_health()
            .unwrap_err()
            .message()
            .contains("allowOrderForwarding")
    );
}

/// A stale request ID (another client used the account) is sent once more
/// under a new ID above the account's last forwarded one.
#[test]
fn a_stale_request_id_is_resent_once_under_a_new_one() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    let first = fake.last().rq;
    fake.report(ForwardReport::Account {
        forwarding: true,
        last_forwarded: 5_000,
    });
    fake.report(ForwardReport::Order {
        rq: first,
        oid: 0,
        status: 7,
        reason: 32,
    });
    assert!(venue.poll().is_empty());
    let resent = fake.last();
    assert_eq!(resent.rq, 5_001);
    // It lands under the new ID.
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        1,
        vec![
            request_log(ACCOUNT, resent.rq, 0, 0, PRICE, LOT, 0),
            placed_log(ORDER_ID, LOT, 1),
        ],
    ));
    assert!(matches!(&venue.poll()[..], [OrderEvent::Accepted { .. }]));
    // A second stale ID is not retried.
    venue
        .submit(SubmitOrderRequest {
            internal_order_id: InternalOrderId::from("again"),
            ..submit(Side::Buy)
        })
        .unwrap();
    let again = fake.last().rq;
    fake.report(ForwardReport::Order {
        rq: again,
        oid: 0,
        status: 7,
        reason: 32,
    });
    let retried = fake.last().rq;
    venue.poll();
    fake.report(ForwardReport::Order {
        rq: fake.last().rq,
        oid: 0,
        status: 7,
        reason: 32,
    });
    let events = venue.poll();
    assert_ne!(retried, 0);
    assert!(
        matches!(
            &events[..],
            [OrderEvent::Rejected {
                reason: RejectReason::NotSent(_),
                ..
            }]
        ),
        "{events:?}"
    );
}

/// A cancel names the API's order ID, with size 0, and lands like a cancel
/// this account sent.
#[test]
fn a_cancel_names_the_api_order_id_and_lands() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    accept_forwarded(&mut venue, &fake);
    venue.cancel(cancel("test-order")).unwrap();
    let sent = fake.last();
    assert_eq!((sent.kind, sent.oid, sent.size), (5, Some(API_OID), 0));
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        2,
        vec![
            request_log(ACCOUNT, sent.rq, ORDER_ID, 4, 0, 0, 0),
            cancelled_log(1),
        ],
    ));
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::CancelAccepted { .. }]),
        "{events:?}"
    );
}

/// The chain can show an order before the API reports its ID: a cancel
/// requested meanwhile waits for it.
#[test]
fn a_cancel_before_the_api_order_id_waits_for_it() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    let rq = fake.last().rq;
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        1,
        vec![
            request_log(ACCOUNT, rq, 0, 0, PRICE, LOT, 0),
            placed_log(ORDER_ID, LOT, 1),
        ],
    ));
    assert!(matches!(&venue.poll()[..], [OrderEvent::Accepted { .. }]));
    venue.cancel(cancel("test-order")).unwrap();
    assert_eq!(fake.sent().len(), 1, "the cancel waits");
    // A second cancel of the same order is refused while one waits.
    assert!(venue.cancel(cancel("test-order")).is_err());
    fake.report(ForwardReport::Order {
        rq,
        oid: API_OID,
        status: 2,
        reason: 35,
    });
    venue.poll();
    let sent = fake.last();
    assert_eq!((sent.kind, sent.oid), (5, Some(API_OID)));
}

/// An order filled before its waiting cancel went out: the cancel is done.
#[test]
fn a_waiting_cancel_of_an_order_that_filled_is_accepted() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    let rq = fake.last().rq;
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        1,
        vec![
            request_log(ACCOUNT, rq, 0, 0, PRICE, LOT, 0),
            placed_log(ORDER_ID, LOT, 1),
        ],
    ));
    venue.poll();
    venue.cancel(cancel("test-order")).unwrap();
    venue.transport_mut().receipts.push_back(receipt(
        7,
        vec![maker_fill_log(ACCOUNT, ORDER_ID, PRICE, LOT, 10, 0)],
    ));
    let events = venue.poll();
    assert!(
        matches!(
            &events[..],
            [OrderEvent::Filled { .. }, OrderEvent::CancelAccepted { .. }]
        ),
        "{events:?}"
    );
    assert_eq!(fake.sent().len(), 1, "no cancel went out");
}

/// A change names the API's order ID; the API gives the changed order a new
/// ID, which the next cancel names.
#[test]
fn a_change_lands_in_place_and_the_new_api_order_id_is_used_after() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    accept_forwarded(&mut venue, &fake);
    venue.replace(replace()).unwrap();
    let change = fake.last();
    assert_eq!(
        (change.kind, change.oid, change.price, change.size),
        (7, Some(API_OID), Some(CHILD_PRICE), CHILD_LOT)
    );
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        2,
        vec![
            request_log(ACCOUNT, change.rq, ORDER_ID, 6, CHILD_PRICE, CHILD_LOT, 0),
            changed_log(ORDER_ID, CHILD_PRICE, CHILD_LOT, 1),
        ],
    ));
    fake.report(ForwardReport::Order {
        rq: change.rq,
        oid: API_OID + 7,
        status: 2,
        reason: 31,
    });
    let events = venue.poll();
    assert!(
        events.iter().any(|event| matches!(event, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == CHILD)),
        "{events:?}"
    );
    venue.cancel(cancel(CHILD)).unwrap();
    assert_eq!(fake.last().oid, Some(API_OID + 7));
}

/// Once polling has loaded a request's last block with nothing from it on
/// chain or from the API, it can no longer execute.
#[test]
fn a_request_past_its_last_block_is_rejected_as_not_sent() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    let last = fake.last().last_block;
    venue.transport_mut().loaded = last - 1;
    assert!(venue.poll().is_empty());
    venue.transport_mut().loaded = last;
    let events = venue.poll();
    assert!(
        matches!(
            &events[..],
            [OrderEvent::Rejected {
                reason: RejectReason::NotSent(_),
                ..
            }]
        ),
        "{events:?}"
    );
}

/// A request from this account that the venue did not forward means
/// someone else trades it: stop. Startup's own cancels are ignored.
#[test]
fn a_request_this_venue_did_not_forward_stops_it_but_startup_cancels_do_not() {
    let (mut venue, _fake) = forwarded_venue(HashSet::from([900]));
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        1,
        vec![request_log(ACCOUNT, 900, 12, 4, 0, 0, 0), cancelled_log(1)],
    ));
    assert!(venue.poll().is_empty());
    assert!(venue.check_health().is_ok());
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        2,
        vec![request_log(ACCOUNT, 901, 0, 0, PRICE, LOT, 0)],
    ));
    venue.poll();
    let error = venue.check_health().unwrap_err();
    assert!(error.message().contains("not forwarded"), "{error}");
}

/// Land the change of the resting order; returns the change's request.
fn landed_change(venue: &mut PerplExecutionVenue<Mock>, fake: &FakeForwarder) -> ForwardedOrder {
    venue.replace(replace()).unwrap();
    let change = fake.last();
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        2,
        vec![
            request_log(ACCOUNT, change.rq, ORDER_ID, 6, CHILD_PRICE, CHILD_LOT, 0),
            changed_log(ORDER_ID, CHILD_PRICE, CHILD_LOT, 1),
            batch_completed_log(2),
        ],
    ));
    fake.report(ForwardReport::Order {
        rq: change.rq,
        oid: API_OID + 7,
        status: 2,
        reason: 31,
    });
    let events = venue.poll();
    assert!(
        events.iter().any(|event| matches!(event, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == CHILD)),
        "{events:?}"
    );
    change
}

fn desc_id_too_low_log(last: u64, index: u64) -> ChainLog {
    error_log("OrderDescIdTooLow(uint256)", &[u(u128::from(last))], index)
}

/// Perpl's forwarder can put one of our requests on chain a second time,
/// in another transaction. The exchange refuses the copy as
/// `OrderDescIdTooLow`, so it changed nothing: the venue carries on, and
/// reads the next request in the same transaction as usual.
#[test]
fn a_request_the_exchange_refused_as_a_replay_is_ignored() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    accept_forwarded(&mut venue, &fake);
    let change = landed_change(&mut venue, &fake);
    venue.cancel(cancel(CHILD)).unwrap();
    let cancel_rq = fake.last().rq;
    assert_ne!(cancel_rq, change.rq);
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        3,
        vec![
            request_log(ACCOUNT, change.rq, ORDER_ID, 6, CHILD_PRICE, CHILD_LOT, 0),
            desc_id_too_low_log(change.rq, 1),
            request_log(ACCOUNT, cancel_rq, ORDER_ID, 4, 0, 0, 2),
            cancelled_log(3),
            batch_completed_log(4),
        ],
    ));
    let events = venue.poll();
    assert!(venue.check_health().is_ok(), "{:?}", venue.check_health());
    assert!(
        matches!(&events[..], [OrderEvent::CancelAccepted { internal_order_id, .. }] if internal_order_id.as_str() == CHILD),
        "{events:?}"
    );
}

/// Only the exchange's refusal shows a copy changed nothing. A request the
/// venue is not waiting on stops it if it took effect, even refused as well,
/// or if it failed for another reason.
#[test]
fn a_request_this_venue_is_not_waiting_on_passes_only_as_a_refused_replay() {
    for logs in [
        vec![
            desc_id_too_low_log(FIRST_RQ, 1),
            placed_log(ORDER_ID + 1, LOT, 2),
        ],
        vec![error_log(
            "OrderDoesNotExist(uint256,uint256)",
            &[u(10), u(30)],
            1,
        )],
        vec![batch_completed_log(1)],
    ] {
        let (mut venue, fake) = forwarded_venue(HashSet::new());
        let rq = accept_forwarded(&mut venue, &fake);
        let mut logs = logs;
        logs.insert(0, request_log(ACCOUNT, rq, 0, 0, PRICE, LOT, 0));
        venue
            .transport_mut()
            .receipts
            .push_back(forwarder_receipt(2, logs));
        venue.poll();
        let error = venue.check_health().unwrap_err();
        assert!(error.message().contains("not forwarded"), "{error}");
    }
}

fn exceeds_last_block_log(last: u64, index: u64) -> ChainLog {
    error_log(
        "ExceedsLastExecutionBlock(uint256)",
        &[u(u128::from(last))],
        index,
    )
}

/// Forward a post-only buy and let polling load its last block, so the venue
/// rejects it as not sent; returns the request.
fn expired_request(venue: &mut PerplExecutionVenue<Mock>, fake: &FakeForwarder) -> ForwardedOrder {
    venue.submit(submit(Side::Buy)).unwrap();
    let request = fake.last();
    venue.transport_mut().loaded = request.last_block;
    let events = venue.poll();
    assert!(
        matches!(
            &events[..],
            [OrderEvent::Rejected {
                reason: RejectReason::NotSent(_),
                ..
            }]
        ),
        "{events:?}"
    );
    request
}

/// Perpl's API can trail the chain, so the forwarder can put a request on
/// chain after its last block, once the venue has rejected it as not sent
/// (seen 2026-11-30, two blocks late). The exchange refuses it as
/// `ExceedsLastExecutionBlock`, so it changed nothing: the venue carries on.
#[test]
fn a_request_landing_after_the_venue_expired_it_is_ignored() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    let first = expired_request(&mut venue, &fake);
    venue
        .submit(SubmitOrderRequest {
            internal_order_id: InternalOrderId::from("next-order"),
            ..submit(Side::Buy)
        })
        .unwrap();
    let second = fake.last();
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        1,
        vec![
            request_log(ACCOUNT, first.rq, 0, 0, PRICE, LOT, 0),
            exceeds_last_block_log(first.last_block, 1),
            request_log(ACCOUNT, second.rq, 0, 0, PRICE, LOT, 2),
            placed_log(ORDER_ID, LOT, 3),
            batch_completed_log(4),
        ],
    ));
    let events = venue.poll();
    assert!(venue.check_health().is_ok(), "{:?}", venue.check_health());
    assert!(
        matches!(&events[..], [OrderEvent::Accepted { venue_order_id, .. }] if venue_order_id.as_str() == "30"),
        "{events:?}"
    );
}

/// The late refusal passes only for a request the venue expired, and only
/// if it is all the request's logs hold.
#[test]
fn a_late_refusal_passes_only_for_a_request_the_venue_expired() {
    // A request the venue never expired: it landed and was settled.
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    let rq = accept_forwarded(&mut venue, &fake);
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        2,
        vec![
            request_log(ACCOUNT, rq, 0, 0, PRICE, LOT, 0),
            exceeds_last_block_log(HEAD + TTL, 1),
        ],
    ));
    venue.poll();
    let error = venue.check_health().unwrap_err();
    assert!(error.message().contains("not forwarded"), "{error}");

    // An expired request that took effect, or failed for another reason.
    for outcome in [
        vec![placed_log(ORDER_ID, LOT, 1)],
        vec![error_log(
            "OrderDoesNotExist(uint256,uint256)",
            &[u(10), u(30)],
            1,
        )],
    ] {
        let (mut venue, fake) = forwarded_venue(HashSet::new());
        let request = expired_request(&mut venue, &fake);
        let mut logs = vec![request_log(ACCOUNT, request.rq, 0, 0, PRICE, LOT, 0)];
        logs.extend(outcome);
        venue
            .transport_mut()
            .receipts
            .push_back(forwarder_receipt(1, logs));
        venue.poll();
        let error = venue.check_health().unwrap_err();
        assert!(error.message().contains("not forwarded"), "{error}");
    }
}

#[test]
fn a_request_the_socket_cannot_take_is_rejected_as_not_sent() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    fake.0.lock().unwrap().refuse = true;
    let error = venue.submit(submit(Side::Buy)).unwrap_err();
    assert!(
        matches!(error.reject_reason(), RejectReason::NotSent(_)),
        "{error:?}"
    );
}

/// Fail the change of the resting order the way the API reports a change of
/// an order a fill took first; returns the change's request.
fn refused_change(venue: &mut PerplExecutionVenue<Mock>, fake: &FakeForwarder) -> ForwardedOrder {
    venue.replace(replace()).unwrap();
    let change = fake.last();
    fake.report(ForwardReport::Order {
        rq: change.rq,
        oid: 0,
        status: 7,
        reason: 21,
    });
    change
}

/// The API reports a request failed that ran on chain and failed there, a
/// change of an order a fill took first. Its rejection goes out at once, and
/// its request log, arriving later with only the failure, is expected.
#[test]
fn a_change_the_api_failed_can_still_land_failed_on_chain() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    accept_forwarded(&mut venue, &fake);
    venue.transport_mut().receipts.push_back(receipt(
        7,
        vec![maker_fill_log(ACCOUNT, ORDER_ID, PRICE, LOT, 10, 0)],
    ));
    let change = refused_change(&mut venue, &fake);
    let events = venue.poll();
    assert!(
        matches!(
            &events[..],
            [
                OrderEvent::Filled { .. },
                OrderEvent::Rejected { internal_order_id, reason: RejectReason::ReplacedOrderGone, .. }
            ] if internal_order_id.as_str() == CHILD
        ),
        "{events:?}"
    );

    venue.transport_mut().receipts.push_back(forwarder_receipt(
        2,
        vec![
            request_log(ACCOUNT, change.rq, ORDER_ID, 6, CHILD_PRICE, CHILD_LOT, 0),
            error_log("OrderDoesNotExist(uint256,uint256)", &[u(10), u(30)], 1),
            batch_completed_log(2),
        ],
    ));
    assert!(venue.poll().is_empty());
    assert!(venue.check_health().is_ok());
}

/// A fill frees the resting order's ID and the exchange gives it to another
/// account's order in the same block, so the change that follows, still
/// naming it, is refused as that account's. The order is gone, not the
/// account: the change is rejected as such, the fill lands, and the venue
/// keeps trading.
#[test]
fn a_change_refused_for_an_order_id_another_account_took_is_not_fatal() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    accept_forwarded(&mut venue, &fake);
    venue.replace(replace()).unwrap();
    let change = fake.last();
    fake.report(ForwardReport::Order {
        rq: change.rq,
        oid: 0,
        status: 7,
        reason: 50,
    });
    let events = venue.poll();
    assert!(
        events.iter().any(|event| matches!(
            event,
            OrderEvent::Rejected { internal_order_id, reason: RejectReason::OrderNotLive(_), .. }
                if internal_order_id.as_str() == CHILD
        )),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok(), "{:?}", venue.check_health());

    venue.transport_mut().receipts.push_back(receipt(
        7,
        vec![maker_fill_log(ACCOUNT, ORDER_ID, PRICE, LOT, 10, 0)],
    ));
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        2,
        vec![
            request_log(ACCOUNT, change.rq, ORDER_ID, 6, CHILD_PRICE, CHILD_LOT, 0),
            error_log(
                "WrongAccountForOrder(uint256,uint256,uint256)",
                &[u(10), u(30), u(99)],
                1,
            ),
            batch_completed_log(2),
        ],
    ));
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::Filled { .. }]),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok(), "{:?}", venue.check_health());
}

/// A request the API reported failed that then took effect on chain leaves
/// the strategy wrong about the book: stop.
#[test]
fn a_change_the_api_failed_that_lands_anyway_stops_the_venue() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    accept_forwarded(&mut venue, &fake);
    let change = refused_change(&mut venue, &fake);
    let events = venue.poll();
    assert!(
        events.iter().any(|event| matches!(event, OrderEvent::Rejected { internal_order_id, .. } if internal_order_id.as_str() == CHILD)),
        "{events:?}"
    );
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        2,
        vec![
            request_log(ACCOUNT, change.rq, ORDER_ID, 6, CHILD_PRICE, CHILD_LOT, 0),
            changed_log(ORDER_ID, CHILD_PRICE, CHILD_LOT, 1),
        ],
    ));
    venue.poll();
    let error = venue.check_health().unwrap_err();
    assert!(error.message().contains("took effect"), "{error}");
}

/// Once polling has loaded a failed request's last block, its log can no
/// longer arrive; one that does is a request this venue did not forward.
#[test]
fn a_failed_request_is_forgotten_once_its_last_block_is_loaded() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    accept_forwarded(&mut venue, &fake);
    let change = refused_change(&mut venue, &fake);
    venue.poll();
    venue.transport_mut().loaded = change.last_block;
    assert!(venue.poll().is_empty());
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        2,
        vec![
            request_log(ACCOUNT, change.rq, ORDER_ID, 6, CHILD_PRICE, CHILD_LOT, 0),
            error_log("OrderDoesNotExist(uint256,uint256)", &[u(10), u(30)], 1),
        ],
    ));
    venue.poll();
    let error = venue.check_health().unwrap_err();
    assert!(error.message().contains("not forwarded"), "{error}");
}

/// A sweep after a fatal error waits out the requests still in flight, so
/// none lands after its cancels; with none, it does not wait.
#[test]
fn the_fatal_sweep_waits_out_requests_in_flight() {
    use std::time::{Duration, Instant};
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    let started = Instant::now();
    venue.wait_out_forwarded(Duration::from_millis(200));
    assert!(started.elapsed() < Duration::from_millis(100));

    // The fake API's head never passes the request's last block.
    venue.submit(submit(Side::Buy)).unwrap();
    assert!(fake.last().last_block > HEAD);
    let started = Instant::now();
    venue.wait_out_forwarded(Duration::from_millis(200));
    assert!(started.elapsed() >= Duration::from_millis(200));
}

/// Forward a post-only buy and land it on chain without reporting its API oid,
/// so a subsequent cancel or replace must wait in `forwarding.waiting`.
fn accept_forwarded_without_api_oid(
    venue: &mut PerplExecutionVenue<Mock>,
    fake: &FakeForwarder,
) -> u64 {
    venue.submit(submit(Side::Buy)).unwrap();
    let rq = fake.last().rq;
    venue.transport_mut().receipts.push_back(forwarder_receipt(
        1,
        vec![
            request_log(ACCOUNT, rq, 0, 0, PRICE, LOT, 0),
            placed_log(ORDER_ID, LOT, 1),
            batch_completed_log(2),
        ],
    ));
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::Accepted { .. }]),
        "{events:?}"
    );
    // Drain the submit's timing.
    assert_eq!(venue.take_action_timings().len(), 1);
    rq
}

/// Waiting requests that settle without sending (!live, OID_WAIT timeout, or
/// dispatch failure) each emit a default timing once, and an
/// ORDER_DESC_ID_TOO_LOW retry does not emit a duplicate timing.
#[test]
fn forwarded_requests_are_timed_exactly_once_on_every_path() {
    use crate::perpl::forward::ORDER_DESC_ID_TOO_LOW;

    // 1. Waiting replace whose parent fills before the API reports its oid (!live).
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    accept_forwarded_without_api_oid(&mut venue, &fake);
    venue.replace(replace()).unwrap();
    assert!(venue.take_action_timings().is_empty());
    venue.transport_mut().receipts.push_back(receipt(
        7,
        vec![maker_fill_log(ACCOUNT, ORDER_ID, PRICE, LOT, 10, 0)],
    ));
    let events = venue.poll();
    assert!(
        matches!(
            &events[..],
            [
                OrderEvent::Filled { .. },
                OrderEvent::Rejected {
                    internal_order_id,
                    reason: RejectReason::ReplacedOrderGone,
                    ..
                }
            ] if internal_order_id.as_str() == CHILD
        ),
        "{events:?}"
    );
    let timings = venue.take_action_timings();
    assert_eq!(timings.len(), 1);
    assert_eq!(timings[0].internal_order_id.as_str(), CHILD);
    assert_eq!(timings[0].timing.send_start_ts, None);

    // 2. Waiting cancel that expires after OID_WAIT.
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    accept_forwarded_without_api_oid(&mut venue, &fake);
    venue.cancel(cancel("test-order")).unwrap();
    assert!(venue.take_action_timings().is_empty());
    venue.forwarding_mut().unwrap().expire_waiting();
    let events = venue.poll();
    assert!(
        matches!(
            &events[..],
            [OrderEvent::CancelRejected {
                reason: RejectReason::NotSent(_),
                ..
            }]
        ),
        "{events:?}"
    );
    let timings = venue.take_action_timings();
    assert_eq!(timings.len(), 1);
    assert_eq!(timings[0].internal_order_id.as_str(), "test-order");
    assert_eq!(timings[0].timing.send_start_ts, None);

    // 3. Waiting cancel whose API oid arrives, then dispatch fails.
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    let rq = accept_forwarded_without_api_oid(&mut venue, &fake);
    venue.cancel(cancel("test-order")).unwrap();
    assert!(venue.take_action_timings().is_empty());
    fake.0.lock().unwrap().refuse = true;
    fake.report(ForwardReport::Order {
        rq,
        oid: API_OID,
        status: 2,
        reason: 35,
    });
    let events = venue.poll();
    assert!(
        matches!(
            &events[..],
            [OrderEvent::CancelRejected {
                reason: RejectReason::NotSent(_),
                ..
            }]
        ),
        "{events:?}"
    );
    let timings = venue.take_action_timings();
    assert_eq!(timings.len(), 1);
    assert_eq!(timings[0].internal_order_id.as_str(), "test-order");
    assert_eq!(timings[0].timing.send_start_ts, None);

    // 4. ORDER_DESC_ID_TOO_LOW retry emits only one timing (from the first dispatch).
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    venue.submit(submit(Side::Buy)).unwrap();
    let first_rq = fake.last().rq;
    let first_timings = venue.take_action_timings();
    assert_eq!(first_timings.len(), 1);
    assert!(first_timings[0].timing.send_start_ts.is_some());
    fake.report(ForwardReport::Account {
        forwarding: true,
        last_forwarded: first_rq + 5,
    });
    fake.report(ForwardReport::Order {
        rq: first_rq,
        oid: 0,
        status: 7,
        reason: ORDER_DESC_ID_TOO_LOW,
    });
    assert!(venue.poll().is_empty());
    assert_eq!(fake.sent().len(), 2);
    assert!(venue.take_action_timings().is_empty());
}

/// A request still waiting for its API order ID when the venue turns fatal is
/// never sent, and is timed as such, once.
#[test]
fn a_request_waiting_at_a_fatal_is_timed_as_not_sent() {
    let (mut venue, fake) = forwarded_venue(HashSet::new());
    accept_forwarded_without_api_oid(&mut venue, &fake);
    venue.cancel(cancel("test-order")).unwrap();
    assert!(venue.take_action_timings().is_empty());
    fake.report(ForwardReport::Account {
        forwarding: false,
        last_forwarded: 0,
    });
    venue.poll();
    assert!(venue.check_health().is_err());
    let timings = venue.take_action_timings();
    assert_eq!(timings.len(), 1);
    assert_eq!(timings[0].internal_order_id.as_str(), "test-order");
    assert_eq!(timings[0].timing.send_start_ts, None);
    venue.poll();
    assert!(venue.take_action_timings().is_empty());
}
