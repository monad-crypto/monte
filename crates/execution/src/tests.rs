use super::*;
use algo_mm_actors::{ActorOrderStatus, InFlightIoc, OrderIntent, RestingOrder};
use algo_mm_core::venue_capabilities::{ModifySupport, VenueCapabilities, venue_capabilities};
use algo_mm_core::{
    ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId,
};

#[test]
fn maker_rebate_is_a_negative_fee_but_nonfinite_fees_are_rejected() {
    let internal_order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    let fill = OrderEvent::Filled {
        timestamp: 200,
        internal_order_id: internal_order_id.clone(),
        fill_id: "crystal-rebate".into(),
        liquidity: FillLiquidity::Passive,
        side: Side::Buy,
        price: 99.5,
        quantity: 1.0,
        fee_quote: -0.01,
        transaction_hash: None,
        left_book: false,
    };
    manager.apply_order_event(fill).unwrap();
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().fee_quote,
        -0.01
    );
    for fee_quote in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(
            manager
                .apply_order_event(OrderEvent::Filled {
                    timestamp: 201,
                    internal_order_id: internal_order_id.clone(),
                    fill_id: "invalid".into(),
                    liquidity: FillLiquidity::Passive,
                    side: Side::Buy,
                    price: 99.5,
                    quantity: 1.0,
                    fee_quote,
                    transaction_hash: None,
                    left_book: false,
                })
                .is_err()
        );
    }
}

#[test]
fn submit_limit_creates_pending_order_and_venue_request() {
    let mut manager = OrderManager::new("Strategy:test");

    let requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
                post_only: true,
            }],
            100,
        )
        .unwrap();

    let internal_order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    assert_eq!(
        requests,
        vec![OrderRequest::Submit(SubmitOrderRequest {
            timestamp: 100,
            internal_order_id: internal_order_id.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 99.5,
            quantity: 10.0,
            post_only: true,
        })]
    );

    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::PendingSubmit);
    assert_eq!(order.remaining_quantity, 10.0);
}

#[test]
fn accepted_and_cancel_lifecycle_updates_status() {
    let mut manager = manager_with_live_bid();
    let internal_order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");

    let requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            }],
            120,
        )
        .unwrap();

    assert_eq!(
        requests,
        vec![OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 120,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: Some(VenueOrderId::from("venue-1")),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
        })]
    );
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().status,
        OrderStatus::PendingCancel
    );

    let applied = manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 130,
            internal_order_id: internal_order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();

    assert!(applied.is_some());
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Canceled);
    assert_eq!(order.remaining_quantity, 0.0);
}

fn modify_bid(price: f64, quantity: f64) -> OrderIntent {
    OrderIntent::ModifyLimit {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side: Side::Buy,
        price,
        quantity,
    }
}

fn cancel_bid() -> OrderIntent {
    OrderIntent::Cancel {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side: Side::Buy,
    }
}

fn status(manager: &OrderManager, internal_order_id: &InternalOrderId) -> OrderStatus {
    manager.live_order(internal_order_id).unwrap().status
}

#[test]
fn modify_cancels_the_parent_and_submits_a_new_order() {
    let mut manager = manager_with_live_bid();
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");

    let requests = manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();

    assert_eq!(
        requests,
        vec![OrderRequest::Replace(ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: 120,
                internal_order_id: parent.clone(),
                venue_order_id: Some(VenueOrderId::from("venue-1")),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            },
            submit: SubmitOrderRequest {
                timestamp: 120,
                internal_order_id: child.clone(),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 99.25,
                quantity: 6.0,
                post_only: false,
            },
        })]
    );
    assert_eq!(status(&manager, &parent), OrderStatus::PendingCancel);
    assert_eq!(
        manager.live_order(&parent).unwrap().replaced_by,
        Some(child.clone())
    );
    let new_order = manager.live_order(&child).unwrap();
    assert_eq!(new_order.status, OrderStatus::PendingSubmit);
    assert_eq!(new_order.parent_internal_order_id, Some(parent.clone()));
    assert_eq!(
        manager.resting_orders_for(
            &ActorId::from("Quoter:q1"),
            &InstrumentId::from("KURU1.MONUSDC")
        ),
        vec![
            RestingOrder {
                internal_order_id: parent.clone(),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
                status: ActorOrderStatus::PendingCancel,
                parent_internal_order_id: None,
            },
            RestingOrder {
                internal_order_id: child.clone(),
                side: Side::Buy,
                price: 99.25,
                quantity: 6.0,
                status: ActorOrderStatus::PendingSubmit,
                parent_internal_order_id: Some(parent.clone()),
            },
        ]
    );

    let replacement = Replacement {
        parent: parent.clone(),
        child: child.clone(),
    };
    for event in replacement.accepted(130, VenueOrderId::from("venue-1"), None) {
        assert!(manager.apply_order_event(event).unwrap().is_some());
    }

    assert_eq!(status(&manager, &parent), OrderStatus::Canceled);
    let new_order = manager.live_order(&child).unwrap();
    assert_eq!(new_order.status, OrderStatus::Resting);
    assert_eq!(new_order.price, 99.25);
    assert_eq!(new_order.remaining_quantity, 6.0);
    assert_eq!(
        manager.resting_orders_for(
            &ActorId::from("Quoter:q1"),
            &InstrumentId::from("KURU1.MONUSDC")
        ),
        vec![RestingOrder {
            internal_order_id: child,
            side: Side::Buy,
            price: 99.25,
            quantity: 6.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: Some(parent),
        }]
    );
}

/// Only a modify names a parent. A cancel and a submit sent together, as in
/// `cancel_and_submit`, are two unrelated orders to the venue, so the new
/// order must not claim to replace the old one.
#[test]
fn cancel_and_submit_does_not_name_a_parent() {
    let mut manager = manager_with_live_bid();
    let old = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let new = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");

    let requests = manager
        .apply_intents(
            [
                OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 99.25,
                    quantity: 6.0,
                    post_only: true,
                },
            ],
            120,
        )
        .unwrap();

    assert!(matches!(
        &requests[..],
        [OrderRequest::Cancel(cancel), OrderRequest::Submit(submit)]
            if cancel.internal_order_id == old && submit.internal_order_id == new
    ));
    assert_eq!(manager.live_order(&old).unwrap().replaced_by, None);
    assert_eq!(
        manager.live_order(&new).unwrap().parent_internal_order_id,
        None
    );
}

#[test]
fn rejected_modify_leaves_the_parent_resting() {
    let mut manager = manager_with_live_bid();
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");
    manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();

    let replacement = Replacement {
        parent: parent.clone(),
        child: child.clone(),
    };
    for event in replacement.rejected(
        130,
        RejectReason::PostOnlyWouldCross("post-only order would cross".to_owned()),
        None,
    ) {
        assert!(manager.apply_order_event(event).unwrap().is_some());
    }

    assert_eq!(status(&manager, &parent), OrderStatus::Resting);
    assert_eq!(manager.live_order(&parent).unwrap().price, 99.5);
    assert_eq!(status(&manager, &child), OrderStatus::Rejected);
    // The failed modify is over: the parent is nobody's replacement target.
    assert_eq!(manager.live_order(&parent).unwrap().replaced_by, None);
}

#[test]
fn modify_of_an_order_that_fills_first_rejects_only_the_new_order() {
    let mut manager = manager_with_live_bid();
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");
    manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();

    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 125,
            internal_order_id: parent.clone(),
            fill_id: "fill-1".into(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: 99.5,
            quantity: 10.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    let replacement = Replacement {
        parent: parent.clone(),
        child: child.clone(),
    };
    manager
        .apply_order_event(replacement.parent_gone(130, None))
        .unwrap();

    assert_eq!(status(&manager, &parent), OrderStatus::Filled);
    assert_eq!(status(&manager, &child), OrderStatus::Rejected);
}

/// A crash seen live with a Quoter in `modify` mode: a cancel while a modify
/// was in flight, then the modify's confirmation. The orders of a modify cannot
/// be canceled or modified again until the venue answers, and the answer never
/// conflicts with them.
#[test]
fn modify_in_flight_waits_for_the_venue_before_the_next_action() {
    let mut manager = manager_with_live_bid().with_cancel_identifier_for_instrument(
        "KURU1.MONUSDC",
        CancelOrderIdentifier::VenueOrderId,
    );
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");
    manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();

    let requests = manager
        .apply_intents([cancel_bid(), modify_bid(99.0, 6.0)], 121)
        .unwrap();
    assert!(requests.is_empty());

    let replacement = Replacement {
        parent: parent.clone(),
        child: child.clone(),
    };
    for event in replacement.accepted(130, VenueOrderId::from("venue-1"), None) {
        manager.apply_order_event(event).unwrap();
    }
    let requests = manager.apply_intents([cancel_bid()], 131).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].internal_order_id(), &child);
    assert_eq!(status(&manager, &child), OrderStatus::PendingCancel);
}

fn live_bid_on(instrument: &str) -> OrderManager {
    let mut manager = OrderManager::new("Strategy:test");
    let requests = manager
        .apply_intents([submit_bid_on(instrument)], 100)
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 110,
            internal_order_id: requests[0].internal_order_id().clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();
    manager
}

fn submit_bid_on(instrument: &str) -> OrderIntent {
    OrderIntent::SubmitLimit {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from(instrument),
        side: Side::Buy,
        price: 99.5,
        quantity: 10.0,
        post_only: true,
    }
}

fn modify_bid_on(instrument: &str, price: f64) -> OrderIntent {
    OrderIntent::ModifyLimit {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from(instrument),
        side: Side::Buy,
        price,
        quantity: 10.0,
    }
}

/// Hyperliquid's venue as its adapter would trade it once it takes modifies.
fn hyperliquid_with_modify() -> VenueCapabilities {
    VenueCapabilities {
        modify: ModifySupport::Supported,
        ..venue_capabilities("HYPERLIQUID")
    }
}

/// Hyperliquid applies a modify to whichever order holds the client order ID
/// when it arrives, so the new order of an unanswered modify can be modified
/// again; the chain resolves to the last one.
#[test]
fn pipelined_modifies_chain_on_a_venue_that_allows_them() {
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut manager = live_bid_on(instrument)
        .with_venue_capabilities_for_instrument(instrument, hyperliquid_with_modify());
    let [parent, first, second, third] =
        [1, 2, 3, 4].map(|n| InternalOrderId::from(format!("Strategy:test|Quoter:q1|buy|{n}")));

    manager
        .apply_intents([modify_bid_on(instrument, 99.4)], 120)
        .unwrap();
    let requests = manager
        .apply_intents([modify_bid_on(instrument, 99.3)], 121)
        .unwrap();
    let [OrderRequest::Replace(replace)] = requests.as_slice() else {
        panic!("expected one replace, got {requests:?}");
    };
    assert_eq!(replace.cancel.internal_order_id, first);
    assert_eq!(replace.cancel.venue_order_id, None);
    assert_eq!(replace.submit.internal_order_id, second);
    assert_eq!(
        status(&manager, &first),
        OrderStatus::PendingSubmitAndCancel
    );

    let venue = || VenueOrderId::from("venue-1");
    for event in (Replacement {
        parent: parent.clone(),
        child: first.clone(),
    })
    .accepted(130, venue(), None)
    {
        manager.apply_order_event(event).unwrap();
    }
    assert_eq!(status(&manager, &first), OrderStatus::PendingCancel);
    for event in (Replacement {
        parent: first.clone(),
        child: second.clone(),
    })
    .accepted(131, venue(), None)
    {
        manager.apply_order_event(event).unwrap();
    }
    assert_eq!(status(&manager, &parent), OrderStatus::Canceled);
    assert_eq!(status(&manager, &first), OrderStatus::Canceled);
    assert_eq!(status(&manager, &second), OrderStatus::Resting);

    // A replacement that would cross cancels the order it replaces.
    manager
        .apply_intents([modify_bid_on(instrument, 99.6)], 140)
        .unwrap();
    for event in (Replacement {
        parent: second.clone(),
        child: third.clone(),
    })
    .canceled_without_child(
        150,
        RejectReason::PostOnlyWouldCross("crosses".to_owned()),
        None,
    ) {
        manager.apply_order_event(event).unwrap();
    }
    assert_eq!(status(&manager, &second), OrderStatus::Canceled);
    assert_eq!(status(&manager, &third), OrderStatus::Rejected);
    assert!(
        manager
            .resting_orders_for(&ActorId::from("Quoter:q1"), &InstrumentId::from(instrument))
            .is_empty()
    );
}

/// Elsewhere a modify waits for its answer, even where a pending order could
/// be cancelled (and on Hyperliquid, whose adapter has no modify yet), and
/// nowhere does a modify name a fresh unacknowledged submit.
#[test]
fn modifies_wait_for_their_answer_unless_the_venue_pipelines_them() {
    let mut crystal = live_bid_on("CRYSTAL.MONUSDC");
    crystal
        .apply_intents([modify_bid_on("CRYSTAL.MONUSDC", 99.4)], 120)
        .unwrap();
    assert!(
        crystal
            .apply_intents([modify_bid_on("CRYSTAL.MONUSDC", 99.3)], 121)
            .unwrap()
            .is_empty()
    );

    let mut table_hyperliquid = live_bid_on("HYPERLIQUID.MONUSDCP");
    table_hyperliquid
        .apply_intents([modify_bid_on("HYPERLIQUID.MONUSDCP", 99.4)], 120)
        .unwrap();
    assert!(
        table_hyperliquid
            .apply_intents([modify_bid_on("HYPERLIQUID.MONUSDCP", 99.3)], 121)
            .unwrap()
            .is_empty()
    );

    let mut hyperliquid = OrderManager::new("Strategy:test")
        .with_venue_capabilities_for_instrument("HYPERLIQUID.MONUSDCP", hyperliquid_with_modify());
    hyperliquid
        .apply_intents([submit_bid_on("HYPERLIQUID.MONUSDCP")], 100)
        .unwrap();
    assert!(
        hyperliquid
            .apply_intents([modify_bid_on("HYPERLIQUID.MONUSDCP", 99.4)], 101)
            .unwrap()
            .is_empty()
    );
}

/// A fill can arrive before the ack. Until the ack brings the venue order ID,
/// a venue that cancels by it cannot cancel the order, so it cannot replace it
/// either.
#[test]
fn modify_waits_for_the_venue_order_id_the_cancel_needs() {
    let mut manager = OrderManager::new("Strategy:test").with_cancel_identifier_for_instrument(
        "KURU1.MONUSDC",
        CancelOrderIdentifier::VenueOrderId,
    );
    let requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let parent = requests[0].internal_order_id().clone();
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 105,
            internal_order_id: parent.clone(),
            fill_id: "fill-1".into(),
            liquidity: FillLiquidity::Aggressive,
            side: Side::Buy,
            price: 99.5,
            quantity: 4.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    assert_eq!(status(&manager, &parent), OrderStatus::Resting);
    assert!(
        manager
            .apply_intents([modify_bid(99.25, 6.0)], 110)
            .unwrap()
            .is_empty()
    );

    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 111,
            internal_order_id: parent.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();
    let requests = manager
        .apply_intents([modify_bid(99.25, 6.0)], 112)
        .unwrap();
    assert!(matches!(requests.as_slice(), [OrderRequest::Replace(_)]));
}

#[test]
fn a_cancel_ack_after_expiry_changes_nothing() {
    let mut manager = manager_with_live_bid();
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 121,
            internal_order_id: parent.clone(),
            transaction_hash: None,
        })
        .unwrap();
    let applied = manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 122,
            internal_order_id: parent.clone(),
            transaction_hash: None,
        })
        .unwrap();
    assert!(applied.is_none());
    assert_eq!(status(&manager, &parent), OrderStatus::Expired);
}

#[test]
fn a_new_order_canceled_before_its_ack_returns_to_pending_submit_if_the_cancel_fails() {
    let mut manager = manager_with_live_bid();
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");
    manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();

    let requests = manager.apply_intents([cancel_bid()], 121).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].internal_order_id(), &child);
    assert_eq!(
        status(&manager, &child),
        OrderStatus::PendingSubmitAndCancel
    );

    manager
        .apply_order_event(OrderEvent::CancelRejected {
            timestamp: 122,
            internal_order_id: child.clone(),
            reason: RejectReason::OrderNotLive("unknown order".to_owned()),
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(status(&manager, &child), OrderStatus::PendingSubmit);
}

#[test]
fn default_internal_order_id_cancel_policy_can_cancel_before_submit_acceptance() {
    let mut manager = OrderManager::new("Strategy:test");
    let submit_requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = submit_requests[0].internal_order_id().clone();

    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            101,
        )
        .unwrap();
    assert_eq!(
        cancel_requests,
        vec![OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 101,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: None,
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Sell,
        })]
    );
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().status,
        OrderStatus::PendingSubmitAndCancel
    );

    let applied = manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 102,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();

    assert!(applied.is_some());
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::PendingCancel);
    assert_eq!(order.venue_order_id, Some(VenueOrderId::from("venue-1")));
    assert_eq!(order.updated_timestamp, 102);

    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 103,
            internal_order_id: internal_order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().status,
        OrderStatus::Canceled
    );
}

#[test]
fn venue_order_id_cancel_policy_waits_for_submit_acceptance() {
    let mut manager = OrderManager::new("Strategy:test").with_cancel_identifier_for_instrument(
        "KURU1.MONUSDC",
        CancelOrderIdentifier::VenueOrderId,
    );
    let submit_requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = submit_requests[0].internal_order_id().clone();

    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            101,
        )
        .unwrap();
    assert!(cancel_requests.is_empty());
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().status,
        OrderStatus::PendingSubmit
    );

    let applied = manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 102,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();

    assert!(applied.is_some());
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Resting);
    assert_eq!(order.venue_order_id, Some(VenueOrderId::from("venue-1")));
    assert_eq!(order.updated_timestamp, 102);

    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            103,
        )
        .unwrap();
    assert_eq!(
        cancel_requests,
        vec![OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 103,
            internal_order_id,
            venue_order_id: Some(VenueOrderId::from("venue-1")),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Sell,
        })]
    );
}

#[test]
fn pending_cancel_remains_cancelable_after_partial_fill() {
    let mut manager = OrderManager::new("Strategy:test");
    let submit_requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = submit_requests[0].internal_order_id().clone();

    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 101,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();
    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            102,
        )
        .unwrap();
    assert_eq!(cancel_requests.len(), 1);

    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 103,
            internal_order_id: internal_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Sell,
            price: 101.0,
            quantity: 3.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::PendingCancel);
    assert_eq!(order.remaining_quantity, 4.0);

    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 104,
            internal_order_id: internal_order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Canceled);
    assert_eq!(order.remaining_quantity, 0.0);
    assert_eq!(order.filled_quantity, 3.0);
}

/// The venue can fill part of an order and then cancel the rest, while
/// telling us about the cancel first (on KURU2, a cancel's receipt beats the
/// market data carrying the trade a block earlier). The late fill still
/// counts, up to what the order never filled, and the order stays canceled.
#[test]
fn a_fill_after_the_cancel_is_acknowledged_still_counts() {
    let mut manager = OrderManager::new("Strategy:test");
    let internal_order_id = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                post_only: true,
            }],
            100,
        )
        .unwrap()[0]
        .internal_order_id()
        .clone();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 101,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();
    manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            102,
        )
        .unwrap();
    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 104,
            internal_order_id: internal_order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    let fill = |fill_id: &str, side: Side, quantity: f64| OrderEvent::Filled {
        timestamp: 105,
        internal_order_id: internal_order_id.clone(),
        fill_id: fill_id.to_owned(),
        liquidity: FillLiquidity::Passive,
        side,
        price: 101.0,
        quantity,
        fee_quote: 0.01,
        transaction_hash: None,
        left_book: false,
    };

    assert!(
        manager
            .apply_order_event(fill("late-1", Side::Sell, 3.0))
            .unwrap()
            .is_some()
    );
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Canceled);
    assert_eq!(order.remaining_quantity, 0.0);
    assert_eq!(order.filled_quantity, 3.0);
    assert_eq!(order.fee_quote, 0.01);
    assert!(!order.is_open());

    // Seen again, it changes nothing.
    assert!(
        manager
            .apply_order_event(fill("late-1", Side::Sell, 3.0))
            .unwrap()
            .is_none()
    );
    // It cannot be for more than the 4 the order never filled, nor the wrong side.
    assert!(
        manager
            .apply_order_event(fill("late-2", Side::Sell, 4.5))
            .is_err()
    );
    assert!(
        manager
            .apply_order_event(fill("late-3", Side::Buy, 1.0))
            .is_err()
    );
    assert!(
        manager
            .apply_order_event(fill("late-4", Side::Sell, 4.0))
            .unwrap()
            .is_some()
    );
    assert_eq!(
        manager
            .live_order(&internal_order_id)
            .unwrap()
            .filled_quantity,
        7.0
    );
}

#[test]
fn submit_rejection_after_pending_submit_cancel_marks_order_rejected() {
    let mut manager = OrderManager::new("Strategy:test");
    let submit_requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                post_only: true,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = submit_requests[0].internal_order_id().clone();

    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            101,
        )
        .unwrap();
    assert_eq!(cancel_requests.len(), 1);
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().status,
        OrderStatus::PendingSubmitAndCancel
    );

    manager
        .apply_order_event(OrderEvent::Rejected {
            timestamp: 102,
            internal_order_id: internal_order_id.clone(),
            reason: RejectReason::PostOnlyWouldCross(
                "post-only simulated order would cross resting liquidity".to_owned(),
            ),
            transaction_hash: None,
        })
        .unwrap();

    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Rejected);
    assert_eq!(order.remaining_quantity, 0.0);
}

#[test]
fn late_cancel_responses_after_full_fill_are_idempotent() {
    for cancel_response_accepted in [true, false] {
        let mut manager = OrderManager::new("Strategy:test");
        let submit_requests = manager
            .apply_intents(
                [OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 101.0,
                    quantity: 7.0,
                    post_only: false,
                }],
                100,
            )
            .unwrap();
        let internal_order_id = submit_requests[0].internal_order_id().clone();

        manager
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 101,
                internal_order_id: internal_order_id.clone(),
                venue_order_id: VenueOrderId::from("venue-1"),
                transaction_hash: None,
            })
            .unwrap();
        manager
            .apply_intents(
                [OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                }],
                102,
            )
            .unwrap();
        manager
            .apply_order_event(OrderEvent::Filled {
                timestamp: 103,
                internal_order_id: internal_order_id.clone(),
                fill_id: "fill-1".to_owned(),
                liquidity: FillLiquidity::Unknown,
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            })
            .unwrap();
        assert_eq!(
            manager.live_order(&internal_order_id).unwrap().status,
            OrderStatus::Filled,
        );

        let applied = if cancel_response_accepted {
            manager.apply_order_event(OrderEvent::CancelAccepted {
                timestamp: 104,
                internal_order_id: internal_order_id.clone(),
                transaction_hash: None,
            })
        } else {
            manager.apply_order_event(OrderEvent::CancelRejected {
                timestamp: 104,
                internal_order_id: internal_order_id.clone(),
                reason: RejectReason::OrderAlreadyFilled,
                transaction_hash: None,
            })
        }
        .unwrap();

        assert!(applied.is_none());
        let order = manager.live_order(&internal_order_id).unwrap();
        assert_eq!(order.status, OrderStatus::Filled);
        assert_eq!(order.remaining_quantity, 0.0);
        assert_eq!(order.filled_quantity, 7.0);
    }
}

fn cancel_rejected(
    timestamp: u64,
    internal_order_id: &InternalOrderId,
    reason: RejectReason,
) -> OrderEvent {
    OrderEvent::CancelRejected {
        timestamp,
        internal_order_id: internal_order_id.clone(),
        reason,
        transaction_hash: None,
    }
}

fn bid_fill(
    timestamp: u64,
    internal_order_id: &InternalOrderId,
    fill_id: &str,
    quantity: f64,
) -> OrderEvent {
    OrderEvent::Filled {
        timestamp,
        internal_order_id: internal_order_id.clone(),
        fill_id: fill_id.to_owned(),
        liquidity: FillLiquidity::Passive,
        side: Side::Buy,
        price: 99.5,
        quantity,
        fee_quote: 0.0,
        transaction_hash: None,
        left_book: false,
    }
}

/// A cancel refused because the order already filled takes it off the book
/// until that fill arrives: it is not cancelled or modified again, and its
/// fills still land. Any other cancel reject leaves it resting.
#[test]
fn cancel_rejected_as_already_filled_waits_for_the_fill() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let quoter = ActorId::from("Quoter:q1");
    let instrument = InstrumentId::from("KURU1.MONUSDC");

    let mut manager = manager_with_live_bid();
    manager.apply_intents([cancel_bid()], 120).unwrap();
    let applied = manager
        .apply_order_event(cancel_rejected(130, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    assert!(applied.is_some());
    assert_eq!(status(&manager, &bid), OrderStatus::PendingFill);
    assert_eq!(
        manager.resting_orders_for(&quoter, &instrument),
        vec![RestingOrder {
            internal_order_id: bid.clone(),
            side: Side::Buy,
            price: 99.5,
            quantity: 10.0,
            status: ActorOrderStatus::PendingCancel,
            parent_internal_order_id: None,
        }]
    );

    // Nothing more goes to the venue for it, however often it is asked.
    let requests = manager
        .apply_intents(
            [
                cancel_bid(),
                OrderIntent::CancelOrder {
                    actor_id: quoter.clone(),
                    instrument: instrument.clone(),
                    internal_order_id: bid.clone(),
                },
                modify_bid(99.25, 10.0),
                OrderIntent::CancelAllForActor {
                    actor_id: quoter.clone(),
                    instrument: instrument.clone(),
                },
            ],
            140,
        )
        .unwrap();
    assert!(requests.is_empty());
    assert!(
        manager
            .apply_order_event(cancel_rejected(141, &bid, RejectReason::OrderAlreadyFilled))
            .unwrap()
            .is_none()
    );

    // Its fill lands, in parts if need be.
    manager
        .apply_order_event(bid_fill(150, &bid, "fill-1", 4.0))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::PendingFill);
    assert_eq!(manager.live_order(&bid).unwrap().remaining_quantity, 6.0);
    manager
        .apply_order_event(bid_fill(151, &bid, "fill-2", 6.0))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);
    assert!(manager.resting_orders_for(&quoter, &instrument).is_empty());

    // Any other reason, such as a rate limit, says nothing about a fill.
    let mut manager = manager_with_live_bid();
    manager.apply_intents([cancel_bid()], 120).unwrap();
    manager
        .apply_order_event(cancel_rejected(
            130,
            &bid,
            RejectReason::VenueError("rate limited".to_owned()),
        ))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Resting);
}

/// A venue can close an order with a fill that leaves a remainder: KURU2 can
/// fill an order one raw size unit short and report it gone, dropping that
/// unit as dust. Subtracting the fills then leaves about 1e-10, so without
/// the venue's word the order waits in `PendingFill` for a fill that never
/// comes. A fill that left the book fills the order, whether the
/// already-filled cancel reject arrives before the last fill or after it.
#[test]
fn fill_that_left_the_book_fills_the_order_despite_a_remainder() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let last_fill = |left_book| {
        let mut fill = bid_fill(150, &bid, "fill-2", 0.000_876_543_2);
        if let OrderEvent::Filled {
            left_book: flag, ..
        } = &mut fill
        {
            *flag = left_book;
        }
        fill
    };
    let live = || {
        let mut manager = manager_with_live_bid_of(0.004);
        manager
            .apply_order_event(bid_fill(140, &bid, "fill-1", 0.003_123_456_7))
            .unwrap();
        manager.apply_intents([cancel_bid()], 145).unwrap();
        manager
    };

    // Without the venue's word, the remainder keeps it waiting.
    let mut manager = live();
    manager.apply_order_event(last_fill(false)).unwrap();
    manager
        .apply_order_event(cancel_rejected(160, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::PendingFill);
    assert!(manager.live_order(&bid).unwrap().remaining_quantity > 0.0);

    // The fill lands first; the reject that follows changes nothing.
    let mut manager = live();
    assert!(
        manager
            .apply_order_event(last_fill(true))
            .unwrap()
            .is_some()
    );
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);
    assert!(
        manager
            .apply_order_event(cancel_rejected(160, &bid, RejectReason::OrderAlreadyFilled))
            .unwrap()
            .is_none()
    );
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);

    // The reject lands first and the order waits; the fill ends the wait.
    let mut manager = live();
    manager
        .apply_order_event(cancel_rejected(148, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::PendingFill);
    manager.apply_order_event(last_fill(true)).unwrap();
    let order = manager.live_order(&bid).unwrap();
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!(order.remaining_quantity, 0.0);
    assert!((order.filled_quantity - 0.003_999_999_9).abs() < 1e-15);
}

/// What is left of an order is a running f64 difference, so after a partial
/// fill it can sit an ulp below the venue's figure for the last fill: a 1,000
/// order filled 376.7138423393 leaves 623.2861576606999, and the venue fills
/// 623.2861576607. That last fill fills the order rather than being refused,
/// whether it arrives while the order rests, after an already-filled cancel
/// reject, or after the cancel was acknowledged.
#[test]
fn last_fill_an_ulp_above_the_remainder_fills_the_order() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let (first, last) = (376.713_842_339_3, 623.286_157_660_7);
    let partly_filled = || {
        let mut manager = manager_with_live_bid_of(1000.0);
        manager
            .apply_order_event(bid_fill(140, &bid, "fill-1", first))
            .unwrap();
        assert!(manager.live_order(&bid).unwrap().remaining_quantity < last);
        manager
    };

    let mut manager = partly_filled();
    manager
        .apply_order_event(bid_fill(150, &bid, "fill-2", last))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);
    assert_eq!(manager.live_order(&bid).unwrap().remaining_quantity, 0.0);

    let mut manager = partly_filled();
    manager.apply_intents([cancel_bid()], 145).unwrap();
    manager
        .apply_order_event(cancel_rejected(148, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    manager
        .apply_order_event(bid_fill(150, &bid, "fill-2", last))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);

    let mut manager = manager_with_live_bid_of(1000.0);
    manager
        .apply_order_event(bid_fill(140, &bid, "fill-1", first))
        .unwrap();
    manager.apply_intents([cancel_bid()], 145).unwrap();
    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 148,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        })
        .unwrap();
    assert!(
        manager
            .apply_order_event(bid_fill(150, &bid, "fill-2", last))
            .unwrap()
            .is_some()
    );
    let order = manager.live_order(&bid).unwrap();
    assert_eq!(order.status, OrderStatus::Canceled);
    assert!((order.filled_quantity - 1000.0).abs() < 1e-9);

    // A fill really larger than what is left is still refused.
    let mut manager = partly_filled();
    assert!(
        manager
            .apply_order_event(bid_fill(150, &bid, "fill-2", last + 1e-6))
            .is_err()
    );
}

/// An order waiting in `PendingFill` (its cancel was refused because it left
/// the book) can end with its remainder expired rather than filled: the venue
/// matched part of it as it was placed and would not rest the rest.
#[test]
fn an_order_waiting_for_its_fill_can_expire_after_a_partial_fill() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    manager.apply_intents([cancel_bid()], 120).unwrap();
    manager
        .apply_order_event(cancel_rejected(130, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    manager
        .apply_order_event(bid_fill(140, &bid, "fill-1", 4.0))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::PendingFill);
    assert!(
        manager
            .apply_order_event(OrderEvent::Expired {
                timestamp: 150,
                internal_order_id: bid.clone(),
                transaction_hash: None,
            })
            .unwrap()
            .is_some()
    );
    let order = manager.live_order(&bid).unwrap();
    assert_eq!(order.status, OrderStatus::Expired);
    assert_eq!(order.filled_quantity, 4.0);
    assert_eq!(order.remaining_quantity, 0.0);
}

/// An order waiting in `PendingFill` can also expire with no fill at all: on
/// KURU2 a placement that matched nothing and would not rest is answered with
/// its accept, then Expired, and a cancel can be refused between the two.
#[test]
fn an_order_waiting_for_its_fill_can_expire_without_a_fill() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    manager.apply_intents([cancel_bid()], 120).unwrap();
    manager
        .apply_order_event(cancel_rejected(130, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 140,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        })
        .unwrap();
    let order = manager.live_order(&bid).unwrap();
    assert_eq!(order.status, OrderStatus::Expired);
    assert_eq!(order.filled_quantity, 0.0);
}

/// A fill that arrives after its order expired still happened, so it counts,
/// as after a cancel: a cancel refused as filled promised it, and the expiry
/// of the remainder overtook it. The order stays expired.
#[test]
fn a_fill_after_its_order_expired_still_counts() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    manager.apply_intents([cancel_bid()], 120).unwrap();
    manager
        .apply_order_event(cancel_rejected(130, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 140,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        })
        .unwrap();
    manager
        .apply_order_event(bid_fill(150, &bid, "fill-1", 4.0))
        .unwrap();
    let order = manager.live_order(&bid).unwrap();
    assert_eq!(order.status, OrderStatus::Expired);
    assert_eq!(order.filled_quantity, 4.0);
}

/// A cancel refused as already filled that arrives after the order ended (its
/// fills or its expiry came first) changes nothing.
#[test]
fn a_late_cancel_reject_leaves_an_ended_order_alone() {
    for end in ["filled", "expired"] {
        let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
        let mut manager = manager_with_live_bid();
        manager.apply_intents([cancel_bid()], 120).unwrap();
        let quantity = manager.live_order(&bid).unwrap().quantity;
        let ended = match end {
            "filled" => bid_fill(130, &bid, "fill-1", quantity),
            _ => OrderEvent::Expired {
                timestamp: 130,
                internal_order_id: bid.clone(),
                transaction_hash: None,
            },
        };
        manager.apply_order_event(ended).unwrap();
        let before = status(&manager, &bid);
        assert!(
            manager
                .apply_order_event(cancel_rejected(140, &bid, RejectReason::OrderAlreadyFilled))
                .unwrap()
                .is_none(),
            "{end}"
        );
        assert_eq!(status(&manager, &bid), before, "{end}");
    }
}

/// A modify sent as a cancel and a separate submit, of a bid that had just
/// filled, is answered with the parent's cancel refused as already filled and
/// the new order resting. The parent must not rest again, or the next modify
/// replaces it once more and stacks another bid.
#[test]
fn modify_of_an_already_filled_order_moves_on_to_the_new_order() {
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");
    let mut manager = manager_with_live_bid();
    manager
        .apply_intents([modify_bid(99.25, 10.0)], 120)
        .unwrap();
    manager
        .apply_order_event(cancel_rejected(
            130,
            &parent,
            RejectReason::OrderAlreadyFilled,
        ))
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 130,
            internal_order_id: child.clone(),
            venue_order_id: VenueOrderId::from("venue-2"),
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(status(&manager, &parent), OrderStatus::PendingFill);
    assert_eq!(manager.live_order(&parent).unwrap().replaced_by, None);
    assert_eq!(status(&manager, &child), OrderStatus::Resting);

    let requests = manager
        .apply_intents([modify_bid(99.0, 10.0)], 140)
        .unwrap();
    assert!(matches!(
        &requests[..],
        [OrderRequest::Replace(replace)] if replace.cancel.internal_order_id == child
    ));
}

#[test]
fn cancel_all_for_actor_only_cancels_matching_open_resting_orders() {
    let mut manager = OrderManager::new("Strategy:test");
    let requests = manager
        .apply_intents(
            [
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 5.0,
                    post_only: false,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 101.0,
                    quantity: 7.0,
                    post_only: false,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q2"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 102.0,
                    quantity: 11.0,
                    post_only: false,
                },
            ],
            100,
        )
        .unwrap();
    for request in requests {
        let internal_order_id = request.internal_order_id().clone();
        manager
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 101,
                internal_order_id,
                venue_order_id: VenueOrderId::from("venue"),
                transaction_hash: None,
            })
            .unwrap();
    }

    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::CancelAllForActor {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
            }],
            200,
        )
        .unwrap();

    assert_eq!(cancel_requests.len(), 2);
    assert!(matches!(cancel_requests[0], OrderRequest::Cancel(_)));
    assert!(matches!(cancel_requests[1], OrderRequest::Cancel(_)));
    assert_eq!(
        manager
            .resting_orders_for(
                &ActorId::from("Quoter:q2"),
                &InstrumentId::from("KURU1.MONUSDC")
            )
            .len(),
        1
    );
}

#[test]
fn ioc_submit_can_fill_partially_and_expire_remaining_quantity() {
    let mut manager = OrderManager::new("Strategy:test");
    let requests = manager
        .apply_intents(
            [OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 100.5,
                quantity: 12.0,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = requests[0].internal_order_id().clone();

    assert_eq!(
        manager
            .live_order(&internal_order_id)
            .unwrap()
            .time_in_force,
        TimeInForce::Ioc
    );
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 101,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-ioc"),
            transaction_hash: None,
        })
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 102,
            internal_order_id: internal_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Sell,
            price: 100.6,
            quantity: 5.0,
            fee_quote: 0.02,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();

    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Resting);
    assert_eq!(order.filled_quantity, 5.0);
    assert_eq!(order.remaining_quantity, 7.0);

    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 103,
            internal_order_id: internal_order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();

    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Expired);
    assert_eq!(order.remaining_quantity, 0.0);
}

#[test]
fn in_flight_ioc_counts_unanswered_ioc_quantity_per_side() {
    let mut manager = OrderManager::new("Strategy:test");
    let actor = ActorId::from("Aggressor:a1");
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let ioc = |side, quantity| OrderIntent::SubmitIoc {
        actor_id: actor.clone(),
        instrument: instrument.clone(),
        side,
        limit_price: 100.5,
        quantity,
    };
    let sell = manager.apply_intents([ioc(Side::Sell, 12.0)], 100).unwrap()[0]
        .internal_order_id()
        .clone();
    manager.apply_intents([ioc(Side::Buy, 3.0)], 100).unwrap();
    assert_eq!(
        manager.in_flight_ioc_for(&actor, &instrument),
        InFlightIoc {
            buy: 3.0,
            sell: 12.0,
            buy_limit: Some(100.5),
            sell_limit: Some(100.5),
        }
    );

    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 102,
            internal_order_id: sell.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Sell,
            price: 100.6,
            quantity: 5.0,
            fee_quote: 0.02,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    assert_eq!(manager.in_flight_ioc_for(&actor, &instrument).sell, 7.0);

    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 103,
            internal_order_id: sell,
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(
        manager.in_flight_ioc_for(&actor, &instrument),
        InFlightIoc {
            buy: 3.0,
            sell: 0.0,
            buy_limit: Some(100.5),
            sell_limit: None,
        }
    );
    assert!(manager.resting_orders_for(&actor, &instrument).is_empty());
}

#[test]
fn duplicate_events_are_idempotent() {
    let mut manager = manager_with_live_bid();
    let internal_order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let fill = OrderEvent::Filled {
        timestamp: 120,
        internal_order_id: internal_order_id.clone(),
        fill_id: "fill-1".to_owned(),
        liquidity: FillLiquidity::Unknown,
        side: Side::Buy,
        price: 99.0,
        quantity: 4.0,
        fee_quote: 0.01,
        transaction_hash: None,
        left_book: false,
    };

    assert!(manager.apply_order_event(fill.clone()).unwrap().is_some());
    assert!(manager.apply_order_event(fill).unwrap().is_none());

    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.filled_quantity, 4.0);
    assert_eq!(order.remaining_quantity, 6.0);
    assert_eq!(order.fee_quote, 0.01);
}

#[test]
fn resting_orders_exclude_iocs_and_completed_orders() {
    let mut manager = manager_with_live_bid();
    manager
        .apply_intents(
            [OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 101.0,
                quantity: 2.0,
            }],
            150,
        )
        .unwrap();

    assert_eq!(
        manager.resting_orders_for(
            &ActorId::from("Quoter:q1"),
            &InstrumentId::from("KURU1.MONUSDC")
        ),
        vec![RestingOrder {
            internal_order_id: InternalOrderId::from("Strategy:test|Quoter:q1|buy|1"),
            side: Side::Buy,
            price: 99.5,
            quantity: 10.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
        }]
    );
}

#[test]
fn terminal_gtc_orders_are_removed_from_resting_lookups() {
    let mut manager = manager_with_live_bid();
    let filled_order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 120,
            internal_order_id: filled_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Buy,
            price: 99.5,
            quantity: 10.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();

    assert_eq!(
        manager.resting_orders_for(
            &ActorId::from("Quoter:q1"),
            &InstrumentId::from("KURU1.MONUSDC")
        ),
        Vec::<RestingOrder>::new()
    );

    manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.0,
                quantity: 4.0,
                post_only: false,
            }],
            130,
        )
        .unwrap();

    assert_eq!(
        manager.resting_orders_for(
            &ActorId::from("Quoter:q1"),
            &InstrumentId::from("KURU1.MONUSDC")
        ),
        vec![RestingOrder {
            internal_order_id: InternalOrderId::from("Strategy:test|Quoter:q1|buy|2"),
            side: Side::Buy,
            price: 99.0,
            quantity: 4.0,
            status: ActorOrderStatus::PendingSubmit,
            parent_internal_order_id: None,
        }]
    );
}

fn manager_with_live_bid() -> OrderManager {
    manager_with_live_bid_of(10.0)
}

fn manager_with_live_bid_of(quantity: f64) -> OrderManager {
    let mut manager = OrderManager::new("Strategy:test");
    let requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.5,
                quantity,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = requests[0].internal_order_id().clone();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 110,
            internal_order_id,
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();
    manager
}

fn canceled_bid(canceled_at: u64) -> (OrderManager, InternalOrderId) {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    manager
        .apply_intents([cancel_bid()], canceled_at - 1)
        .unwrap();
    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: canceled_at,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        })
        .unwrap();
    (manager, bid)
}

/// A canceled order is kept for [`PRUNED_ORDER_RETENTION_NS`], so a fill
/// that arrives after its cancel still counts, then pruned the next time
/// intents are applied, so a long run does not keep every order it placed.
#[test]
fn canceled_order_is_pruned_after_its_retention() {
    let canceled_at = 1_000;
    let (mut manager, bid) = canceled_bid(canceled_at);

    let just_before = canceled_at + PRUNED_ORDER_RETENTION_NS - 1;
    manager.apply_intents([], just_before).unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Canceled);
    // A fill after the cancel still lands within the retention.
    manager
        .apply_order_event(bid_fill(just_before, &bid, "late-fill", 4.0))
        .unwrap();
    assert_eq!(manager.live_order(&bid).unwrap().filled_quantity, 4.0);

    manager
        .apply_intents([], canceled_at + PRUNED_ORDER_RETENTION_NS)
        .unwrap();
    assert!(manager.live_order(&bid).is_none());
    assert!(manager.orders().is_empty());
}

/// An order that filled, or is still open, is kept however long ago it
/// last changed.
#[test]
fn filled_and_open_orders_are_kept() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    manager
        .apply_order_event(bid_fill(120, &bid, "fill", 10.0))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);
    manager
        .apply_intents([], 120 + 10 * PRUNED_ORDER_RETENTION_NS)
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);

    let mut manager = manager_with_live_bid();
    manager
        .apply_intents([], 110 + 10 * PRUNED_ORDER_RETENTION_NS)
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Resting);
}

/// A rejected or expired order is pruned on the same schedule as a canceled
/// one, from when it was rejected or expired.
#[test]
fn rejected_and_expired_orders_are_pruned_after_their_retention() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let ended_at = 1_000;

    let mut rejected = OrderManager::new("Strategy:test");
    rejected
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
                post_only: true,
            }],
            ended_at - 1,
        )
        .unwrap();
    rejected
        .apply_order_event(OrderEvent::Rejected {
            timestamp: ended_at,
            internal_order_id: bid.clone(),
            reason: RejectReason::PostOnlyWouldCross("post-only order would cross".to_owned()),
            transaction_hash: None,
        })
        .unwrap();

    let mut expired = manager_with_live_bid();
    expired
        .apply_order_event(OrderEvent::Expired {
            timestamp: ended_at,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        })
        .unwrap();

    for (mut manager, ended_status) in [
        (rejected, OrderStatus::Rejected),
        (expired, OrderStatus::Expired),
    ] {
        manager
            .apply_intents([], ended_at + PRUNED_ORDER_RETENTION_NS - 1)
            .unwrap();
        assert_eq!(status(&manager, &bid), ended_status);
        manager
            .apply_intents([], ended_at + PRUNED_ORDER_RETENTION_NS)
            .unwrap();
        assert!(manager.live_order(&bid).is_none(), "{ended_status:?}");
        // A late event for it is ignored.
        assert_eq!(
            manager
                .apply_order_event(OrderEvent::Expired {
                    timestamp: ended_at + PRUNED_ORDER_RETENTION_NS + 1,
                    internal_order_id: bid.clone(),
                    transaction_hash: None,
                })
                .unwrap(),
            None
        );
    }
}

/// A late event for an order already pruned is ignored, not an error that
/// would stop the strategy. An id this manager never issued still is one.
#[test]
fn late_event_for_a_pruned_order_is_ignored() {
    let canceled_at = 1_000;
    let (mut manager, bid) = canceled_bid(canceled_at);
    let after = canceled_at + PRUNED_ORDER_RETENTION_NS;
    manager.apply_intents([], after).unwrap();
    assert!(manager.live_order(&bid).is_none());

    for event in [
        OrderEvent::CancelAccepted {
            timestamp: after + 1,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        },
        cancel_rejected(
            after + 2,
            &bid,
            RejectReason::VenueError("rate limited".to_owned()),
        ),
        bid_fill(after + 3, &bid, "very-late-fill", 1.0),
    ] {
        assert_eq!(manager.apply_order_event(event).unwrap(), None);
    }

    for unknown in [
        "Strategy:test|Quoter:q1|buy|2",
        "Strategy:other|Quoter:q1|buy|1",
        "not-an-order",
    ] {
        let error = manager
            .apply_order_event(bid_fill(after, &InternalOrderId::from(unknown), "x", 1.0))
            .unwrap_err();
        assert!(
            matches!(error, OrderManagerError::UnknownOrder(_)),
            "{unknown}"
        );
    }
}
