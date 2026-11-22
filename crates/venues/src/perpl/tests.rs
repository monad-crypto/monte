use super::*;
use crate::evm::abi::{event_topic_hex, int_word, uint_word};
use crate::evm::transport::ChainLog;
use crate::evm::transport::mock::Mock;
use algo_mm_core::{
    ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId,
};
use algo_mm_execution::{
    CANCEL_BATCH_ROLLBACK_REASON, CancelOrderRequest, ExecutionVenue, FillLiquidity, OrderEvent,
    REPLACED_ORDER_GONE_REASON, ReplaceOrderRequest, SubmitOrderRequest,
};

const ACCOUNT: u64 = 4734;
const OTHER: u64 = 5356;
const PERP: u64 = 10;
/// 0.015 at MON's six price decimals.
const PRICE: u128 = 15_000;
const LOT: u128 = 1_000;
const ORDER_ID: u64 = 30;
const LEVERAGE: u128 = 500;

pub(super) fn params() -> PerplMarketParams {
    PerplMarketParams {
        instrument: InstrumentId::from("PERPL.MONAUSDP"),
        perp_id: PERP,
        price_decimals: 6,
        lot_decimals: 0,
        collateral_decimals: 6,
    }
}

fn venue() -> PerplExecutionVenue<Mock> {
    PerplExecutionVenue::new(
        Mock::default(),
        params(),
        DEFAULT_EXCHANGE.into(),
        ACCOUNT,
        LEVERAGE,
    )
    .unwrap()
}

pub(super) fn submit(side: Side) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from("test-order"),
        actor_id: ActorId::from("test"),
        instrument: params().instrument,
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: 0.015,
        quantity: 1000.0,
        post_only: true,
    }
}

fn ioc(side: Side, price: f64, quantity: f64) -> SubmitOrderRequest {
    SubmitOrderRequest {
        internal_order_id: InternalOrderId::from("ioc"),
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price,
        quantity,
        post_only: false,
        ..submit(side)
    }
}

fn cancel(internal_order_id: &str) -> CancelOrderRequest {
    let request = submit(Side::Buy);
    CancelOrderRequest {
        timestamp: 2,
        internal_order_id: InternalOrderId::from(internal_order_id),
        venue_order_id: None,
        actor_id: request.actor_id,
        instrument: request.instrument,
        side: Side::Buy,
    }
}

const CHILD: &str = "test-order-2";
const CHILD_PRICE: u128 = 15_100;
const CHILD_LOT: u128 = 1_200;

pub(super) fn replace() -> ReplaceOrderRequest {
    ReplaceOrderRequest {
        cancel: cancel("test-order"),
        submit: SubmitOrderRequest {
            internal_order_id: InternalOrderId::from(CHILD),
            price: 0.0151,
            quantity: 1200.0,
            ..submit(Side::Buy)
        },
    }
}

fn log(signature: &str, words: &[[u8; 32]], index: u64) -> ChainLog {
    ChainLog {
        address: DEFAULT_EXCHANGE.to_ascii_lowercase(),
        topics: vec![event_topic_hex(signature)],
        data: format!("0x{}", hex::encode(words.concat())),
        log_index: format!("0x{index:x}"),
        removed: false,
    }
}

fn u(value: u128) -> [u8; 32] {
    uint_word(value)
}

/// `OrderRequestV2` as the exchange logs it, with an empty extension.
#[allow(clippy::too_many_arguments)]
fn request_log(
    account: u64,
    desc_id: u64,
    order_id: u64,
    order_type: u8,
    price: u128,
    lot: u128,
    index: u64,
) -> ChainLog {
    let mut words = vec![
        u(u128::from(PERP)),
        u(u128::from(account)),
        u(u128::from(desc_id)),
        u(u128::from(order_id)),
        u(u128::from(order_type)),
        u(price),
        u(lot),
    ];
    words.extend([u(0); 9]);
    // The extension's offset and length.
    words.extend([u(18 * 32), u(0)]);
    log(
        "OrderRequestV2(uint256,uint256,uint256,uint256,uint8,uint256,uint256,uint256,bool,bool,bool,uint256,uint256,uint256,uint256,uint256,uint256,bytes)",
        &words,
        index,
    )
}

fn placed_log(order_id: u64, lot: u128, index: u64) -> ChainLog {
    log(
        "OrderPlaced(uint256,uint256,uint256,int256,uint256)",
        &[u(u128::from(order_id)), u(lot), u(3_000_000), u(0), u(1)],
        index,
    )
}

fn changed_log(order_id: u64, price: u128, lot: u128, index: u64) -> ChainLog {
    log(
        "OrderChanged(uint256,uint256,uint256,uint256,uint256,uint256)",
        &[u(u128::from(order_id)), u(price), u(lot), u(0), u(0), u(1)],
        index,
    )
}

fn cancelled_log(index: u64) -> ChainLog {
    log(
        "OrderCancelled(uint256,int256,uint256)",
        &[u(0), u(0), u(1)],
        index,
    )
}

fn batch_completed_log(index: u64) -> ChainLog {
    log("OrderBatchCompleted(uint256)", &[u(100_000)], index)
}

fn maker_fill_log(
    account: u64,
    order_id: u64,
    price: u128,
    lot: u128,
    fee: u128,
    index: u64,
) -> ChainLog {
    log(
        "MakerOrderFilledV2(uint256,uint256,uint256,uint256,uint256,uint256,uint256,int256,uint256,uint256,uint256)",
        &[
            u(u128::from(PERP)),
            u(u128::from(account)),
            u(u128::from(order_id)),
            u(price),
            u(lot),
            u(fee),
            u(0),
            int_word(-5),
            u(1),
            u(0),
            u(0),
        ],
        index,
    )
}

fn taker_fill_log(lot: u128, fee: u128, index: u64) -> ChainLog {
    log(
        "TakerOrderFilledV2(uint256,uint256,uint256,uint256,uint256,int256,uint256,uint256,uint256)",
        &[u(0), u(0), u(0), u(lot), u(fee), u(0), u(1), u(0), u(0)],
        index,
    )
}

fn error_log(signature: &str, words: &[[u8; 32]], index: u64) -> ChainLog {
    log(signature, words, index)
}

fn receipt(hash: u64, logs: Vec<ChainLog>) -> ChainReceipt {
    ChainReceipt {
        transaction_hash: format!("0x{hash:064x}"),
        timestamp: hash + 10,
        success: true,
        logs,
    }
}

/// The `orderDescId` the venue sent with its `sent`-th request (from 1).
fn desc_id(venue: &PerplExecutionVenue<Mock>, sent: usize) -> u64 {
    let data = &venue.transport().sent[sent - 1];
    // Selector, offset, revertOnFail, length, then the tuple.
    let word = &data[4 + 3 * 32..4 + 4 * 32];
    u64::from_be_bytes(word[24..].try_into().unwrap())
}

/// Rest a post-only buy of `LOT` at `PRICE` as exchange order `ORDER_ID`.
fn accept(venue: &mut PerplExecutionVenue<Mock>) {
    venue.submit(submit(Side::Buy)).unwrap();
    let sent = venue.transport().sent.len();
    let id = desc_id(venue, sent);
    venue.transport_mut().receipts.push_back(receipt(
        sent as u64,
        vec![
            request_log(ACCOUNT, id, 0, 0, PRICE, LOT, 0),
            placed_log(ORDER_ID, LOT, 1),
            batch_completed_log(2),
        ],
    ));
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::Accepted { venue_order_id, .. }] if venue_order_id.as_str() == "30"),
        "{events:?}"
    );
}

/// Python's `eth_abi` encodes the same request to the same call data.
#[test]
fn encodes_exec_orders_as_eth_abi_does() {
    let place = PerplCall::Place {
        side: Side::Buy,
        price: 15_000,
        lot: 1_000,
    };
    assert_eq!(
        hex::encode(place.encode(10, 1_784_207_237_921, 500)),
        "39435dac\
         0000000000000000000000000000000000000000000000000000000000000040\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000001\
         0000000000000000000000000000000000000000000000000000019f6b09e321\
         000000000000000000000000000000000000000000000000000000000000000a\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000003a98\
         00000000000000000000000000000000000000000000000000000000000003e8\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000001\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000000\
         00000000000000000000000000000000000000000000000000000000000001f4\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000000\
         00000000000000000000000000000000000000000000000000000000000003e8"
    );
    let change = PerplCall::Change {
        order_id: 282,
        price: 817_802,
        lot: 122,
    };
    assert_eq!(
        hex::encode(change.encode(1, 7, 250)),
        "39435dac\
         0000000000000000000000000000000000000000000000000000000000000040\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000001\
         0000000000000000000000000000000000000000000000000000000000000007\
         0000000000000000000000000000000000000000000000000000000000000001\
         0000000000000000000000000000000000000000000000000000000000000006\
         000000000000000000000000000000000000000000000000000000000000011a\
         00000000000000000000000000000000000000000000000000000000000c7a8a\
         000000000000000000000000000000000000000000000000000000000000007a\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000001\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000000\
         00000000000000000000000000000000000000000000000000000000000000fa\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000000\
         00000000000000000000000000000000000000000000000000000000000003e8"
    );
}

#[test]
fn units_are_exact_or_refused() {
    let params = params();
    assert_eq!(params.raw_price(0.021729).unwrap(), 21_729);
    assert!(params.raw_price(0.0217291).is_err());
    assert_eq!(params.raw_lot(250.0).unwrap(), 250);
    assert!(params.raw_lot(250.5).is_err());
    assert!(params.raw_lot(0.0).is_err());
    // The exchange keeps a price in 32 bits.
    assert!(params.raw_price(4_294.967_296).is_err());
}

#[test]
fn a_post_only_order_is_accepted_under_the_exchange_order_id() {
    let mut venue = venue();
    accept(&mut venue);
    let sent = &venue.transport().sent[0];
    assert_eq!(
        &sent[..4],
        &crate::evm::abi::function_selector(abi::EXEC_ORDERS)
    );
    assert_eq!(venue.transport().gas_limits, [450_000]);
}

#[test]
fn a_gtc_order_must_be_post_only() {
    let mut venue = venue();
    let request = SubmitOrderRequest {
        post_only: false,
        ..submit(Side::Buy)
    };
    assert!(venue.submit(request).is_err());
    assert!(venue.transport().sent.is_empty());
}

/// A request that fails is logged, not reverted, and its log names why.
#[test]
fn a_crossing_post_only_order_is_rejected_with_the_logged_reason() {
    let mut venue = venue();
    venue.submit(submit(Side::Buy)).unwrap();
    let id = desc_id(&venue, 1);
    venue.transport_mut().receipts.push_back(receipt(
        1,
        vec![
            request_log(ACCOUNT, id, 0, 0, PRICE, LOT, 0),
            error_log("OrderPostFailed(uint256)", &[u(12)], 1),
            batch_completed_log(2),
        ],
    ));
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::Rejected { reason, .. }] if reason.message().contains("OrderPostFailed")),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok());
}

#[test]
fn a_reverted_transaction_is_rejected() {
    let mut venue = venue();
    venue.submit(submit(Side::Buy)).unwrap();
    venue.transport_mut().receipts.push_back(ChainReceipt {
        success: false,
        ..receipt(1, Vec::new())
    });
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::Rejected { reason, .. }] if reason.message().contains("reverted")),
        "{events:?}"
    );
}

/// Other users' fills of the resting order arrive in their own transactions,
/// with the maker's fee.
#[test]
fn maker_fills_from_other_transactions_fill_the_resting_order() {
    let mut venue = venue();
    accept(&mut venue);
    venue.transport_mut().receipts.extend([
        receipt(
            5,
            vec![
                // Another account's request; its fills of others are not ours.
                request_log(OTHER, 1, 0, 1, 14_000, 700, 3),
                maker_fill_log(OTHER + 1, 9, 15_000, 100, 1, 4),
                maker_fill_log(ACCOUNT, ORDER_ID, PRICE, 400, 250, 5),
            ],
        ),
        receipt(
            6,
            vec![maker_fill_log(ACCOUNT, ORDER_ID, PRICE, 600, 375, 2)],
        ),
    ]);
    let events = venue.poll();
    let fills: Vec<_> = events
        .iter()
        .map(|event| match event {
            OrderEvent::Filled {
                liquidity,
                side,
                price,
                quantity,
                fee_quote,
                fill_id,
                ..
            } => {
                assert_eq!(*liquidity, FillLiquidity::Passive);
                assert_eq!(*side, Side::Buy);
                assert!((price - 0.015).abs() < 1e-12);
                (*quantity, *fee_quote, fill_id.clone())
            }
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(fills.len(), 2);
    assert_eq!((fills[0].0, fills[0].1), (400.0, 0.000250));
    assert_eq!(fills[0].2, format!("0x{:064x}:5", 5));
    assert_eq!((fills[1].0, fills[1].1), (600.0, 0.000375));
    assert!(venue.has_left_book(&InternalOrderId::from("test-order")));
}

#[test]
fn a_fill_of_an_unknown_order_stops_the_venue() {
    let mut venue = venue();
    accept(&mut venue);
    venue.transport_mut().receipts.push_back(receipt(
        5,
        vec![maker_fill_log(ACCOUNT, 31, PRICE, 1, 0, 0)],
    ));
    assert!(venue.poll().is_empty());
    assert!(venue.check_health().is_err());
}

#[test]
fn a_cancel_is_accepted_from_its_log() {
    let mut venue = venue();
    accept(&mut venue);
    venue.cancel(cancel("test-order")).unwrap();
    assert_eq!(venue.transport().gas_limits[1], 300_000);
    let id = desc_id(&venue, 2);
    venue.transport_mut().receipts.push_back(receipt(
        2,
        vec![
            request_log(ACCOUNT, id, ORDER_ID, 4, 0, 0, 0),
            cancelled_log(1),
            batch_completed_log(2),
        ],
    ));
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::CancelAccepted { .. }]),
        "{events:?}"
    );
}

/// The order filled before the cancel landed, so the exchange no longer has it.
#[test]
fn a_cancel_after_the_order_filled_is_accepted() {
    let mut venue = venue();
    accept(&mut venue);
    venue.cancel(cancel("test-order")).unwrap();
    let id = desc_id(&venue, 2);
    venue.transport_mut().receipts.extend([
        receipt(5, vec![maker_fill_log(ACCOUNT, ORDER_ID, PRICE, LOT, 0, 0)]),
        receipt(
            2,
            vec![
                request_log(ACCOUNT, id, ORDER_ID, 4, 0, 0, 0),
                error_log("OrderDoesNotExist(uint256,uint256)", &[u(10), u(30)], 1),
            ],
        ),
    ]);
    let events = venue.poll();
    assert!(
        matches!(
            &events[..],
            [OrderEvent::Filled { .. }, OrderEvent::CancelAccepted { .. }]
        ),
        "{events:?}"
    );
}

#[test]
fn a_failed_cancel_of_a_resting_order_is_rejected() {
    let mut venue = venue();
    accept(&mut venue);
    venue.cancel(cancel("test-order")).unwrap();
    let id = desc_id(&venue, 2);
    venue.transport_mut().receipts.push_back(receipt(
        2,
        vec![
            request_log(ACCOUNT, id, ORDER_ID, 4, 0, 0, 0),
            error_log("UnableToCancelOrder(uint256,uint256)", &[u(10), u(30)], 1),
        ],
    ));
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::CancelRejected { reason, .. }] if reason.message().contains("UnableToCancelOrder")),
        "{events:?}"
    );
}

/// A replace is one `Change`: the parent is cancelled and the child rests
/// under the same exchange order ID, which later fills are for.
#[test]
fn a_replace_changes_the_order_in_place() {
    let mut venue = venue();
    accept(&mut venue);
    venue.replace(replace()).unwrap();
    assert_eq!(venue.transport().gas_limits[1], 400_000);
    let id = desc_id(&venue, 2);
    venue.transport_mut().receipts.extend([
        receipt(
            2,
            vec![
                request_log(ACCOUNT, id, ORDER_ID, 6, CHILD_PRICE, CHILD_LOT, 0),
                changed_log(ORDER_ID, CHILD_PRICE, CHILD_LOT, 1),
                batch_completed_log(2),
            ],
        ),
        receipt(
            7,
            vec![maker_fill_log(ACCOUNT, ORDER_ID, CHILD_PRICE, 200, 0, 0)],
        ),
    ]);
    let events = venue.poll();
    match &events[..] {
        [
            OrderEvent::CancelAccepted {
                internal_order_id: parent,
                ..
            },
            OrderEvent::Accepted {
                internal_order_id: child,
                venue_order_id,
                ..
            },
            OrderEvent::Filled {
                internal_order_id: filled,
                quantity,
                ..
            },
        ] => {
            assert_eq!(parent.as_str(), "test-order");
            assert_eq!(child.as_str(), CHILD);
            assert_eq!(venue_order_id, &VenueOrderId::from("30"));
            assert_eq!(filled.as_str(), CHILD);
            assert_eq!(*quantity, 200.0);
        }
        other => panic!("unexpected {other:?}"),
    }
}

/// A change that would cross leaves the parent as it was.
#[test]
fn a_failed_change_leaves_the_parent_resting() {
    let mut venue = venue();
    accept(&mut venue);
    venue.replace(replace()).unwrap();
    let id = desc_id(&venue, 2);
    venue.transport_mut().receipts.push_back(receipt(
        2,
        vec![
            request_log(ACCOUNT, id, ORDER_ID, 6, CHILD_PRICE, CHILD_LOT, 0),
            error_log("CrossesBook(uint256,bool)", &[u(15_050), u(0)], 1),
        ],
    ));
    let events = venue.poll();
    match &events[..] {
        [
            OrderEvent::CancelRejected {
                reason: rollback, ..
            },
            OrderEvent::Rejected { reason, .. },
        ] => {
            assert_eq!(rollback, CANCEL_BATCH_ROLLBACK_REASON);
            assert!(reason.message().contains("CrossesBook"), "{reason}");
        }
        other => panic!("unexpected {other:?}"),
    }
    // The parent still rests and can be replaced again.
    venue
        .replace(ReplaceOrderRequest {
            submit: SubmitOrderRequest {
                internal_order_id: InternalOrderId::from("test-order-3"),
                ..replace().submit
            },
            ..replace()
        })
        .unwrap();
}

#[test]
fn a_change_after_the_parent_filled_reports_it_gone() {
    let mut venue = venue();
    accept(&mut venue);
    venue.replace(replace()).unwrap();
    let id = desc_id(&venue, 2);
    venue.transport_mut().receipts.extend([
        receipt(5, vec![maker_fill_log(ACCOUNT, ORDER_ID, PRICE, LOT, 0, 0)]),
        receipt(
            2,
            vec![
                request_log(ACCOUNT, id, ORDER_ID, 6, CHILD_PRICE, CHILD_LOT, 0),
                error_log("OrderDoesNotExist(uint256,uint256)", &[u(10), u(30)], 1),
            ],
        ),
    ]);
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::Filled { .. }, OrderEvent::Rejected { reason, .. }] if reason == REPLACED_ORDER_GONE_REASON),
        "{events:?}"
    );
}

/// The parent filled and the exchange gave its number to a later order of
/// ours before the change landed; the change then moved that order, which
/// this venue cannot express, so it stops.
#[test]
fn a_change_that_lands_on_a_reused_order_number_stops_the_venue() {
    let mut venue = venue();
    accept(&mut venue);
    venue.replace(replace()).unwrap();
    let change_id = desc_id(&venue, 2);
    venue
        .submit(SubmitOrderRequest {
            internal_order_id: InternalOrderId::from("later"),
            ..submit(Side::Buy)
        })
        .unwrap();
    let later_id = desc_id(&venue, 3);
    venue.transport_mut().receipts.extend([
        receipt(5, vec![maker_fill_log(ACCOUNT, ORDER_ID, PRICE, LOT, 0, 0)]),
        receipt(
            3,
            vec![
                request_log(ACCOUNT, later_id, 0, 0, PRICE, LOT, 0),
                placed_log(ORDER_ID, LOT, 1),
            ],
        ),
        receipt(
            2,
            vec![
                request_log(ACCOUNT, change_id, ORDER_ID, 6, CHILD_PRICE, CHILD_LOT, 0),
                changed_log(ORDER_ID, CHILD_PRICE, CHILD_LOT, 1),
            ],
        ),
    ]);
    venue.poll();
    let error = venue.check_health().unwrap_err();
    assert!(
        error.to_string().contains("other than the one replaced"),
        "{error}"
    );
}

/// An IOC is accepted when its request lands, fills once per maker it took
/// with the taker fee split by size, and expires with what is left.
#[test]
fn an_ioc_fills_against_each_maker_and_expires_the_rest() {
    let mut venue = venue();
    venue.submit(ioc(Side::Buy, 0.03, 600.0)).unwrap();
    assert_eq!(venue.transport().gas_limits, [1_500_000]);
    let sent = &venue.transport().sent[0];
    // immediateOrCancel, then maxMatches.
    assert_eq!(sent[4 + 12 * 32 + 31], 1);
    assert_eq!(sent[4 + 13 * 32 + 31], 8);
    let id = desc_id(&venue, 1);
    venue.transport_mut().receipts.push_back(receipt(
        1,
        vec![
            request_log(ACCOUNT, id, 0, 0, 30_000, 600, 0),
            maker_fill_log(OTHER, 26, 21_767, 460, 451, 2),
            maker_fill_log(953, 10, 21_768, 40, 0, 4),
            taker_fill_log(500, 3_266, 6),
            error_log(
                "ImmediateOrCancelExecuted(uint256,uint256)",
                &[u(100), u(600)],
                7,
            ),
            batch_completed_log(8),
        ],
    ));
    let events = venue.poll();
    match &events[..] {
        [
            OrderEvent::Accepted { .. },
            OrderEvent::Filled {
                liquidity: FillLiquidity::Aggressive,
                price: first_price,
                quantity: first,
                fee_quote: first_fee,
                ..
            },
            OrderEvent::Filled {
                price: second_price,
                quantity: second,
                fee_quote: second_fee,
                ..
            },
            OrderEvent::Expired { .. },
        ] => {
            assert_eq!((*first, *second), (460.0, 40.0));
            assert!((first_price - 0.021767).abs() < 1e-12);
            assert!((second_price - 0.021768).abs() < 1e-12);
            assert!((first_fee + second_fee - 0.003266).abs() < 1e-12);
            assert!((first_fee - 0.003004).abs() < 1e-12, "{first_fee}");
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn a_fully_filled_ioc_does_not_expire() {
    let mut venue = venue();
    venue.submit(ioc(Side::Sell, 0.01, 40.0)).unwrap();
    let id = desc_id(&venue, 1);
    venue.transport_mut().receipts.push_back(receipt(
        1,
        vec![
            request_log(ACCOUNT, id, 0, 1, 10_000, 40, 0),
            maker_fill_log(OTHER, 26, 21_700, 40, 0, 1),
            taker_fill_log(40, 10, 2),
        ],
    ));
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::Accepted { .. }, OrderEvent::Filled { quantity, .. }] if *quantity == 40.0),
        "{events:?}"
    );
}

/// The exchange logs the clearing of a maker whose lock outgrew its balance
/// before the fill it follows; the fill still counts, then the rest leaves.
#[test]
fn a_cleared_order_takes_its_fill_then_expires() {
    let mut venue = venue();
    accept(&mut venue);
    venue.transport_mut().receipts.push_back(receipt(
        5,
        vec![
            log(
                "ClearingRemainingOrderLockBeyondBalance(uint256,uint256,uint256,uint256,uint256,uint256,uint256,uint256,int256,uint256)",
                &[u(10), u(u128::from(ACCOUNT)), u(30), u(PRICE), u(900), u(0), u(0), u(0), u(0), u(0)],
                0,
            ),
            maker_fill_log(ACCOUNT, ORDER_ID, PRICE, 100, 0, 1),
        ],
    ));
    let events = venue.poll();
    assert!(
        matches!(
            &events[..],
            [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 100.0
        ),
        "{events:?}"
    );
    assert!(venue.has_left_book(&InternalOrderId::from("test-order")));
}

#[test]
fn an_admin_cancel_expires_the_order() {
    let mut venue = venue();
    accept(&mut venue);
    venue.transport_mut().receipts.push_back(receipt(
        5,
        vec![log(
            "OrderCancelledByAdmin(uint256,uint256,uint256,uint256)",
            &[u(10), u(u128::from(ACCOUNT)), u(30), u(0)],
            0,
        )],
    ));
    let events = venue.poll();
    assert!(
        matches!(&events[..], [OrderEvent::Expired { .. }]),
        "{events:?}"
    );
}

/// Removals of another account's order, or of an order on another
/// perpetual, under the same number are not ours.
#[test]
fn removals_and_fills_of_other_orders_are_ignored() {
    let mut venue = venue();
    accept(&mut venue);
    venue.transport_mut().receipts.push_back(receipt(
        5,
        vec![
            log(
                "OrderCancelledByAdmin(uint256,uint256,uint256,uint256)",
                &[u(10), u(u128::from(OTHER)), u(30), u(0)],
                0,
            ),
            log(
                "OrderCancelledByAdmin(uint256,uint256,uint256,uint256)",
                &[u(1), u(u128::from(ACCOUNT)), u(30), u(0)],
                1,
            ),
            maker_fill_log(OTHER, ORDER_ID, PRICE, 100, 0, 2),
        ],
    ));
    assert!(venue.poll().is_empty());
    assert!(venue.check_health().is_ok());
}

/// Only this venue sends from this account; a request it did not send means
/// another sender, and its state can no longer be trusted.
#[test]
fn a_request_from_this_account_it_did_not_send_stops_the_venue() {
    let mut venue = venue();
    venue.transport_mut().receipts.push_back(receipt(
        9,
        vec![request_log(ACCOUNT, 1, 0, 0, PRICE, LOT, 0)],
    ));
    venue.poll();
    assert!(venue.check_health().is_err());
}

#[test]
fn a_request_log_that_differs_from_the_request_stops_the_venue() {
    let mut venue = venue();
    venue.submit(submit(Side::Buy)).unwrap();
    let id = desc_id(&venue, 1);
    venue.transport_mut().receipts.push_back(receipt(
        1,
        vec![
            request_log(ACCOUNT, id, 0, 0, PRICE + 1, LOT, 0),
            placed_log(ORDER_ID, LOT, 1),
        ],
    ));
    venue.poll();
    assert!(venue.check_health().is_err());
}

/// Each request carries a new `orderDescId`, which its log must echo.
#[test]
fn requests_carry_increasing_desc_ids() {
    let mut venue = venue();
    accept(&mut venue);
    venue.cancel(cancel("test-order")).unwrap();
    assert_eq!(desc_id(&venue, 2), desc_id(&venue, 1) + 1);
}

/// A cancel or replace needs the order resting, with nothing pending on it.
#[test]
fn requests_on_an_order_that_is_not_resting_are_refused() {
    let mut venue = venue();
    venue.submit(submit(Side::Buy)).unwrap();
    assert!(venue.cancel(cancel("test-order")).is_err());
    assert!(venue.replace(replace()).is_err());
    let mut venue = self::venue();
    accept(&mut venue);
    venue.cancel(cancel("test-order")).unwrap();
    assert!(venue.cancel(cancel("test-order")).is_err());
    assert!(venue.replace(replace()).is_err());
}

#[test]
fn action_timings_are_reported_under_each_order() {
    let mut venue = venue();
    accept(&mut venue);
    venue.replace(replace()).unwrap();
    // The submit was timed when its receipt was polled; the replace is timed
    // under its new order.
    let ids: Vec<_> = venue
        .take_action_timings()
        .into_iter()
        .map(|timed| timed.internal_order_id.as_str().to_owned())
        .collect();
    assert_eq!(ids, ["test-order", CHILD]);
}

/// The venue runs on the shared on-chain worker: a request goes out on it and
/// its receipt comes back as events.
#[test]
fn the_live_venue_sends_on_its_worker_and_reports_receipts() {
    use crate::evm::transport::mock::Shared;
    use std::time::{Duration, Instant};

    let transport = Shared::default();
    let venue = PerplExecutionVenue::new(
        transport.clone(),
        params(),
        DEFAULT_EXCHANGE.into(),
        ACCOUNT,
        LEVERAGE,
    )
    .unwrap();
    let mut live = spawn_perpl_live_venue(
        venue,
        PerplLiveSettings {
            poll_interval: Duration::from_millis(5),
            max_consecutive_poll_failures: 3,
        },
    )
    .unwrap();
    assert_eq!(live.name(), "Perpl");
    live.submit(submit(Side::Buy)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(1);
    while transport.0.lock().unwrap().sent.is_empty() {
        assert!(Instant::now() < deadline, "nothing sent");
        std::thread::sleep(Duration::from_millis(2));
    }
    {
        let mut mock = transport.0.lock().unwrap();
        let data = &mock.sent[0];
        let id = u64::from_be_bytes(data[4 + 4 * 32 - 8..4 + 4 * 32].try_into().unwrap());
        mock.receipts.push_back(receipt(
            1,
            vec![
                request_log(ACCOUNT, id, 0, 0, PRICE, LOT, 0),
                placed_log(ORDER_ID, LOT, 1),
            ],
        ));
    }
    let mut events = Vec::new();
    while events.is_empty() {
        assert!(Instant::now() < deadline, "no events");
        events.extend(live.poll());
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(
        matches!(&events[..], [OrderEvent::Accepted { .. }]),
        "{events:?}"
    );
}
