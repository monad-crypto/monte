use super::*;
use algo_mm_execution::{CANCEL_BATCH_ROLLBACK_REASON, ORDER_ALREADY_FILLED_REASON};

const MARKET: &str = "0xc9de998e272d59a19cea3783c8dd44f87a86405d";
const ACCOUNT: u64 = 7;
/// 1 MON in raw size units.
const MON: u128 = 10_000_000_000;

fn context(occupants: &[(u8, u64)]) -> Arc<Kuru2Context> {
    Arc::new(Kuru2Context::new(
        ACCOUNT,
        MARKET,
        100,
        10_000_000,
        Kuru2Gas::default(),
        SlotBook::with_occupants(occupants),
    ))
}

fn params(context: &Arc<Kuru2Context>) -> KuruOrderBookParams {
    KuruOrderBookParams::new(100_000_000, MON, 18, 6, context.clone())
}

fn limit(id: &str, side: Side, price: f64, size: f64) -> KuruLimitOrderRequest {
    KuruLimitOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from(id),
        instrument: InstrumentId::from("KURU2.MONUSDC"),
        market_address: MARKET.to_owned(),
        side,
        is_buy: side == Side::Buy,
        price,
        size,
        post_only: true,
    }
}

fn cancel(id: &str, order_id: u64) -> KuruCancelOrderRequest {
    KuruCancelOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: VenueOrderId::from(order_id.to_string()),
        instrument: InstrumentId::from("KURU2.MONUSDC"),
        market_address: MARKET.to_owned(),
        side: Side::Buy,
        is_buy: true,
    }
}

fn ioc(id: &str, side: Side, price: f64, quantity: f64) -> KuruIocOrderRequest {
    KuruIocOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from(id),
        instrument: InstrumentId::from("KURU2.MONUSDC"),
        market_address: MARKET.to_owned(),
        side,
        is_buy: side == Side::Buy,
        limit_price: price,
        base_quantity: quantity,
        size: quantity,
        min_amount_out: 0.0,
        fill_or_kill: false,
        is_margin: false,
    }
}

/// Golden calldata from the Kuru TS SDK 0.2.0 (`encodePackedReplaceOps`) and
/// viem's ABI encoder for the same arguments.
#[test]
fn packed_ops_and_calls_match_the_sdk_encoding() {
    let ops = [
        packed_op(2, 0, 0, 0),
        packed_op(
            0,
            PACKED_FLAG_BUY | PACKED_FLAG_ALO,
            2_061_600,
            9_701_202_949_166,
        ),
        packed_op(61, 0, 4_294_967_200, (1 << 96) - 1),
    ];
    let data = encode_replace(ACCOUNT, &ops, &[0xab; 32]);
    assert_eq!(
        hex::encode(data),
        "cbc7ab05\
         0000000000000000000000000000000000000000000000000000000000000007\
         0000000000000000000000000000000000000000000000000000000000000060\
         abababababababababababababababababababababababababababababababab\
         0000000000000000000000000000000000000000000000000000000000000060\
         0000000000000000000000000000000000000000000000000000000000000002\
         000000000000000000000000000000000000000008d2bcc1742e001f75200900\
         0000000000000000000000000000ffffffffffffffffffffffffffffffa0003d"
    );
    let data = encode_ioc_batch(ACCOUNT, false, 25_000_000_000, 2_061_500, &[0xab; 32]);
    assert_eq!(
        hex::encode(data),
        "6947f147\
         0000000000000000000000000000000000000000000000000000000000000007\
         0000000000000000000000000000000000000000000000000000000000000080\
         0000000000000000000000000000000000000000000000000000000000000160\
         abababababababababababababababababababababababababababababababab\
         0000000000000000000000000000000000000000000000000000000000000001\
         0000000000000000000000000000000000000000000000000000000000000001\
         00000000000000000000000000000000000000000000000000000005d21dba00\
         00000000000000000000000000000000000000000000000000000000001f74bc\
         0000000000000000000000000000000000000000000000000000000000000001\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000000\
         0000000000000000000000000000000000000000000000000000000000000000"
    );
}

#[test]
fn a_batch_replaces_in_place_then_places_into_free_slots_and_prices_gas_per_leg() {
    let context = context(&[(0, 100)]);
    let mut local = Vec::new();
    let request = packed_transaction(
        &params(&context),
        &context,
        &[cancel("c", 100)],
        &[
            limit("b", Side::Buy, 0.0206, 1000.0),
            limit("a", Side::Sell, 0.0207, 1000.0),
        ],
        &mut local,
    )
    .unwrap()
    .unwrap();
    assert!(local.is_empty());
    assert_eq!(
        request.pending.action,
        KuruOnchainAction::BatchUpdate {
            cancels: 1,
            submits: 2
        }
    );
    let legs: Vec<Kuru2Leg> = request
        .pending
        .batch
        .iter()
        .map(|leg| leg.kuru2.unwrap())
        .collect();
    assert_eq!(
        legs,
        vec![
            // One op cancels order 100 and rests "b" in its slot.
            Kuru2Leg::Cancel {
                slot: 0,
                operation_index: 0,
                order_id: 100
            },
            Kuru2Leg::Place {
                slot: 0,
                operation_index: 0
            },
            Kuru2Leg::Place {
                slot: 1,
                operation_index: 1
            },
        ]
    );
    let Some((WalletIntent::Replace { ops }, _)) = &request.kuru2_intent else {
        panic!("a packed intent");
    };
    assert_eq!(ops.len(), 2);
    // Gas is priced per leg: the replace op does two legs' work.
    assert_eq!(request.request.gas_limit, 420_000 + 3 * 100_000);
    assert_eq!(context.free_slots(), 60);
}

/// More cancels than placements: the spare cancels go first, as cancel-only
/// ops, then the replaces.
#[test]
fn spare_cancels_go_before_in_place_replaces() {
    let context = context(&[(0, 100), (1, 101)]);
    let request = packed_transaction(
        &params(&context),
        &context,
        &[cancel("c0", 100), cancel("c1", 101)],
        &[limit("b", Side::Buy, 0.0206, 1000.0)],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let legs: Vec<Kuru2Leg> = request
        .pending
        .batch
        .iter()
        .map(|leg| leg.kuru2.unwrap())
        .collect();
    assert_eq!(
        legs,
        vec![
            Kuru2Leg::Cancel {
                slot: 1,
                operation_index: 0,
                order_id: 101
            },
            Kuru2Leg::Cancel {
                slot: 0,
                operation_index: 1,
                order_id: 100
            },
            Kuru2Leg::Place {
                slot: 0,
                operation_index: 1
            },
        ]
    );
}

#[test]
fn orders_off_tick_below_the_minimum_or_without_a_slot_are_rejected_without_a_send() {
    let full: Vec<(u8, u64)> = (1..slots::MAX_SLOTS)
        .map(|slot| (slot, u64::from(slot)))
        .collect();
    let context = context(&full);
    let mut local = Vec::new();
    let request = packed_transaction(
        &params(&context),
        &context,
        &[],
        &[
            limit("off-tick", Side::Buy, 0.020_615_5, 1000.0),
            // 100 MON at 0.0206 is about 2 USDC, under the 10 USDC minimum.
            limit("small", Side::Buy, 0.0206, 100.0),
            limit("first", Side::Buy, 0.0206, 1000.0),
            limit("no-slot", Side::Buy, 0.0205, 1000.0),
        ],
        &mut local,
    )
    .unwrap()
    .unwrap();
    let rejected: Vec<(&str, &str)> = local
        .iter()
        .map(|event| match event {
            KuruOrderEvent::Rejected {
                internal_order_id,
                reason,
                ..
            } => (internal_order_id.as_str(), reason.message()),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(rejected.len(), 3);
    assert!(rejected[0].0 == "off-tick" && rejected[0].1.contains("tick"));
    assert!(rejected[1].0 == "small" && rejected[1].1.contains("minimum"));
    assert!(rejected[2].0 == "no-slot" && rejected[2].1.contains("no free order slot"));
    // Only the valid order is sent, into the one free slot.
    assert_eq!(
        request.pending.kuru2,
        Some(Kuru2Leg::Place {
            slot: 0,
            operation_index: 0
        })
    );
}

/// An answer that never reaches a send thread still has to time its action:
/// this venue defers action records until their action is timed, so an
/// untimed one would be held for a send that never happens.
#[test]
fn a_locally_answered_leg_times_its_own_action() {
    let context = context(&[]);
    // No send is made, so the endpoint is never reached.
    let config = KuruRpcTransactionClientConfig::new(
        "http://127.0.0.1:1",
        "0x0000000000000000000000000000000000000000000000000000000000000001",
    )
    .with_chain_id(143)
    .with_fees(100, 2);
    let mut client = KuruAsyncExecutionClient::new(
        KuruRpcTransactionClient::try_new(config).unwrap(),
        params(&context),
    );
    client.cancel_order(cancel("gone", 5)).unwrap();
    // 1 MON is about 0.02 USDC, under the 10 USDC minimum.
    client
        .submit_limit(limit("small", Side::Buy, 0.0206, 1.0))
        .unwrap();

    let answered: Vec<String> = client
        .poll_events_with_timing()
        .into_iter()
        .map(|timed| timed.event.internal_order_id().to_string())
        .collect();
    assert_eq!(answered, ["gone", "small"]);
    let timed: Vec<String> = client
        .poll_action_lifecycle_timestamps()
        .into_iter()
        .map(|action| action.internal_order_id.to_string())
        .collect();
    assert_eq!(timed, ["gone", "small"]);
}

#[test]
fn a_cancel_of_an_order_no_slot_holds_is_answered_without_a_send() {
    let context = context(&[]);
    let mut local = Vec::new();
    let request = packed_transaction(
        &params(&context),
        &context,
        &[cancel("c", 5)],
        &[],
        &mut local,
    )
    .unwrap();
    assert!(request.is_none());
    assert!(matches!(
        &local[..],
        [KuruOrderEvent::CancelRejected { reason, .. }] if reason == ORDER_ALREADY_FILLED_REASON
    ));
}

/// An order that matched in full as it was placed never rested, so its
/// venue order ID is the transaction hash. A cancel of it, sent before its
/// fills arrive, is answered as already filled without a send, and the rest
/// of the call still goes out.
#[test]
fn a_cancel_of_an_order_that_never_rested_is_answered_as_already_filled() {
    let context = context(&[(0, 100)]);
    let mut local = Vec::new();
    let mut never_rested = cancel("t", 0);
    never_rested.venue_order_id = VenueOrderId::from(
        "0x2cfceedf3d7c2ad7c77f5e4105f26db416f224cf5daee1863a093d4fa5825ba4".to_owned(),
    );
    let request = packed_transaction(
        &params(&context),
        &context,
        &[never_rested.clone(), cancel("c", 100)],
        &[limit("b", Side::Buy, 0.0206, 1000.0)],
        &mut local,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(
        &local[..],
        [KuruOrderEvent::CancelRejected { internal_order_id, reason, .. }]
            if internal_order_id.as_str() == "t" && reason == ORDER_ALREADY_FILLED_REASON
    ));
    assert_eq!(
        request.pending.action,
        KuruOnchainAction::BatchUpdate {
            cancels: 1,
            submits: 1
        }
    );

    // Alone, it needs no send at all.
    let mut local = Vec::new();
    let request = packed_transaction(
        &params(&context),
        &context,
        &[never_rested],
        &[],
        &mut local,
    )
    .unwrap();
    assert!(request.is_none());
    assert_eq!(local.len(), 1);
}

/// Only a full transaction hash marks an order that never rested. Any other ID
/// that is not a book order ID, such as a truncated hash, still fails the send
/// rather than being answered as already filled.
#[test]
fn a_cancel_with_a_malformed_venue_order_id_still_fails_the_send() {
    let context = context(&[(0, 100)]);
    for id in [
        "0x1f",
        "0x2cfceedf3d7c2ad7c77f5e4105f26db416f224cf5daee1863a093d4fa5825bzz",
    ] {
        let mut bad = cancel("t", 0);
        bad.venue_order_id = VenueOrderId::from(id.to_owned());
        let mut local = Vec::new();
        assert!(packed_transaction(&params(&context), &context, &[bad], &[], &mut local).is_err());
        assert!(local.is_empty());
    }
}

/// A call that does not fit fails whole, and a cancel of an order that never
/// rested in it is not answered either: nothing is left half done.
#[test]
fn a_call_too_big_to_send_answers_none_of_its_cancels() {
    let context = context(&[]);
    let mut never_rested = cancel("t", 0);
    never_rested.venue_order_id = VenueOrderId::from(
        "0x2cfceedf3d7c2ad7c77f5e4105f26db416f224cf5daee1863a093d4fa5825ba4".to_owned(),
    );
    let names: Vec<String> = (0..=usize::from(slots::MAX_SLOTS))
        .map(|i| format!("b{i}"))
        .collect();
    let submits: Vec<_> = names
        .iter()
        .map(|n| limit(n, Side::Buy, 0.0206, 10.0))
        .collect();
    let mut local = Vec::new();
    assert!(
        packed_transaction(
            &params(&context),
            &context,
            &[never_rested],
            &submits,
            &mut local
        )
        .is_err()
    );
    assert!(local.is_empty());
}

/// A `BookUpdatesPacked` record, encoded as the contract does.
struct Book {
    user: u64,
    slot: u8,
    live: bool,
    is_buy: bool,
    outcome: u8,
    price: u32,
    size: u128,
    order_id: u64,
    op: u8,
}

fn book_record_bytes(record: &Book) -> Vec<u8> {
    let flags =
        u8::from(record.is_buy) | (record.outcome << 1) | if record.live { 0x80 } else { 0 };
    let mut header = [0u8; 32];
    header[..5].copy_from_slice(&record.user.to_be_bytes()[3..]);
    header[5] = record.slot;
    header[6] = flags;
    header[7..11].copy_from_slice(&record.price.to_be_bytes());
    header[11..23].copy_from_slice(&record.size.to_be_bytes()[4..]);
    header[23..31].copy_from_slice(&record.order_id.to_be_bytes());
    header[31] = record.op;
    let mut bytes = header.to_vec();
    bytes.extend_from_slice(&[0, 0, 0, 0]);
    bytes.extend_from_slice(if record.live {
        &[0, 3, 0xe8]
    } else {
        &[0, 0, 0]
    });
    bytes
}

/// A `TradesPacked` record.
struct Trade {
    user: u64,
    maker_is_buy: bool,
    match_end: bool,
    outcome: u8,
    price: u32,
    fill: u128,
    order_id: u64,
    op: u8,
    updated: u128,
    trade_id: u64,
}

fn trade_record_bytes(record: &Trade) -> Vec<u8> {
    let flags = u8::from(record.maker_is_buy)
        | if record.match_end { 4 } else { 0 }
        | (record.outcome << 3);
    let mut first = [0u8; 32];
    first[..5].copy_from_slice(&record.user.to_be_bytes()[3..]);
    first[6] = flags;
    first[7..11].copy_from_slice(&record.price.to_be_bytes());
    first[11..23].copy_from_slice(&record.fill.to_be_bytes()[4..]);
    first[23..31].copy_from_slice(&record.order_id.to_be_bytes());
    first[31] = record.op;
    let mut second = [0u8; 32];
    second[..12].copy_from_slice(&record.updated.to_be_bytes()[4..]);
    second[12..15].copy_from_slice(&[0, 3, 0xe8]);
    second[15] = 0xff;
    second[24..].copy_from_slice(&record.trade_id.to_be_bytes());
    let mut bytes = first.to_vec();
    bytes.extend_from_slice(&second);
    bytes
}

fn abi_bytes_tail(payload: &[u8]) -> Vec<u8> {
    let mut data = Vec::new();
    push_word_u128(&mut data, payload.len() as u128);
    data.extend_from_slice(payload);
    data.resize(data.len().div_ceil(32) * 32, 0);
    data
}

fn book_log(records: &[Book]) -> KuruTransactionLog {
    let payload: Vec<u8> = records.iter().flat_map(book_record_bytes).collect();
    let mut data = vec![0x11; 32];
    push_word_u128(&mut data, 0x40);
    data.extend(abi_bytes_tail(&payload));
    KuruTransactionLog {
        address: MARKET.to_owned(),
        topic0: BOOK_UPDATES_PACKED_TOPIC0.to_owned(),
        data,
        log_index: Some("0x1".to_owned()),
    }
}

fn trades_log(records: &[Trade]) -> KuruTransactionLog {
    let payload: Vec<u8> = records.iter().flat_map(trade_record_bytes).collect();
    let mut data = vec![0x11; 32];
    push_word_u128(&mut data, 2_000);
    push_word_u128(&mut data, 0);
    push_word_u128(&mut data, 0);
    push_word_u128(&mut data, 0xa0);
    data.extend(abi_bytes_tail(&payload));
    KuruTransactionLog {
        address: MARKET.to_owned(),
        topic0: TRADES_PACKED_TOPIC0.to_owned(),
        data,
        log_index: Some("0x2".to_owned()),
    }
}

fn receipt(success: bool, logs: Vec<KuruTransactionLog>) -> KuruTransactionReceipt {
    KuruTransactionReceipt {
        tx_hash: "0xfeed".to_owned(),
        timestamp: 5,
        receipt_poll_start_ts: 4,
        chain_block_ts: None,
        success,
        logs,
        effective_gas_price: None,
    }
}

/// Records as Kuru's indexing reference describes them: an in-place replace
/// removes the old order with an untagged delete and tags the new order's
/// live record; an ALO that would cross into an empty slot is a tagged
/// sentinel.
#[test]
fn receipt_outcomes_map_to_each_leg_by_operation_index() {
    let context = context(&[(0, 100)]);
    let params = params(&context);
    let mut local = Vec::new();
    let request = packed_transaction(
        &params,
        &context,
        &[cancel("cancel", 100)],
        &[
            limit("rests", Side::Buy, 0.0206, 1000.0),
            limit("crosses", Side::Sell, 0.0205, 1000.0),
        ],
        &mut local,
    )
    .unwrap()
    .unwrap();
    let logs = vec![book_log(&[
        Book {
            user: ACCOUNT,
            slot: 0,
            live: false,
            is_buy: true,
            outcome: 0,
            price: 2_050_000,
            size: 1000 * MON,
            order_id: 100,
            op: 0,
        },
        Book {
            user: ACCOUNT,
            slot: 0,
            live: true,
            is_buy: true,
            outcome: 2,
            price: 2_060_000,
            size: 1000 * MON,
            order_id: 300,
            op: 0,
        },
        Book {
            user: 0,
            slot: 1,
            live: false,
            is_buy: false,
            outcome: 6,
            price: 0,
            size: 0,
            order_id: 0,
            op: 1,
        },
    ])];
    let events = events_from_receipt(&request.pending, &receipt(true, logs), &params, &context);
    assert!(matches!(
        &events[..],
        [
            KuruOrderEvent::CancelAccepted { internal_order_id: c, .. },
            KuruOrderEvent::Accepted { internal_order_id: r, venue_order_id, .. },
            KuruOrderEvent::Rejected { internal_order_id: x, reason, .. },
        ] if c.as_str() == "cancel"
            && r.as_str() == "rests"
            && venue_order_id.as_str() == "300"
            && x.as_str() == "crosses"
            && reason == POST_ONLY_CROSS_REASON
    ));
    // Slot 0 now holds 300; slot 1 was never used.
    assert_eq!(context.slots().order_in(0), Some(300));
    assert_eq!(context.free_slots(), 61);
}

/// An in-place ALO that would cross still removes the old order: the delete
/// carries the op's POST_ONLY_NOT_PLACED tag. The cancel succeeded, the
/// placement did not, and the slot is free.
#[test]
fn an_in_place_post_only_that_would_cross_still_cancels_the_old_order() {
    let context = context(&[(0, 100)]);
    let params = params(&context);
    let request = packed_transaction(
        &params,
        &context,
        &[cancel("cancel", 100)],
        &[limit("crosses", Side::Buy, 0.0206, 1000.0)],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let logs = vec![book_log(&[Book {
        user: ACCOUNT,
        slot: 0,
        live: false,
        is_buy: true,
        outcome: 6,
        price: 2_050_000,
        size: 1000 * MON,
        order_id: 100,
        op: 0,
    }])];
    let events = events_from_receipt(&request.pending, &receipt(true, logs), &params, &context);
    assert!(matches!(
        &events[..],
        [
            KuruOrderEvent::CancelAccepted { .. },
            KuruOrderEvent::Rejected { reason, .. },
        ] if reason == POST_ONLY_CROSS_REASON
    ));
    assert_eq!(context.free_slots(), 62);
}

/// The old order filled before the replace landed: no delete names it, so
/// the cancel is answered as already filled while the new order rests.
#[test]
fn an_in_place_replace_of_a_filled_order_rests_the_new_one() {
    let context = context(&[(0, 100)]);
    let params = params(&context);
    let request = packed_transaction(
        &params,
        &context,
        &[cancel("cancel", 100)],
        &[limit("rests", Side::Buy, 0.0206, 1000.0)],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let logs = vec![book_log(&[Book {
        user: ACCOUNT,
        slot: 0,
        live: true,
        is_buy: true,
        outcome: 2,
        price: 2_060_000,
        size: 1000 * MON,
        order_id: 300,
        op: 0,
    }])];
    let events = events_from_receipt(&request.pending, &receipt(true, logs), &params, &context);
    assert!(matches!(
        &events[..],
        [
            KuruOrderEvent::CancelRejected { reason, .. },
            KuruOrderEvent::Accepted { venue_order_id, .. },
        ] if reason == ORDER_ALREADY_FILLED_REASON && venue_order_id.as_str() == "300"
    ));
    assert_eq!(context.slots().order_in(0), Some(300));
}

#[test]
fn a_cancel_of_an_already_empty_slot_is_rejected_as_filled() {
    let context = context(&[(4, 100)]);
    let params = params(&context);
    let request = packed_transaction(
        &params,
        &context,
        &[cancel("cancel", 100)],
        &[],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let logs = vec![book_log(&[Book {
        user: 0,
        slot: 4,
        live: false,
        is_buy: false,
        outcome: 9,
        price: 0,
        size: 0,
        order_id: 0,
        op: 0,
    }])];
    let events = events_from_receipt(&request.pending, &receipt(true, logs), &params, &context);
    assert!(matches!(
        &events[..],
        [KuruOrderEvent::CancelRejected { reason, .. }] if reason == ORDER_ALREADY_FILLED_REASON
    ));
    // The fill that emptied it arrives from market data, which frees it.
    assert_eq!(context.free_slots(), 61);
    context.orders_gone([100]);
    assert_eq!(context.free_slots(), 62);
}

#[test]
fn an_ioc_reports_each_fill_with_its_share_of_the_match_fee_then_expires() {
    let context = context(&[]);
    let params = params(&context);
    let request =
        ioc_transaction(&params, &context, ioc("take", Side::Buy, 0.0207, 2000.0)).unwrap();
    assert_eq!(request.request.gas_limit, 600_000);
    let logs = vec![trades_log(&[
        Trade {
            user: 30,
            maker_is_buy: false,
            match_end: false,
            outcome: 0,
            price: 2_060_000,
            fill: 600 * MON,
            order_id: 1,
            op: 0,
            updated: 0,
            trade_id: 90,
        },
        Trade {
            user: 31,
            maker_is_buy: false,
            match_end: true,
            outcome: 4,
            price: 2_070_000,
            fill: 400 * MON,
            order_id: 2,
            op: 0,
            updated: MON,
            trade_id: 91,
        },
    ])];
    let events = events_from_receipt(&request.pending, &receipt(true, logs), &params, &context);
    let [
        KuruOrderEvent::Accepted { venue_order_id, .. },
        KuruOrderEvent::Filled {
            fill_id: first_id,
            price: first_price,
            quantity: first_qty,
            fee_quote: first_fee,
            side,
            transaction_hash: first_tx,
            ..
        },
        KuruOrderEvent::Filled {
            fill_id: second_id,
            quantity: second_qty,
            fee_quote: second_fee,
            left_book: false,
            ..
        },
        KuruOrderEvent::Expired { .. },
    ] = &events[..]
    else {
        panic!("unexpected events {events:?}");
    };
    assert_eq!(venue_order_id.as_str(), "0xfeed");
    assert_eq!(first_tx.as_deref(), Some("0xfeed"));
    assert_eq!(
        (first_id.as_str(), second_id.as_str()),
        ("kuru2:90", "kuru2:91")
    );
    assert_eq!(
        (*side, *first_price, *first_qty, *second_qty),
        (Side::Buy, 0.0206, 600.0, 400.0)
    );
    // 12.36 + 8.28 USDC at 2 bps: ceil(4128 atoms) split by quote.
    assert!((first_fee + second_fee - 0.004128).abs() < 1e-12);
    assert!((first_fee - 0.004128 * 12.36 / 20.64).abs() < 1e-12);
}

fn rested_order_log(slot: u8, order_id: u64) -> KuruTransactionLog {
    book_log(&[Book {
        user: ACCOUNT,
        slot,
        live: true,
        is_buy: true,
        outcome: 2,
        price: 2_060_000,
        size: 1000 * MON,
        order_id,
        op: 0,
    }])
}

/// A delete of our order in `slot`, tagged with `outcome`: 0 untagged, 7
/// cancelled.
fn order_deleted(slot: u8, order_id: u64, outcome: u8) -> Book {
    Book {
        user: ACCOUNT,
        slot,
        live: false,
        is_buy: true,
        outcome,
        price: 2_060_000,
        size: 1000 * MON,
        order_id,
        op: 0,
    }
}

/// What an IOC of ours that crosses only our own resting order leaves: an
/// untagged delete of that order, no trade, and the IOC's sentinel, unfilled.
fn self_crossing_ioc_log(slot: u8, resting_order_id: u64) -> KuruTransactionLog {
    book_log(&[
        order_deleted(slot, resting_order_id, 0),
        Book {
            user: 0,
            slot: crate::kuru2::packed::NATIVE_ORDER_SLOT,
            live: false,
            is_buy: false,
            outcome: 5,
            price: 0,
            size: 0,
            order_id: 0,
            op: 0,
        },
    ])
}

/// An IOC of ours that crosses our own resting order removes that order
/// without a trade, and no leg of its transaction cancels it. The order
/// expires: left resting, a later cancel of it would come back "already
/// filled", and the strategy would wait for a fill that never comes.
#[test]
fn an_ioc_that_removes_our_own_resting_order_expires_it() {
    let context = context(&[]);
    let params = params(&context);
    let place = packed_transaction(
        &params,
        &context,
        &[],
        &[limit("resting", Side::Buy, 0.0206, 1000.0)],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let events = events_from_receipt(
        &place.pending,
        &receipt(true, vec![rested_order_log(0, 300)]),
        &params,
        &context,
    );
    assert!(
        matches!(&events[..], [KuruOrderEvent::Accepted { venue_order_id, .. }] if venue_order_id.as_str() == "300"),
        "unexpected events {events:?}"
    );

    let take = ioc_transaction(&params, &context, ioc("take", Side::Sell, 0.0205, 1000.0)).unwrap();
    let events = events_from_receipt(
        &take.pending,
        &receipt(true, vec![self_crossing_ioc_log(0, 300)]),
        &params,
        &context,
    );
    assert!(
        matches!(
            &events[..],
            [
                KuruOrderEvent::Accepted { internal_order_id: a, .. },
                KuruOrderEvent::Expired { internal_order_id: b, .. },
                KuruOrderEvent::Expired { internal_order_id: c, .. },
            ] if a.as_str() == "take" && b.as_str() == "take" && c.as_str() == "resting"
        ),
        "unexpected events {events:?}"
    );
    assert_eq!(context.free_slots(), 62);

    // Removed once: a later receipt naming it again reports nothing more.
    let again =
        ioc_transaction(&params, &context, ioc("again", Side::Sell, 0.0205, 1000.0)).unwrap();
    let events = events_from_receipt(
        &again.pending,
        &receipt(true, vec![self_crossing_ioc_log(0, 300)]),
        &params,
        &context,
    );
    assert_eq!(events.len(), 2, "unexpected events {events:?}");
}

/// Receipts from different relay lanes can be read out of order: the IOC that
/// removed the order first, then the placement that rested it. The order is
/// accepted, then expires, and its slot is free again.
#[test]
fn an_order_removed_before_its_receipt_rested_it_expires_as_it_rests() {
    let context = context(&[]);
    let params = params(&context);
    let place = packed_transaction(
        &params,
        &context,
        &[],
        &[limit("resting", Side::Buy, 0.0206, 1000.0)],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let take = ioc_transaction(&params, &context, ioc("take", Side::Sell, 0.0205, 1000.0)).unwrap();

    let events = events_from_receipt(
        &take.pending,
        &receipt(true, vec![self_crossing_ioc_log(0, 300)]),
        &params,
        &context,
    );
    assert!(
        matches!(
            &events[..],
            [KuruOrderEvent::Accepted { .. }, KuruOrderEvent::Expired { internal_order_id, .. }]
                if internal_order_id.as_str() == "take"
        ),
        "unexpected events {events:?}"
    );

    let events = events_from_receipt(
        &place.pending,
        &receipt(true, vec![rested_order_log(0, 300)]),
        &params,
        &context,
    );
    assert!(
        matches!(
            &events[..],
            [
                KuruOrderEvent::Accepted { internal_order_id: a, venue_order_id, .. },
                KuruOrderEvent::Expired { internal_order_id: b, .. },
            ] if a.as_str() == "resting" && venue_order_id.as_str() == "300" && b.as_str() == "resting"
        ),
        "unexpected events {events:?}"
    );
    assert_eq!(context.free_slots(), 62);
}

/// Our own cancel's delete and a market data removal are reported by their
/// own paths, not as an unannounced removal.
#[test]
fn a_cancelled_or_market_data_removed_order_is_not_expired_again() {
    let context = context(&[]);
    let params = params(&context);
    for (id, slot, order_id) in [("cancelled", 0, 300), ("traded", 1, 301)] {
        let place = packed_transaction(
            &params,
            &context,
            &[],
            &[limit(id, Side::Buy, 0.0206, 1000.0)],
            &mut Vec::new(),
        )
        .unwrap()
        .unwrap();
        events_from_receipt(
            &place.pending,
            &receipt(true, vec![rested_order_log(slot, order_id)]),
            &params,
            &context,
        );
    }
    let request = packed_transaction(
        &params,
        &context,
        &[cancel("cancelled", 300)],
        &[],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let events = events_from_receipt(
        &request.pending,
        &receipt(true, vec![book_log(&[order_deleted(0, 300, 7)])]),
        &params,
        &context,
    );
    assert!(
        matches!(&events[..], [KuruOrderEvent::CancelAccepted { .. }]),
        "unexpected events {events:?}"
    );

    context.orders_gone([301]);
    let take = ioc_transaction(&params, &context, ioc("take", Side::Sell, 0.0205, 1000.0)).unwrap();
    let events = events_from_receipt(
        &take.pending,
        &receipt(true, vec![self_crossing_ioc_log(1, 301)]),
        &params,
        &context,
    );
    assert_eq!(events.len(), 2, "unexpected events {events:?}");
}

/// An IOC that matched in full has nothing left to expire: its last fill takes
/// it off the book. An Expired after it would reach the order manager as an
/// invalid transition on a filled order, which stops the strategy.
#[test]
fn an_ioc_that_matched_in_full_ends_on_its_last_fill_without_expiring() {
    let context = context(&[]);
    let params = params(&context);
    let request =
        ioc_transaction(&params, &context, ioc("take", Side::Buy, 0.0207, 1000.0)).unwrap();
    let logs = vec![trades_log(&[
        Trade {
            user: 30,
            maker_is_buy: false,
            match_end: false,
            outcome: 0,
            price: 2_060_000,
            fill: 600 * MON,
            order_id: 1,
            op: 0,
            updated: 0,
            trade_id: 90,
        },
        Trade {
            user: 31,
            maker_is_buy: false,
            match_end: true,
            outcome: 1,
            price: 2_070_000,
            fill: 400 * MON,
            order_id: 2,
            op: 0,
            updated: 0,
            trade_id: 91,
        },
    ])];
    let events = events_from_receipt(&request.pending, &receipt(true, logs), &params, &context);
    assert!(
        matches!(
            &events[..],
            [
                KuruOrderEvent::Accepted { .. },
                KuruOrderEvent::Filled {
                    left_book: false,
                    ..
                },
                KuruOrderEvent::Filled {
                    left_book: true,
                    ..
                },
            ]
        ),
        "unexpected events {events:?}"
    );
}

/// A limit order that matched in full as it was placed never rests: its last
/// fill takes it off the book, so a dust gap between the float order quantity
/// and the raw size that filled cannot leave it waiting for a fill that never
/// comes.
#[test]
fn a_limit_that_matched_in_full_ends_on_its_last_fill() {
    let context = context(&[]);
    let params = params(&context);
    let request = packed_transaction(
        &params,
        &context,
        &[],
        &[limit("all", Side::Buy, 0.0207, 1000.0)],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let logs = vec![trades_log(&[
        Trade {
            user: 30,
            maker_is_buy: false,
            match_end: false,
            outcome: 0,
            price: 2_060_000,
            fill: 600 * MON,
            order_id: 1,
            op: 0,
            updated: 0,
            trade_id: 90,
        },
        Trade {
            user: 31,
            maker_is_buy: false,
            match_end: true,
            outcome: 1,
            price: 2_070_000,
            fill: 400 * MON,
            order_id: 2,
            op: 0,
            updated: 0,
            trade_id: 91,
        },
    ])];
    let events = events_from_receipt(&request.pending, &receipt(true, logs), &params, &context);
    assert!(
        matches!(
            &events[..],
            [
                KuruOrderEvent::Accepted { .. },
                KuruOrderEvent::Filled {
                    left_book: false,
                    ..
                },
                KuruOrderEvent::Filled {
                    left_book: true,
                    ..
                },
            ]
        ),
        "unexpected events {events:?}"
    );
}

#[test]
fn a_reverted_batch_rolls_back_every_leg_and_frees_its_new_slots() {
    let context = context(&[(0, 100)]);
    let params = params(&context);
    let request = packed_transaction(
        &params,
        &context,
        &[cancel("cancel", 100)],
        &[limit("new", Side::Buy, 0.0206, 1000.0)],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let events = events_from_receipt(
        &request.pending,
        &receipt(false, Vec::new()),
        &params,
        &context,
    );
    assert!(matches!(
        &events[..],
        [
            KuruOrderEvent::CancelRejected { reason: cancel_reason, .. },
            KuruOrderEvent::Rejected { reason: submit_reason, .. },
        ] if cancel_reason == CANCEL_BATCH_ROLLBACK_REASON && submit_reason == revert::REVERTED_REASON
    ));
    // The order still rests in slot 0, and its two legs released it.
    assert_eq!(context.slots().order_in(0), Some(100));
    assert_eq!(context.free_slots(), 61);
    assert_eq!(context.slots().reserve_for_cancel(100), Some(0));
}

/// Through Kuru Relay, a quote goes out as an intent the trading EOA signs,
/// costs the strategy no gas, and is answered from the receipt of the
/// transaction Relay broadcast, read just as a direct send's is.
#[test]
fn a_relayed_quote_is_a_signed_intent_answered_from_its_receipt() {
    use super::relay::tests::{broadcast, login_script, mock_relay};
    use crate::evm::hex::hex_data;
    use crate::mock_rpc::mock_rpc;
    use serde_json::json;

    let tx_hash = format!("0x{}", "fe".repeat(32));
    let mut script = login_script("2099-01-01T00:00:00Z");
    script.push(broadcast(&tx_hash));
    let (relay_url, relay_server) = mock_relay(script);
    let log = book_log(&[Book {
        user: ACCOUNT,
        slot: 0,
        live: true,
        is_buy: true,
        outcome: 2,
        price: 2_060_000,
        size: 1000 * MON,
        order_id: 300,
        op: 0,
    }]);
    let (rpc_url, rpc_server) = mock_rpc(vec![
        (
            "eth_getTransactionReceipt",
            json!({"result": {
                "transactionHash": tx_hash,
                "status": "0x1",
                "blockNumber": "0x10",
                "effectiveGasPrice": "0x64",
                "logs": [{
                    "address": MARKET,
                    "topics": [log.topic0],
                    "data": hex_data(&log.data),
                    "logIndex": "0x1",
                }],
            }}),
        ),
        (
            "eth_getBlockByNumber",
            json!({"result": {"timestamp": "0x1"}}),
        ),
    ]);
    let context = context(&[]);
    let config = KuruRpcTransactionClientConfig::new(rpc_url, format!("{:064x}", 1))
        .with_chain_id(143)
        .with_fees(100, 2);
    let mut tx_client = KuruRpcTransactionClient::try_new(config).unwrap();
    tx_client.kuru2_relays = vec![Kuru2Relay::for_test(relay_url, 3, 0)];
    let mut client = KuruAsyncExecutionClient::new(tx_client, params(&context));

    client
        .submit_limit(limit("rests", Side::Buy, 0.0206, 1000.0))
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut events = Vec::new();
    while events.is_empty() {
        client.check_health().unwrap();
        events.extend(client.poll_events());
        assert!(std::time::Instant::now() < deadline, "no answer");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    assert!(matches!(
        &events[..],
        [KuruOrderEvent::Accepted { internal_order_id, venue_order_id, .. }]
            if internal_order_id.as_str() == "rests" && venue_order_id.as_str() == "300"
    ));
    assert_eq!(client.gas_spent().wei(), 0);
    rpc_server.join().unwrap();
    let send = &relay_server.join().unwrap()[2].body;
    assert_eq!(send["method"], "wallet.execute_replace_by_slot_packed");
    let size = raw_size(&params(&context), 1000.0).unwrap();
    let op = packed_op(0, PACKED_FLAG_BUY | PACKED_FLAG_ALO, 2_060_000, size);
    assert_eq!(send["payload"]["packedOps"], hex_data(op));
    assert_eq!(send["payload"]["header"]["market"], MARKET);
    assert_eq!(
        send["payload"]["header"]["clientOrderId"],
        hex_data(client_order_id_word(&[&InternalOrderId::from("rests")]))
    );
}

/// Two quotes sent through Kuru Relay by `relays`, with the receipt poller
/// answering `rpc` (receipts with no logs: each quote is rejected as having
/// no result). Returns when Relay has had both sends and both are answered,
/// with the time between the two sends.
fn two_relayed_quotes(
    relays: impl FnOnce(String) -> Vec<Kuru2Relay>,
    rpc: Vec<(&'static str, serde_json::Value)>,
) -> std::time::Duration {
    use super::relay::tests::{broadcast, mock_relay};
    use crate::mock_rpc::mock_rpc;

    let (relay_url, relay_server) = mock_relay(vec![
        broadcast(&format!("0x{}", "a1".repeat(32))),
        broadcast(&format!("0x{}", "a2".repeat(32))),
    ]);
    let (rpc_url, rpc_server) = mock_rpc(rpc);
    let context = context(&[]);
    let config = KuruRpcTransactionClientConfig::new(rpc_url, format!("{:064x}", 1))
        .with_chain_id(143)
        .with_fees(100, 2);
    let mut tx_client = KuruRpcTransactionClient::try_new(config).unwrap();
    tx_client.kuru2_relays = relays(relay_url);
    let mut client = KuruAsyncExecutionClient::new(tx_client, params(&context));

    client
        .submit_limit(limit("first", Side::Buy, 0.0206, 1000.0))
        .unwrap();
    client
        .submit_limit(limit("second", Side::Buy, 0.0205, 1000.0))
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut events = Vec::new();
    while events.len() < 2 {
        client.check_health().unwrap();
        events.extend(client.poll_events());
        assert!(std::time::Instant::now() < deadline, "no answer");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    rpc_server.join().unwrap();
    let received = relay_server.join().unwrap();
    received[1].at - received[0].at
}

fn empty_receipt() -> serde_json::Value {
    serde_json::json!({"result": {"transactionHash": "0xa1", "status": "0x1", "blockNumber": "0x10", "logs": []}})
}

fn receipt_script(pending_polls: usize) -> Vec<(&'static str, serde_json::Value)> {
    let mut script = vec![
        (
            "eth_getTransactionReceipt",
            serde_json::json!({"result": null})
        );
        pending_polls
    ];
    for _ in 0..2 {
        script.push(("eth_getTransactionReceipt", empty_receipt()));
        script.push((
            "eth_getBlockByNumber",
            serde_json::json!({"result": {"timestamp": "0x1"}}),
        ));
    }
    script
}

/// One key: its second intent waits for the first one's receipt, so the two
/// cannot land out of nonce order. Four empty polls, 50 ms apart, come first.
#[test]
fn one_key_keeps_one_intent_in_flight() {
    let gap = two_relayed_quotes(
        |url| vec![Kuru2Relay::for_test_key(url, 1, 3, 0, true)],
        receipt_script(4),
    );
    assert!(gap >= std::time::Duration::from_millis(150), "{gap:?}");
}

/// Two keys: the second quote goes out on the other key at once, while the
/// first is still unconfirmed for a second or so.
#[test]
fn two_keys_keep_two_intents_in_flight() {
    let gap = two_relayed_quotes(
        |url| {
            vec![
                Kuru2Relay::for_test_key(url.clone(), 1, 3, 0, true),
                Kuru2Relay::for_test_key(url, 2, 3, 0, true),
            ]
        },
        receipt_script(40),
    );
    assert!(gap < std::time::Duration::from_millis(500), "{gap:?}");
}

/// Relay's wrapper logs a failed intent inside a successful transaction,
/// for example a sell with too little of the base token free.
fn relayed_failure_log(error: &[u8]) -> KuruTransactionLog {
    let mut data = Vec::new();
    push_word_u128(&mut data, 0x20);
    push_word_u128(&mut data, error.len() as u128);
    data.extend_from_slice(error);
    data.resize(64 + error.len().div_ceil(32) * 32, 0);
    KuruTransactionLog {
        address: "0xd32edf6642d917dbbe7b8bf8e5d6f5df6a9fff58".to_owned(),
        topic0: receipt::RELAYED_INTENT_FAILED_TOPIC0.to_owned(),
        data,
        log_index: Some("0x0".to_owned()),
    }
}

/// A failed intent rolls back whole, as a reverted transaction does: its
/// submits are rejected with the intent's error, and its cancels are rolled
/// back, so their orders still rest and cancel recovery cancels them alone.
#[test]
fn a_relayed_intent_that_failed_rejects_its_submits_and_rolls_back_its_cancels() {
    let context = context(&[(0, 100)]);
    let params = params(&context);
    let request = packed_transaction(
        &params,
        &context,
        &[cancel("cancel", 100)],
        &[
            limit("replaces", Side::Sell, 0.0207, 1000.0),
            limit("new", Side::Sell, 0.0208, 1000.0),
        ],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let logs = vec![relayed_failure_log(&function_selector(
        "InsufficientBalance()",
    ))];
    let events = events_from_receipt(&request.pending, &receipt(true, logs), &params, &context);
    let reasons: Vec<(&str, &str)> = events
        .iter()
        .map(|event| match event {
            KuruOrderEvent::CancelRejected { reason, .. } => ("cancel", reason.message()),
            KuruOrderEvent::Rejected { reason, .. } => ("submit", reason.message()),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        reasons,
        [
            ("cancel", CANCEL_BATCH_ROLLBACK_REASON),
            ("submit", "intent failed: InsufficientBalance()"),
            ("submit", "intent failed: InsufficientBalance()"),
        ]
    );
    // Nothing happened: order 100 still rests, and the new slots are free.
    assert_eq!(context.slots().order_in(0), Some(100));
    assert_eq!(context.free_slots(), 61);
}

/// The wrapper's log for an intent that succeeded.
fn relayed_success_log() -> KuruTransactionLog {
    KuruTransactionLog {
        address: "0xd32edf6642d917dbbe7b8bf8e5d6f5df6a9fff58".to_owned(),
        topic0: receipt::RELAYED_INTENT_SUCCEEDED_TOPIC0.to_owned(),
        data: Vec::new(),
        log_index: Some("0x1".to_owned()),
    }
}

fn resting_buy_log(order_id: u64) -> KuruTransactionLog {
    book_log(&[Book {
        user: ACCOUNT,
        slot: 0,
        live: true,
        is_buy: true,
        outcome: 2,
        price: 2_060_000,
        size: 1000 * MON,
        order_id,
        op: 0,
    }])
}

/// A receipt carries one intent, so a failure the wrapper logged is ours
/// whatever else the receipt holds.
#[test]
fn a_relayed_failure_is_ours_even_beside_market_records() {
    let context = context(&[]);
    let params = params(&context);
    let request = packed_transaction(
        &params,
        &context,
        &[],
        &[limit("rests", Side::Buy, 0.0206, 1000.0)],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let logs = vec![
        relayed_failure_log(&function_selector("InsufficientBalance()")),
        resting_buy_log(300),
    ];
    let events = events_from_receipt(&request.pending, &receipt(true, logs), &params, &context);
    assert!(matches!(
        &events[..],
        [KuruOrderEvent::Rejected { reason, .. }]
            if reason.message() == "intent failed: InsufficientBalance()"
    ));
}

/// The intent the wrapper ran successfully is read as usual.
#[test]
fn a_relayed_intent_that_succeeded_is_read_as_usual() {
    let context = context(&[]);
    let params = params(&context);
    let request = packed_transaction(
        &params,
        &context,
        &[],
        &[limit("rests", Side::Buy, 0.0206, 1000.0)],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let receipt = receipt(true, vec![resting_buy_log(300), relayed_success_log()]);
    assert!(receipt::bundled_intents(&receipt).is_none());
    let events = events_from_receipt(&request.pending, &receipt, &params, &context);
    assert!(matches!(
        &events[..],
        [KuruOrderEvent::Accepted { venue_order_id, .. }] if venue_order_id.as_str() == "300"
    ));
}

/// Two intents in one receipt share op indexes, so their records cannot be
/// told apart: that is fatal, whatever the intents' outcomes.
#[test]
fn a_receipt_with_two_relayed_intents_is_fatal() {
    let failed = || relayed_failure_log(&function_selector("InsufficientBalance()"));
    for logs in [
        vec![
            resting_buy_log(300),
            relayed_success_log(),
            resting_buy_log(301),
            relayed_success_log(),
        ],
        vec![resting_buy_log(300), relayed_success_log(), failed()],
        vec![failed(), failed()],
    ] {
        let error = receipt::bundled_intents(&receipt(true, logs)).expect("fatal");
        assert!(
            error.message().contains("ran 2 Relay intents"),
            "{}",
            error.message()
        );
    }
}

/// A length word near `usize::MAX` is undecodable, not a panic.
#[test]
fn a_relayed_failure_with_an_absurd_length_is_undecodable() {
    let context = context(&[]);
    let params = params(&context);
    let request = packed_transaction(
        &params,
        &context,
        &[],
        &[limit("rests", Side::Buy, 0.0206, 1000.0)],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let mut log = relayed_failure_log(&[]);
    log.data[32..64].fill(0xff);
    let events = events_from_receipt(
        &request.pending,
        &receipt(true, vec![log]),
        &params,
        &context,
    );
    assert!(matches!(
        &events[..],
        [KuruOrderEvent::Rejected { reason, .. }]
            if reason.message() == "intent failed: undecodable failure"
    ));
}

/// A stale epoch Relay's wrapper caught is still the restart fatal.
#[test]
fn a_relayed_stale_authorization_epoch_is_fatal() {
    let context = context(&[]);
    let params = params(&context);
    let request = packed_transaction(
        &params,
        &context,
        &[],
        &[limit("stale", Side::Buy, 0.0206, 1000.0)],
        &mut Vec::new(),
    )
    .unwrap()
    .unwrap();
    let logs = vec![relayed_failure_log(&[0x09, 0xc0, 0x4c, 0x5a])];
    let events = events_from_receipt(&request.pending, &receipt(true, logs), &params, &context);
    assert!(revert::stale_authorization(&events, "0xfeed").is_some());
}

/// A placement whose Relay reply was lost, and which the chain could not
/// settle, may rest on the book with nothing tracking it. The shutdown sweep
/// waits until its intent has expired, then cancels it from what the chain
/// says the account rests.
#[test]
fn the_shutdown_sweep_cancels_an_order_whose_relay_reply_was_lost() {
    use super::relay::tests::{broadcast, mock_relay};
    use crate::mock_rpc::mock_rpc;
    use serde_json::json;

    fn slot_reads(occupied: Option<(u8, u64)>) -> Vec<(&'static str, serde_json::Value)> {
        (0..slots::MAX_SLOTS)
            .map(|slot| {
                let order_id = occupied
                    .filter(|(occupied, _)| *occupied == slot)
                    .map_or(0, |(_, order_id)| order_id);
                ("eth_call", json!({"result": format!("0x{order_id:064x}")}))
            })
            .collect()
    }

    // A 502 that is not Relay's JSON: the request may have been broadcast.
    let (relay_url, relay_server) = mock_relay(vec![
        ("/relay", 502, json!(null)),
        broadcast(&format!("0x{}", "b1".repeat(32))),
    ]);
    let mut rpc = slot_reads(Some((0, 900)));
    rpc.push(("eth_getTransactionReceipt", empty_receipt()));
    rpc.push((
        "eth_getBlockByNumber",
        json!({"result": {"timestamp": "0x1"}}),
    ));
    rpc.extend(slot_reads(None));
    let (rpc_url, rpc_server) = mock_rpc(rpc);
    // The worker's read of whether the intent ran fails, so it stays fatal.
    let (lost_rpc_url, lost_rpc_server) = mock_rpc(vec![(
        "eth_getBlockByNumber",
        json!({"error": {"code": -32000, "message": "upstream unavailable"}}),
    )]);
    let context = context(&[]);
    let config = KuruRpcTransactionClientConfig::new(rpc_url, format!("{:064x}", 1))
        .with_chain_id(143)
        .with_fees(100, 2);
    let mut tx_client = KuruRpcTransactionClient::try_new(config).unwrap();
    tx_client.kuru2_relays = vec![
        Kuru2Relay::for_test_key(relay_url, 1, 3, 0, true)
            .with_deadline(Duration::ZERO)
            .with_rpc(lost_rpc_url),
    ];
    let mut client = KuruAsyncExecutionClient::new(tx_client, params(&context));

    client
        .submit_limit(limit("lost", Side::Buy, 0.0206, 1000.0))
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let fatal = loop {
        if let Err(error) = client.check_health() {
            break error;
        }
        assert!(std::time::Instant::now() < deadline, "no fatal");
        std::thread::sleep(Duration::from_millis(5));
    };
    assert!(
        fatal.message().contains("HTTP_ERROR")
            && fatal.message().contains("could not tell whether it ran"),
        "{}",
        fatal.message()
    );
    lost_rpc_server.join().unwrap();

    assert_eq!(client.sweep_after_shutdown().unwrap(), Some(1));
    // Swept once; a second shutdown path finds nothing to do.
    assert_eq!(client.sweep_after_shutdown().unwrap(), None);
    rpc_server.join().unwrap();
    let received = relay_server.join().unwrap();
    // The sweep cancels slot 0, which the lost placement took...
    assert_eq!(
        received[1].body["payload"]["packedOps"],
        format!("0x{}", hex::encode(packed_op(0, 0, 0, 0)))
    );
    // ...once the lost intent's deadline (the second it was signed in) and
    // the block-time margin have passed.
    assert!(
        received[1].at - received[0].at >= Duration::from_secs(1),
        "{:?}",
        received[1].at - received[0].at
    );
}

/// Once the sweep has closed the gate, a send worker signs nothing more.
#[test]
fn a_closed_signing_gate_stops_a_relay_before_it_signs() {
    let mut relays = vec![Kuru2Relay::for_test_key(
        "http://127.0.0.1:1".into(),
        1,
        3,
        0,
        true,
    )];
    let tx_client = KuruRpcTransactionClient::try_new(
        KuruRpcTransactionClientConfig::new("http://127.0.0.1:1", format!("{:064x}", 1))
            .with_chain_id(143)
            .with_fees(100, 2),
    )
    .unwrap();
    let sweep = Kuru2Sweep::new(tx_client, &mut relays).unwrap();
    let context = context(&[]);
    // Nothing was signed, so the sweep does not wait. It fails on the
    // unreachable RPC, but only after closing the gate.
    assert!(sweep.run(&params(&context)).is_err());
    let error = relays[0]
        .submit(&WalletIntent::Replace { ops: vec![[0; 32]] }, [1; 32])
        .unwrap_err();
    assert_eq!(error.code, "SIGNING_CLOSED");
}

/// A startup or shutdown cancel that Relay's wrapper caught lands in a
/// successful transaction. The call fails with the wrapper's reason rather
/// than reading on as if the cancel had run.
#[test]
fn a_relayed_startup_cancel_the_wrapper_caught_fails_with_its_reason() {
    use super::relay::tests::{broadcast, mock_relay};
    use crate::mock_rpc::mock_rpc;
    use serde_json::json;

    let tx_hash = format!("0x{}", "c1".repeat(32));
    let (relay_url, relay_server) = mock_relay(vec![broadcast(&tx_hash)]);
    let failure = relayed_failure_log(&function_selector("StaleAuthorizationEpoch()"));
    let (rpc_url, rpc_server) = mock_rpc(vec![
        (
            "eth_getTransactionReceipt",
            json!({"result": {
                "transactionHash": tx_hash,
                "status": "0x1",
                "blockNumber": "0x10",
                "logs": [{
                    "address": failure.address,
                    "topics": [failure.topic0],
                    "data": format!("0x{}", hex::encode(&failure.data)),
                    "logIndex": "0x0",
                }],
            }}),
        ),
        (
            "eth_getBlockByNumber",
            json!({"result": {"timestamp": "0x1"}}),
        ),
    ]);
    let config = KuruRpcTransactionClientConfig::new(rpc_url, format!("{:064x}", 1))
        .with_chain_id(143)
        .with_fees(100, 2);
    let mut client = KuruRpcTransactionClient::try_new(config).unwrap();
    client.kuru2_relays = vec![Kuru2Relay::for_test_key(relay_url, 1, 3, 0, true)];

    let error = client
        .relay_startup_call(
            &WalletIntent::Replace { ops: vec![[0; 32]] },
            [1; 32],
            "shutdown cancel",
        )
        .unwrap_err();

    assert_eq!(
        error.message(),
        format!("shutdown cancel {tx_hash}: intent failed: StaleAuthorizationEpoch()")
    );
    rpc_server.join().unwrap();
    relay_server.join().unwrap();
}

/// The intent nonce a test relay whose wallet last saw `LOST_LAST_NONCE` signs
/// next: past any clock, so it does not depend on when the test runs.
const LOST_LAST_NONCE: u64 = 5_000_000_000_000;

/// A quote whose Relay connection drops after the request is sent, so the
/// intent may or may not have gone out, with `rpc` answering the chain reads
/// that settle it. Returns the client's answers and its health once they
/// arrive, and the RPC requests made.
fn quote_with_lost_relay_reply(
    rpc: Vec<(&'static str, serde_json::Value)>,
) -> (
    Vec<KuruOrderEvent>,
    Result<(), KuruClientError>,
    Arc<Kuru2Context>,
    Vec<serde_json::Value>,
) {
    use super::relay::tests::dropping_relay;
    use crate::mock_rpc::mock_rpc;

    let (relay_url, relay_server) = dropping_relay();
    let (rpc_url, rpc_server) = mock_rpc(rpc);
    let context = context(&[]);
    let config = KuruRpcTransactionClientConfig::new(rpc_url.clone(), format!("{:064x}", 1))
        .with_chain_id(143)
        .with_fees(100, 2);
    let mut tx_client = KuruRpcTransactionClient::try_new(config).unwrap();
    // A deadline of now: settling waits only the block-time margin.
    tx_client.kuru2_relays = vec![
        Kuru2Relay::for_test_key(relay_url, 1, 3, LOST_LAST_NONCE, true)
            .with_deadline(std::time::Duration::ZERO)
            .with_rpc(rpc_url),
    ];
    let mut client = KuruAsyncExecutionClient::new(tx_client, params(&context));

    client
        .submit_limit(limit("lost", Side::Buy, 0.0206, 1000.0))
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    let mut events = Vec::new();
    let health = loop {
        events.extend(client.poll_events());
        let health = client.check_health();
        if !events.is_empty() || health.is_err() {
            break health;
        }
        assert!(std::time::Instant::now() < deadline, "no answer");
        std::thread::sleep(std::time::Duration::from_millis(5));
    };
    assert_eq!(
        relay_server.join().unwrap(),
        1,
        "the intent is never resent"
    );
    let requests = rpc_server.join().unwrap();
    (events, health, context, requests)
}

fn last_seen_nonce(nonce: u64) -> serde_json::Value {
    serde_json::json!({"result": format!("0x{nonce:064x}")})
}

/// The node's finalized block, stamped after any deadline a test signs, so
/// the lost intent's chain reads are pinned to it.
const LOST_ANCHOR: &str = "0x200";

fn finalized_past_deadline() -> (&'static str, serde_json::Value) {
    (
        "eth_getBlockByNumber",
        serde_json::json!({"result": {"number": LOST_ANCHOR, "timestamp": "0xffffffff"}}),
    )
}

/// Relay's reply is lost and the wallet never saw the intent's nonce: once
/// past its deadline it cannot run, so the quote is rejected, its slot is
/// free again, and the strategy keeps trading.
#[test]
fn a_lost_relay_reply_whose_intent_never_ran_rejects_the_quote() {
    use super::relay::tests::WALLET;

    let (events, health, context, requests) = quote_with_lost_relay_reply(vec![
        finalized_past_deadline(),
        ("eth_call", last_seen_nonce(LOST_LAST_NONCE)),
    ]);

    health.unwrap();
    assert!(matches!(
        &events[..],
        [KuruOrderEvent::Rejected { internal_order_id, reason, transaction_hash: None, .. }]
            if internal_order_id.as_str() == "lost"
                && reason == "Relay reply lost; the intent expired without running"
    ));
    assert_eq!(context.free_slots(), usize::from(slots::MAX_SLOTS));
    assert_eq!(requests[1][0]["to"], WALLET);
    assert_eq!(requests[1][1], LOST_ANCHOR);
}

/// Relay's reply is lost but the intent ran: its transaction is found by the
/// wallet's log of its nonce, and the quote is answered from that receipt.
#[test]
fn a_lost_relay_reply_whose_intent_ran_is_answered_from_its_receipt() {
    use crate::evm::hex::hex_data;
    use serde_json::json;

    let nonce = LOST_LAST_NONCE + 1;
    let tx_hash = format!("0x{}", "fe".repeat(32));
    let wallet_log = json!({
        "topics": ["0xb297136c1c3bba76101123d6e6d6fcb9e67b1a074c9d04a9e8079c12d0d715b1"],
        "data": format!(
            "0x{}{}{nonce:064x}",
            "00".repeat(32),
            hex::encode(client_order_id_word(&[&InternalOrderId::from("lost")])),
        ),
        "transactionHash": tx_hash,
    });
    let book = book_log(&[Book {
        user: ACCOUNT,
        slot: 0,
        live: true,
        is_buy: true,
        outcome: 2,
        price: 2_060_000,
        size: 1000 * MON,
        order_id: 300,
        op: 0,
    }]);
    let (events, health, context, _) = quote_with_lost_relay_reply(vec![
        finalized_past_deadline(),
        ("eth_call", last_seen_nonce(nonce)),
        ("eth_getLogs", json!({"result": [wallet_log]})),
        (
            "eth_getTransactionReceipt",
            json!({"result": {
                "transactionHash": tx_hash,
                "status": "0x1",
                "blockNumber": "0x1f0",
                "logs": [{
                    "address": MARKET,
                    "topics": [book.topic0],
                    "data": hex_data(&book.data),
                    "logIndex": "0x1",
                }],
            }}),
        ),
        (
            "eth_getBlockByNumber",
            json!({"result": {"timestamp": "0x1"}}),
        ),
    ]);

    health.unwrap();
    assert!(matches!(
        &events[..],
        [KuruOrderEvent::Accepted { internal_order_id, venue_order_id, .. }]
            if internal_order_id.as_str() == "lost" && venue_order_id.as_str() == "300"
    ));
    assert_eq!(context.slots().order_in(0), Some(300));
}

/// A used nonce with no log of the intent cannot be told apart: it stays the
/// fatal it was, for the shutdown sweep to clean up.
#[test]
fn a_lost_relay_reply_that_the_chain_cannot_settle_is_fatal() {
    use serde_json::json;

    let empty = json!({"result": []});
    let (events, health, _, _) = quote_with_lost_relay_reply(vec![
        finalized_past_deadline(),
        ("eth_call", last_seen_nonce(LOST_LAST_NONCE + 1)),
        ("eth_getLogs", empty.clone()),
        ("eth_getLogs", empty.clone()),
        ("eth_getLogs", empty),
    ]);

    assert!(events.is_empty());
    let error = health.unwrap_err().to_string();
    assert!(error.contains("TRANSPORT"), "{error}");
    assert!(error.contains("could not tell whether it ran"), "{error}");
}
