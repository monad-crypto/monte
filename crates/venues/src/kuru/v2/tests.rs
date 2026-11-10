use super::*;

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
    let mut params = KuruOrderBookParams::new(100_000_000, MON, 18, 6);
    params.protocol = KuruProtocol::V2(context.clone());
    params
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
fn a_batch_cancels_first_then_places_into_free_slots_and_prices_gas_per_op() {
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
            Kuru2Leg::Cancel {
                slot: 0,
                operation_index: 0,
                order_id: 100
            },
            // Slot 0 is busy until the cancel settles.
            Kuru2Leg::Place {
                slot: 1,
                operation_index: 1
            },
            Kuru2Leg::Place {
                slot: 2,
                operation_index: 2
            },
        ]
    );
    assert_eq!(request.request.gas_limit, Some(420_000 + 3 * 100_000));
    assert_eq!(context.free_slots(), 59);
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
            } => (internal_order_id.as_str(), reason.as_str()),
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
        [KuruOrderEvent::CancelRejected { reason, .. }] if reason == NOT_LIVE_REASON
    ));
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
            outcome: 7,
            price: 2_050_000,
            size: 1000 * MON,
            order_id: 100,
            op: 0,
        },
        Book {
            user: ACCOUNT,
            slot: 1,
            live: true,
            is_buy: true,
            outcome: 2,
            price: 2_060_000,
            size: 1000 * MON,
            order_id: 300,
            op: 1,
        },
        Book {
            user: 0,
            slot: 2,
            live: false,
            is_buy: false,
            outcome: 6,
            price: 0,
            size: 0,
            order_id: 0,
            op: 2,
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
    // Slot 0 (cancelled) and 2 (never placed) are free again; 1 holds 300.
    assert_eq!(context.slots().order_in(1), Some(300));
    assert_eq!(context.free_slots(), 61);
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
        [KuruOrderEvent::CancelRejected { reason, .. }] if reason == NOT_LIVE_REASON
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
    assert_eq!(request.request.gas_limit, Some(600_000));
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
    // The order still rests in slot 0; slot 1 was never used.
    assert_eq!(context.slots().order_in(0), Some(100));
    assert_eq!(context.free_slots(), 61);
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
    tx_client.kuru2_relay = Some(Kuru2Relay::for_test(relay_url, 3, 0));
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
