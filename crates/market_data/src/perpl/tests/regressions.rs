use super::*;

fn order(id: u64, expiry: Option<u64>) -> NormalizedOrder {
    NormalizedOrder {
        order_id: id,
        account_id: 25,
        order_type: OrderType::OpenLong,
        side: BookSide::Buy,
        price_raw: 100u64.into(),
        lot_raw: 10u64.into(),
        expiry_block: expiry,
        locked_balance_cns: None,
        amount_cns: None,
        balance_cns: None,
    }
}

fn placed_event() -> DecodedEvent {
    event(
        RawPayload::OrderPlaced(OrderPlaced {
            order_id: 1,
            lot_lns: 10u64.into(),
            locked_balance_cns: 0u64.into(),
            amount_cns: 0.into(),
            balance_cns: 0u64.into(),
        }),
        1,
    )
}

fn change_request() -> OrderRequest {
    match decode_payload(
        ORDER_REQUEST_TOPIC0,
        &[
            30, 25, 1, 1, 6, 100, 10, 200, 0, 0, 0, 20, 100, 0, 0, 0, 100,
        ]
        .into_iter()
        .map(word)
        .collect::<Vec<_>>(),
    )
    .unwrap()
    .unwrap()
    {
        RawPayload::OrderRequest(r) => r,
        _ => unreachable!(),
    }
}

#[test]
fn renewed_order_recovers_side_after_expiry() {
    let mut runtime = test_book();
    runtime.insert_order(&order(1, Some(100)), &placed_event());
    runtime
        .prune_expired_orders_before(&test_market(), 151, None)
        .unwrap();
    let state = PerplState {
        markets: vec![runtime],
    };
    assert_eq!(
        state.order_change_book_attrs(&change_request(), 1),
        Some((OrderType::OpenLong, BookSide::Buy))
    );
}

#[test]
fn same_price_increase_loses_priority_but_reduction_does_not() {
    let mut runtime = test_book();
    runtime.insert_order(&order(50, None), &placed_event());
    runtime.insert_order(&order(2, None), &placed_event());
    let mut first = order(50, None);
    first.lot_raw = 20u64.into();
    runtime.change_order(&first, &placed_event());
    let seq = |r: &PerplMarketState, id| r.orders[&OrderKey::new(25, id)].queue_sequence;
    assert!(seq(&runtime, 50) > seq(&runtime, 2));
    let priority = seq(&runtime, 50);
    first.lot_raw = 5u64.into();
    runtime.change_order(&first, &placed_event());
    assert_eq!(seq(&runtime, 50), priority);
}

#[test]
fn placement_serialization_keeps_expiry() {
    let placed = order(1, Some(100));
    let payload = payload_avro(&NormalizedPayload::OrderPlaced(placed), &test_market()).unwrap();
    let Value::Union(_, value) = payload else {
        panic!()
    };
    let Value::Record(fields) = *value else {
        panic!()
    };
    assert!(fields.iter().any(|(name, value)| name == "expiryBlock"
        && matches!(value, Value::Union(1, v) if matches!(**v, Value::Long(100)))));
}

#[test]
fn v2_topics_are_acquired_and_decoded_alongside_v1() {
    let request_v2 = "0xb585865280072cb0f2cb5cf0f49f0e0224c09fa012c92c5f33eabf10287b8beb";
    let maker_v2 = "0xa59d6df87b5cb9e8cca8c09e8f1e240b7a1d4a2ee8f6c636c12ce22b43b82d70";
    let taker_v2 = "0x9d9bc0117914a61672fc4d289495e1031d64c5f8d4a714db38b52c85856d4999";
    for topic in [
        ORDER_REQUEST_TOPIC0,
        MAKER_ORDER_FILLED_TOPIC0,
        TAKER_ORDER_FILLED_TOPIC0,
        request_v2,
        maker_v2,
        taker_v2,
    ] {
        assert!(
            ORDER_EVENT_TOPIC0S.contains(&topic),
            "topic omitted: {topic}"
        );
    }
    let mut request: Vec<_> = [
        30, 25, 1, 1, 0, 100, 10, 200, 0, 0, 0, 20, 100, 0, 0, 0, 100,
    ]
    .into_iter()
    .map(word)
    .collect();
    assert!(matches!(
        decode_payload(ORDER_REQUEST_TOPIC0, &request).unwrap(),
        Some(RawPayload::OrderRequest(_))
    ));
    request.extend([word(18 * 32), word(0)]);
    let Some(RawPayload::OrderRequest(decoded)) = decode_payload(request_v2, &request).unwrap()
    else {
        panic!()
    };
    assert_eq!(decoded.expiry_block, Some(200));
    assert_eq!(decoded.price_pns, 100u64.into());
    let fill: Vec<_> = [30, 25, 1, 100, 4, 1, 2, 3, 4, 7, 99]
        .into_iter()
        .map(word)
        .collect();
    let Some(RawPayload::MakerOrderFilled(decoded)) = decode_payload(maker_v2, &fill).unwrap()
    else {
        panic!()
    };
    assert_eq!(decoded.lot_lns, 4u64.into());
    assert_eq!(decoded.balance_cns, 4u64.into());
    assert!(matches!(
        decode_payload(taker_v2, &fill[..9]).unwrap(),
        Some(RawPayload::TakerOrderFilled(_))
    ));
}

#[test]
fn malformed_v2_extension_and_truncated_fills_are_rejected() {
    let mut words = vec![word(0); 19];
    words[17] = word(18 * 32);
    words[18] = word(1);
    assert!(decode_payload(ORDER_REQUEST_V2_TOPIC0, &words).is_err());
    words[18] = word(0);
    words[17] = word(17 * 32);
    assert!(decode_payload(ORDER_REQUEST_V2_TOPIC0, &words).is_err());
    assert!(decode_payload(MAKER_ORDER_FILLED_V2_TOPIC0, &vec![word(0); 10]).is_err());
    assert!(decode_payload(TAKER_ORDER_FILLED_V2_TOPIC0, &vec![word(0); 8]).is_err());
}
#[test]
fn remaining_lock_only_marks_context_without_live_removal() {
    let mut runtime = test_book();
    runtime.insert_order(&order(1, None), &placed_event());
    let payload = NormalizedPayload::ClearingOrder {
        reason: ClearingReason::RemainingLockBeyondBalance,
        account_id: 25,
        order_id: 1,
        price_raw: None,
        remaining_lot_raw: None,
        locked_balance_cns: 0u64.into(),
        excessive_locked_balance_cns: None,
        recycler_account_id: None,
        recycler_amount_cns: None,
        recycler_balance_cns: None,
    };
    assert!(
        runtime
            .live_order_updates(&test_market(), &placed_event(), &payload)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn recorded_mainnet_v1_and_v2_logs_decode() {
    let records: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/perpl_book/mainnet_abi_logs.json"
    ))
    .unwrap();
    let expected = [
        (1, 953, 168, 637709, 5000),
        (1, 4609, 40, 638003, 470),
        (0, 0, 0, 638003, 470),
        (90, 4638, 0, 4269, 702037),
        (60, 25, 33, 473801, 6),
        (0, 0, 0, 473801, 6),
    ];
    for (record, (market, account, id, price, lot)) in
        records.as_array().unwrap().iter().zip(expected)
    {
        let log: RpcLog = serde_json::from_value(record["log"].clone()).unwrap();
        let topic = &log.topics[0];
        assert!(ORDER_EVENT_TOPIC0S.contains(&topic.as_str()));
        match decode_payload(topic, &abi_words(&log.data).unwrap())
            .unwrap()
            .unwrap()
        {
            RawPayload::OrderRequest(r) => {
                assert_eq!((r.perp_id, r.account_id, r.order_id), (market, account, id));
                assert_eq!(
                    (r.price_pns, r.lot_lns),
                    (BigUint::from(price as u64), BigUint::from(lot as u64))
                );
            }
            RawPayload::MakerOrderFilled(f) => {
                assert_eq!((f.perp_id, f.account_id, f.order_id), (market, account, id));
                assert_eq!(
                    (f.price_pns, f.lot_lns),
                    (BigUint::from(price as u64), BigUint::from(lot as u64))
                );
            }
            RawPayload::TakerOrderFilled(f) => assert_eq!(
                (f.entry_price_pns, f.lot_lns),
                (BigUint::from(price as u64), BigUint::from(lot as u64))
            ),
            _ => panic!("unexpected decoded event"),
        }
    }
}

fn maker_fill_remaining_lot_raw(row: &Value) -> Option<BigUint> {
    let Value::Record(fields) = row else { panic!() };
    let Value::Union(_, payload) = &fields.iter().find(|(n, _)| n == "payload").unwrap().1 else {
        panic!()
    };
    let Value::Record(payload) = payload.as_ref() else {
        panic!()
    };
    match &payload
        .iter()
        .find(|(n, _)| n == "remainingLotRaw")
        .unwrap()
        .1
    {
        Value::Union(_, value) => match value.as_ref() {
            Value::Null => None,
            Value::Decimal(decimal) => Some(BigUint::from_bytes_be(
                &Vec::<u8>::try_from(decimal).unwrap(),
            )),
            other => panic!("unexpected remainingLotRaw {other:?}"),
        },
        other => panic!("unexpected remainingLotRaw {other:?}"),
    }
}

#[test]
fn expired_order_attributes_survive_a_restart_so_a_renewal_normalizes() {
    // A change request names an order that may have expired long ago and
    // carries neither a side nor an order type. The book is rebuilt from the
    // archive, which cannot supply those, so they have their own file.
    let root = std::env::temp_dir().join(format!("perpl-expired-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);

    let mut book = test_book();
    book.insert_order(&order(1, Some(100)), &placed_event());
    book.prune_expired_orders_before(&test_market(), 151, None)
        .unwrap();
    assert!(book.orders.is_empty(), "the order expired");
    let before = PerplState {
        markets: vec![book],
    };
    expired::save(&root, &before).unwrap();

    // Restart: the book comes back from the archive without the attributes.
    let mut after = PerplState {
        markets: vec![test_book()],
    };
    assert_eq!(
        after.order_change_book_attrs(&change_request(), 1),
        None,
        "nothing to recover them from yet"
    );
    expired::load_into(&root, &mut after).unwrap();
    assert_eq!(
        after.order_change_book_attrs(&change_request(), 1),
        Some((OrderType::OpenLong, BookSide::Buy)),
        "the renewal recovers its side from the remembered order"
    );
    let _ = std::fs::remove_dir_all(&root);
}
