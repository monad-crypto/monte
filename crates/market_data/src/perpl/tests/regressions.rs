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
    let mut runtime = test_runtime(test_market());
    runtime.insert_order(&order(1, Some(100)), &placed_event());
    runtime.prune_expired_orders_before(151, None).unwrap();
    let app = test_app(runtime);
    assert_eq!(
        app.order_change_book_attrs(&change_request(), 1),
        Some((OrderType::OpenLong, BookSide::Buy))
    );
}

#[test]
fn same_price_increase_loses_priority_but_reduction_does_not() {
    let mut runtime = test_runtime(test_market());
    runtime.insert_order(&order(50, None), &placed_event());
    runtime.insert_order(&order(2, None), &placed_event());
    let mut first = order(50, None);
    first.lot_raw = 20u64.into();
    runtime.change_order(&first, &placed_event());
    let seq = |r: &MarketRuntime, id| r.orders[&OrderKey::new(25, id)].queue_sequence;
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

fn writable_app(label: &str) -> (App, PathBuf) {
    let root = std::env::temp_dir().join(format!(
        "perpl-{label}-{}-{}",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap()
    ));
    let mut app = test_app(test_runtime(test_market()));
    app.config.data_dir = root.clone();
    app.config.checkpoint_path = root.join("checkpoint.json");
    app.config.write_start_ns = None;
    let market = app.markets.get_mut(&30).unwrap();
    market.last_snapshot_minute_ns = Some(-MINUTE_NS);
    market.event_writer = RotatingAvroWriter::new(
        DatasetKind::OrderEvent,
        app.event_schema,
        Codec::Null,
        root.clone(),
        &market.config,
        [0; 20],
        None,
        None,
    );
    market.snapshot_writer = RotatingAvroWriter::new(
        DatasetKind::OrderBookSnapshot,
        app.snapshot_schema,
        Codec::Null,
        root.clone(),
        &market.config,
        [0; 20],
        None,
        None,
    );
    (app, root)
}

#[tokio::test]
async fn expiry_metadata_survives_checkpoint_and_renewal() {
    let (mut app, root) = writable_app("renewal");
    app.markets
        .get_mut(&30)
        .unwrap()
        .insert_order(&order(1, Some(100)), &placed_event());
    app.expire_at_block(100, 100_000_000_000).unwrap();
    app.next_block = 101;
    app.finalize_and_checkpoint().await.unwrap();
    let cp = CheckpointFile::load(&root.join("checkpoint.json")).unwrap();
    assert!(cp.market(30).unwrap().orders.is_empty());
    let mut runtime = test_runtime(test_market());
    runtime.expired_orders = restore_expired_orders(cp.market(30)).unwrap();
    let mut restarted = test_app(runtime);
    let mut request = event(RawPayload::OrderRequest(change_request()), 1);
    request.block_number = 150;
    restarted.apply_event(request).unwrap();
    let mut changed = event(
        RawPayload::OrderChanged(OrderChanged {
            order_id: 1,
            price_pns: 100u64.into(),
            lot_lns: 10u64.into(),
            expiry_block: Some(200),
            locked_balance_cns: 0u64.into(),
            balance_cns: 0u64.into(),
        }),
        2,
    );
    changed.block_number = 150;
    restarted.apply_event(changed).unwrap();
    assert_eq!(
        restarted.markets[&30].orders[&OrderKey::new(25, 1)].expiry_block,
        Some(200)
    );
    assert!(restarted.markets[&30].expired_orders.is_empty());
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn snapshot_before_expiry_keeps_order_and_later_snapshot_removes_it() {
    let (mut app, root) = writable_app("snapshot");
    app.markets
        .get_mut(&30)
        .unwrap()
        .insert_order(&order(1, Some(75)), &placed_event());
    app.block_cache.insert(
        75,
        BlockInfo {
            timestamp_ns: 75_000_000_000,
        },
    );
    app.block_cache.insert(
        180,
        BlockInfo {
            timestamp_ns: 180_000_000_000,
        },
    );
    app.process_ordered_events(1, 180, vec![]).await.unwrap();
    app.next_block = 181;
    app.finalize_and_checkpoint().await.unwrap();
    let path = fs::read_dir(root.join("orderbook_snapshots/30/1970/01/01"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let rows = apache_avro::Reader::new(File::open(path).unwrap())
        .unwrap()
        .map(|r| r.unwrap())
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 3);
    for row in rows {
        let Value::Record(fields) = row else { panic!() };
        let get = |name: &str| &fields.iter().find(|(n, _)| n == name).unwrap().1;
        let Value::Long(timestamp) = get("snapshotTimestampNs") else {
            panic!()
        };
        let Value::Array(bids) = get("bids") else {
            panic!()
        };
        assert_eq!(
            bids.len(),
            usize::from(*timestamp <= 60_000_000_000),
            "snapshot at {timestamp}"
        );
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn remaining_lock_only_marks_context_without_live_removal() {
    let mut runtime = test_runtime(test_market());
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
            .live_order_updates(&placed_event(), &payload)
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

#[tokio::test]
async fn resumed_writer_rejects_incompatible_container_schema() {
    let (mut app, root) = writable_app("schema");
    app.markets
        .get_mut(&30)
        .unwrap()
        .insert_order(&order(1, Some(100)), &placed_event());
    app.expire_at_block(100, 100_000_000_000).unwrap();
    let market = app.markets.get_mut(&30).unwrap();
    market.event_writer.close().unwrap();
    let resume = market.event_writer.current_file_state().unwrap();
    let mut incompatible = RotatingAvroWriter::new(
        DatasetKind::OrderEvent,
        app.snapshot_schema,
        Codec::Null,
        root.clone(),
        &market.config,
        [0; 20],
        None,
        resume,
    );
    let error = incompatible
        .append(100_000_000_000, Value::Null)
        .unwrap_err();
    assert!(error.to_string().contains("schema changed"), "{error:#}");
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn fill_in_expiry_block_precedes_expiration() {
    let (mut app, root) = writable_app("expiry-fill");
    app.markets
        .get_mut(&30)
        .unwrap()
        .insert_order(&order(1, Some(100)), &placed_event());
    let mut fill = event(
        RawPayload::MakerOrderFilled(MakerOrderFilled {
            perp_id: 30,
            account_id: 25,
            order_id: 1,
            price_pns: 100u64.into(),
            lot_lns: 4u64.into(),
            fee_cns: 0u64.into(),
            locked_balance_cns: 0u64.into(),
            amount_cns: 0.into(),
            balance_cns: 0u64.into(),
        }),
        2,
    );
    fill.block_number = 100;
    fill.timestamp_ns = 100_000_000_000;
    app.block_cache.insert(
        100,
        BlockInfo {
            timestamp_ns: fill.timestamp_ns,
        },
    );
    app.process_ordered_events(100, 100, vec![fill])
        .await
        .unwrap();
    assert!(app.markets[&30].orders.is_empty());
    // Expired rather than fully filled, so the renewal memo is retained.
    assert!(
        app.markets[&30]
            .expired_orders
            .contains_key(&OrderKey::new(25, 1))
    );
    app.next_block = 101;
    app.finalize_and_checkpoint().await.unwrap();
    let path = fs::read_dir(root.join("order_events/30/1970/01/01"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let rows = apache_avro::Reader::new(File::open(path).unwrap())
        .unwrap()
        .map(|r| r.unwrap())
        .collect::<Vec<_>>();
    let types: Vec<_> = rows
        .iter()
        .map(|row| {
            let Value::Record(fields) = row else { panic!() };
            let Value::Enum(_, name) = &fields.iter().find(|(n, _)| n == "eventType").unwrap().1
            else {
                panic!()
            };
            name.as_str()
        })
        .collect();
    assert_eq!(types, vec!["MakerOrderFilled", "OrderExpired"]);
    // remainingLotRaw is derived from the resting order, so a non-null 6 proves
    // the fill was normalized while the order was still on the book.
    assert_eq!(maker_fill_remaining_lot_raw(&rows[0]), Some(6u64.into()));
    fs::remove_dir_all(root).unwrap();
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
fn checkpoint_written_before_narrowing_still_restores_renewal_metadata() {
    // Expired entries used to persist the whole order. Nothing read anything but
    // the order type and side, so the extra fields are ignored rather than
    // forcing a checkpoint reset on upgrade.
    let wide = r#"{
        "market_id": 30,
        "symbol": "MONAUSDP",
        "last_snapshot_minute_ns": null,
        "next_queue_sequence": 5,
        "last_position": null,
        "orders": [],
        "expired_orders": [{
            "order_id": 1,
            "account_id": 25,
            "order_type": "OpenLong",
            "side": "Buy",
            "price_raw_decimal": "100",
            "lot_raw_decimal": "6",
            "expiry_block": 100,
            "queue_sequence": 4,
            "last_block_number": 100,
            "last_transaction_hash_hex": "0x0000000000000000000000000000000000000000000000000000000000000000",
            "last_log_index": 2,
            "last_timestamp_ns": 100000000000
        }],
        "event_file": null,
        "snapshot_file": null
    }"#;
    let market: PersistedMarketState = serde_json::from_str(wide).unwrap();
    let restored = restore_expired_orders(Some(&market)).unwrap();
    let attrs = restored[&OrderKey::new(25, 1)];
    assert_eq!(attrs.order_type, OrderType::OpenLong);
    assert_eq!(attrs.side, BookSide::Buy);
}

#[tokio::test]
async fn block_timestamp_prefetch_is_a_no_op_without_clickhouse() {
    // Without a ClickHouse client the prefetch is a no-op, so a lazily cached
    // entry survives: the RPC path must keep its existing behaviour.
    let mut app = test_app(test_runtime(test_market()));
    app.block_cache.insert(7, BlockInfo { timestamp_ns: 70 });
    app.prefetch_block_infos(100, 200).await.unwrap();
    assert_eq!(app.block_cache.get(&7).map(|b| b.timestamp_ns), Some(70));
    assert_eq!(app.block_info(7).await.unwrap().timestamp_ns, 70);
}
