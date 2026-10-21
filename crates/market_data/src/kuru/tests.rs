use super::*;

#[test]
fn scale_rounding_matches_expected_examples() {
    let raw = BigUint::from(2_461_900u64);
    let scale = BigUint::from(100_000_000u64);
    let scaled = round_to_scale_6(&raw, &scale);
    assert_eq!(scaled.to_str_radix(10), "24619");
}

#[test]
fn parses_market_data_config_markets() {
    let config: KuruMarketDataConfigFile = serde_json::from_str(
        r#"{
          "markets": [
            {
              "symbol": "MON/USDC",
              "address": "0x065c9d28e428a0db40191a54d33d5b7c71a9c394"
            },
            {
              "symbol": "WETH/USDC",
              "address": "0xa6aFD386135B7D41A6C40C525abC4A1019b0D132"
            }
          ]
        }"#,
    )
    .unwrap();

    let markets = market_configs_from_file(&config.markets).unwrap();
    assert_eq!(markets.len(), 2);
    assert_eq!(markets[0].symbol, "MON/USDC");
    assert_eq!(
        address_hex(&markets[1].address),
        "0xa6afd386135b7d41a6c40c525abc4a1019b0d132"
    );
}

#[test]
fn decodes_flipped_order_created_as_order_created() {
    let data_words = abi_words(
        "0x\
         0000000000000000000000000000000000000000000000000000000002ec7130\
         0000000000000000000000000000000000000000000000000000000000000000\
         000000000000000000000000f7fb0e8ee62d9fcb03400da745ca6e7bf3ca4a09\
         000000000000000000000000000000000000000000000000000001e264acb54f\
         000000000000000000000000000000000000000000000000000000000024eb2c\
         000000000000000000000000000000000000000000000000000000000024ed20\
         0000000000000000000000000000000000000000000000000000000000000001",
    )
    .unwrap();

    let payload =
        decode_flip_order_created_payload(&data_words, FLIPPED_ORDER_CREATED_TOPIC0).unwrap();
    match payload {
        EventPayload::OrderCreated {
            source_event_type,
            order_id,
            owner,
            side,
            price_raw,
            size_raw,
            flipped_id,
            flipped_price_raw,
        } => {
            assert_eq!(source_event_type, SourceEventType::FlippedOrderCreated);
            assert_eq!(order_id, 49_049_904);
            assert_eq!(
                address_hex(&owner),
                "0xf7fb0e8ee62d9fcb03400da745ca6e7bf3ca4a09"
            );
            assert_eq!(side, Side::Buy);
            assert_eq!(price_raw, 2_419_500);
            assert_eq!(size_raw, BigUint::from(2_071_863_276_879u64));
            assert_eq!(flipped_id, 0);
            assert_eq!(flipped_price_raw, 2_420_000);
        }
        _ => panic!("expected normalized OrderCreated payload"),
    }
}

#[test]
fn snapshot_metadata_uses_last_applied_market_position() {
    let params = MarketParams {
        price_precision: 100_000_000,
        size_precision: BigUint::from(1_000_000_000u64),
    };
    let mut orders: HashMap<u64, ActiveOrder> = HashMap::new();
    let last_position = Some(PersistedPosition {
        block_number: 82779718,
        transaction_index: 2,
        log_index: 2,
        transaction_hash_hex: format!("0x{}", "11".repeat(32)),
        block_hash_hex: None,
    });

    let value = build_snapshot_avro(
        1_782_061_500_000_000_000,
        9_900_001,
        &orders,
        last_position.as_ref(),
        &params,
    )
    .unwrap();
    let fields = match value {
        Value::Record(fields) => fields,
        other => panic!("expected snapshot record, got {other:?}"),
    };
    assert_eq!(optional_long(&fields, "lastBlockNumber"), Some(82779718));
    assert_eq!(optional_long(&fields, "lastLogIndex"), Some(2));

    // A later snapshot must not restore an order removed by crossing evidence.
    orders.insert(
        1,
        ActiveOrder {
            order_id: 1,
            owner: [0; 20],
            side: Side::Buy,
            price_raw: 101,
            size_raw: BigUint::from(2u64),
            last_block_number: 1,
            last_transaction_hash: [0; 32],
            last_log_index: 0,
            last_timestamp_ns: 1,
        },
    );
    let event = DecodedEvent {
        block_number: 2,
        transaction_index: 0,
        log_index: 0,
        timestamp_ns: 2,
        transaction_hash: [0; 32],
        block_hash: None,
        payload: EventPayload::OrderCreated {
            source_event_type: SourceEventType::OrderCreated,
            order_id: 2,
            owner: [0; 20],
            side: Side::Sell,
            price_raw: 100,
            size_raw: BigUint::from(2u64),
            flipped_id: 0,
            flipped_price_raw: 0,
        },
    };
    remove_crossed_orders(&mut orders, &event, &params, "KURU.MONUSDC").unwrap();
    assert!(orders.is_empty());

    let book = normalizer_from_active_orders(orders.values(), &params).unwrap();
    let update = book
        .book_snapshot(2, algo_mm_core::InstrumentId::from("KURU.MONUSDC"))
        .unwrap();
    let algo_mm_engine::MarketDataUpdatePayload::Snapshot(
        algo_mm_engine::SnapshotUpdate::BookSnapshot(snapshot),
    ) = &update.payload
    else {
        panic!("expected a book snapshot");
    };
    assert!(snapshot.bids.is_empty());
}

fn optional_long(fields: &[(String, Value)], name: &str) -> Option<i64> {
    let value = fields
        .iter()
        .find_map(|(field_name, value)| (field_name == name).then_some(value))?;
    match value {
        Value::Union(_, value) => match value.as_ref() {
            Value::Long(value) => Some(*value),
            Value::Null => None,
            other => panic!("expected optional long for {name}, got {other:?}"),
        },
        other => panic!("expected optional long for {name}, got {other:?}"),
    }
}
