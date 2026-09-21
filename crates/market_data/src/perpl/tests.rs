use super::*;
use algo_mm_core::Side as CoreSide;
use algo_mm_engine::PerplSourceEventType;

fn word(value: u64) -> Vec<u8> {
    let mut out = vec![0u8; 32];
    out[24..32].copy_from_slice(&value.to_be_bytes());
    out
}

fn event(payload: RawPayload, log_index: u64) -> DecodedEvent {
    DecodedEvent {
        block_number: 1,
        transaction_index: 0,
        log_index,
        timestamp_ns: 1_000_000_000,
        received_timestamp_ns: 1_000_000_100,
        transaction_hash: [7; 32],
        block_hash: Some([8; 32]),
        payload,
    }
}

fn test_market() -> MarketConfig {
    MarketConfig {
        id: 30,
        symbol: "SOLAUSDP".to_string(),
        price_decimals: 2,
        size_decimals: 3,
    }
}

fn test_runtime(market: MarketConfig) -> MarketRuntime {
    MarketRuntime {
        config: market.clone(),
        publisher: BestEffortNatsPublisher::disabled(),
        publisher_session_id: "test-session".to_string(),
        live_sequence_number: 0,
        orders: HashMap::new(),
        expired_orders: HashMap::new(),
        next_queue_sequence: 1,
        last_snapshot_minute_ns: None,
        last_position: None,
        event_writer: RotatingAvroWriter::new(
            DatasetKind::OrderEvent,
            Box::leak(Box::new(
                Schema::parse_str(include_str!("../../schemas/perpl_order_event.avsc")).unwrap(),
            )),
            Codec::Null,
            PathBuf::from("/tmp"),
            &market,
            [0; 20],
            None,
            None,
        ),
        snapshot_writer: RotatingAvroWriter::new(
            DatasetKind::OrderBookSnapshot,
            Box::leak(Box::new(
                Schema::parse_str(include_str!("../../schemas/perpl_snapshot.avsc")).unwrap(),
            )),
            Codec::Null,
            PathBuf::from("/tmp"),
            &market,
            [0; 20],
            None,
            None,
        ),
    }
}

fn test_app(runtime: MarketRuntime) -> App {
    let market = runtime.config.clone();
    let event_schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/perpl_order_event.avsc")).unwrap(),
    ));
    let snapshot_schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/perpl_snapshot.avsc")).unwrap(),
    ));
    let mut markets = HashMap::new();
    markets.insert(market.id, runtime);
    App {
        config: Config {
            http_rpc_url: "http://127.0.0.1:0".to_string(),
            ws_rpc_url: "ws://127.0.0.1:0".to_string(),
            clickhouse_url: None,
            data_dir: PathBuf::from("/tmp"),
            checkpoint_path: PathBuf::from("/tmp/perpl-test-checkpoint.json"),
            instance_address: [0; 20],
            confirmations: 0,
            start_block: None,
            end_block: None,
            write_start_ns: Some(i64::MAX),
            write_end_ns: None,
            rpc_timeout_secs: 1,
            rpc_log_block_span: 1,
            avro_codec: AvroCodecChoice::Null,
            segment_duration: None,
            markets: vec![market],
        },
        event_schema,
        snapshot_schema,
        rpc: RpcClient::new(
            "http://127.0.0.1:0".to_string(),
            "ws://127.0.0.1:0".to_string(),
            1,
        )
        .unwrap(),
        clickhouse: None,
        markets,
        checkpoint: CheckpointFile::default(),
        next_block: 0,
        latest_head: 0,
        block_cache: HashMap::new(),
        current_transaction: None,
        order_context: None,
        unconfigured_market_diagnostics: SummarizedDiagnostics::new(Duration::from_secs(
            DIAGNOSTIC_FLUSH_INTERVAL_SECS,
        )),
        publisher: BestEffortNatsPublisher::disabled(),
        publisher_session_id: "test-session".to_string(),
    }
}

#[test]
fn order_type_maps_to_book_side() {
    assert_eq!(OrderType::OpenLong.side(), Some(BookSide::Buy));
    assert_eq!(OrderType::CloseShort.side(), Some(BookSide::Buy));
    assert_eq!(OrderType::OpenShort.side(), Some(BookSide::Sell));
    assert_eq!(OrderType::CloseLong.side(), Some(BookSide::Sell));
    assert_eq!(OrderType::Cancel.side(), None);
    assert_eq!(OrderType::IncreasePositionCollateral.side(), None);
    assert_eq!(OrderType::Change.side(), None);
    assert_eq!(OrderType::parse(5), OrderType::IncreasePositionCollateral);
    assert_eq!(OrderType::parse(6), OrderType::Change);
}

#[test]
fn decodes_order_request_words() {
    let words = vec![
        word(30),
        word(25),
        word(5_729),
        word(0),
        word(1),
        word(6_280),
        word(21_711),
        word(0),
        word(1),
        word(0),
        word(0),
        word(0),
        word(300),
        word(0),
        word(0),
        word(1_000),
        word(241_437),
    ];
    let payload = decode_payload(ORDER_REQUEST_TOPIC0, &words)
        .unwrap()
        .unwrap();
    match payload {
        RawPayload::OrderRequest(request) => {
            assert_eq!(request.perp_id, 30);
            assert_eq!(request.account_id, 25);
            assert_eq!(request.order_type, OrderType::OpenShort);
            assert_eq!(request.order_type.side(), Some(BookSide::Sell));
            assert_eq!(request.price_pns, BigUint::from(6_280u64));
            assert_eq!(request.lot_lns, BigUint::from(21_711u64));
            assert!(request.post_only);
        }
        _ => panic!("expected OrderRequest"),
    }
}

#[test]
fn decodes_perpl_context_events_for_avro() {
    let completed = decode_payload(ORDER_BATCH_COMPLETED_TOPIC0, &[word(91_234)])
        .unwrap()
        .unwrap();
    match completed {
        RawPayload::OrderBatchCompleted(completed) => {
            assert_eq!(completed.gas_left, 91_234);
        }
        _ => panic!("expected OrderBatchCompleted"),
    }

    let remaining_lock_words = vec![
        word(30),
        word(25),
        word(14),
        word(6_280),
        word(21_711),
        word(1_000),
        word(250),
        word(99),
        word(125),
        word(875),
    ];
    let clearing = decode_payload(CLEARING_REMAINING_LOCK_TOPIC0, &remaining_lock_words)
        .unwrap()
        .unwrap();
    match clearing {
        RawPayload::ClearingOrder(clearing) => {
            assert_eq!(clearing.reason, ClearingReason::RemainingLockBeyondBalance);
            assert_eq!(clearing.perp_id, 30);
            assert_eq!(clearing.price_pns, Some(BigUint::from(6_280u64)));
            assert_eq!(clearing.remaining_lot_lns, Some(BigUint::from(21_711u64)));
            assert_eq!(
                clearing.excessive_locked_balance_cns,
                Some(BigUint::from(250u64))
            );
            assert_eq!(clearing.recycler_account_id, Some(99));
            assert_eq!(clearing.recycler_amount_cns, Some(BigInt::from(125)));
            assert_eq!(clearing.recycler_balance_cns, Some(BigUint::from(875u64)));
        }
        _ => panic!("expected ClearingOrder"),
    }

    let position = decode_payload(
        POSITION_CLOSED_TOPIC0,
        &[word(30), word(25), word(1), word(6_280), word(125), word(5)],
    )
    .unwrap()
    .unwrap();
    match position {
        RawPayload::PositionClosed(position) => {
            assert_eq!(position.perp_id, 30);
            assert_eq!(position.account_id, 25);
            assert_eq!(position.position_type, 1);
            assert_eq!(position.price_pns, BigUint::from(6_280u64));
            assert_eq!(position.delta_pnl_cns, BigInt::from(125));
            assert_eq!(position.funding_cns, BigInt::from(5));
        }
        _ => panic!("expected PositionClosed"),
    }
}

#[test]
fn change_request_uses_existing_order_side() {
    let market = test_market();
    let mut runtime = test_runtime(market.clone());
    let placed = NormalizedOrder {
        order_id: 14,
        account_id: 25,
        order_type: OrderType::OpenLong,
        side: BookSide::Buy,
        price_raw: BigUint::from(6_280u64),
        lot_raw: BigUint::from(21_711u64),
        expiry_block: None,
        locked_balance_cns: None,
        amount_cns: None,
        balance_cns: None,
    };
    runtime.insert_order(
        &placed,
        &event(
            RawPayload::OrderPlaced(OrderPlaced {
                order_id: 14,
                lot_lns: BigUint::from(21_711u64),
                locked_balance_cns: BigUint::zero(),
                amount_cns: BigInt::zero(),
                balance_cns: BigUint::zero(),
            }),
            1,
        ),
    );

    let request = OrderRequest {
        perp_id: market.id,
        account_id: 25,
        order_desc_id: 1,
        order_id: 14,
        order_type: OrderType::Change,
        price_pns: BigUint::from(6_300u64),
        lot_lns: BigUint::from(20_000u64),
        expiry_block: None,
        post_only: true,
        fill_or_kill: false,
        immediate_or_cancel: false,
        max_matches: 0,
        leverage_hdths: 300,
        last_execution_block: None,
        amount_cns: BigInt::zero(),
        max_neg_pnl_collat_bps: 1_000,
        gas_left: 10,
    };
    let mut markets = HashMap::new();
    markets.insert(market.id, runtime);

    assert_eq!(
        order_change_book_attrs(&markets, &request, 14),
        Some((OrderType::OpenLong, BookSide::Buy))
    );
}

#[test]
fn unconfigured_market_request_claims_following_payload_events() {
    let market = test_market();
    let mut runtime = test_runtime(market.clone());
    let resting_order = NormalizedOrder {
        order_id: 10,
        account_id: 25,
        order_type: OrderType::OpenLong,
        side: BookSide::Buy,
        price_raw: BigUint::from(19_905u64),
        lot_raw: BigUint::from(1_502_707u64),
        expiry_block: None,
        locked_balance_cns: None,
        amount_cns: None,
        balance_cns: None,
    };
    runtime.insert_order(
        &resting_order,
        &event(
            RawPayload::OrderPlaced(OrderPlaced {
                order_id: 10,
                lot_lns: BigUint::from(1_502_707u64),
                locked_balance_cns: BigUint::zero(),
                amount_cns: BigInt::zero(),
                balance_cns: BigUint::zero(),
            }),
            1,
        ),
    );
    let mut app = test_app(runtime);

    let configured_change_request = OrderRequest {
        perp_id: market.id,
        account_id: 25,
        order_desc_id: 7_962,
        order_id: 10,
        order_type: OrderType::Change,
        price_pns: BigUint::from(19_905u64),
        lot_lns: BigUint::from(1_502_707u64),
        expiry_block: Some(83138826),
        post_only: true,
        fill_or_kill: false,
        immediate_or_cancel: false,
        max_matches: 0,
        leverage_hdths: 300,
        last_execution_block: None,
        amount_cns: BigInt::zero(),
        max_neg_pnl_collat_bps: 1_000,
        gas_left: 10,
    };
    app.apply_event(event(
        RawPayload::OrderRequest(configured_change_request),
        79,
    ))
    .unwrap();
    assert_eq!(
        app.order_context.as_ref().unwrap().request.perp_id,
        market.id
    );

    app.apply_event(event(
        RawPayload::OrderRequest(OrderRequest {
            perp_id: 40,
            account_id: 25,
            order_desc_id: 7_917,
            order_id: 10,
            order_type: OrderType::Change,
            price_pns: BigUint::from(629_251u64),
            lot_lns: BigUint::from(47_724u64),
            expiry_block: Some(83138826),
            post_only: true,
            fill_or_kill: false,
            immediate_or_cancel: false,
            max_matches: 0,
            leverage_hdths: 300,
            last_execution_block: None,
            amount_cns: BigInt::zero(),
            max_neg_pnl_collat_bps: 1_000,
            gas_left: 10,
        }),
        81,
    ))
    .unwrap();
    assert_eq!(app.order_context.as_ref().unwrap().request.perp_id, 40);

    app.apply_event(event(
        RawPayload::OrderChanged(OrderChanged {
            order_id: 10,
            price_pns: BigUint::from(629_251u64),
            lot_lns: BigUint::from(47_724u64),
            expiry_block: Some(83138826),
            locked_balance_cns: BigUint::zero(),
            balance_cns: BigUint::zero(),
        }),
        82,
    ))
    .unwrap();

    let order = &app.markets[&market.id].orders[&OrderKey::new(25, 10)];
    assert_eq!(order.price_raw, BigUint::from(19_905u64));
    assert_eq!(order.lot_raw, BigUint::from(1_502_707u64));

    assert_eq!(app.unconfigured_market_diagnostics.pending_total_count(), 1);
    let summary = app
        .unconfigured_market_diagnostics
        .flush()
        .expect("unconfigured market diagnostics should summarize skipped events");
    assert_eq!(summary.total_count, 1);
    assert_eq!(summary.keys.len(), 1);
    assert_eq!(summary.keys[0].key, 40);
    assert_eq!(summary.keys[0].count, 1);
}

#[test]
fn reducer_places_fills_and_cancels_order() {
    let market = test_market();
    let mut runtime = MarketRuntime {
        config: market.clone(),
        publisher: BestEffortNatsPublisher::disabled(),
        publisher_session_id: "test-session".to_string(),
        live_sequence_number: 0,
        orders: HashMap::new(),
        expired_orders: HashMap::new(),
        next_queue_sequence: 1,
        last_snapshot_minute_ns: None,
        last_position: None,
        event_writer: RotatingAvroWriter::new(
            DatasetKind::OrderEvent,
            Box::leak(Box::new(
                Schema::parse_str(include_str!("../../schemas/perpl_order_event.avsc")).unwrap(),
            )),
            Codec::Null,
            PathBuf::from("/tmp"),
            &market,
            [0; 20],
            None,
            None,
        ),
        snapshot_writer: RotatingAvroWriter::new(
            DatasetKind::OrderBookSnapshot,
            Box::leak(Box::new(
                Schema::parse_str(include_str!("../../schemas/perpl_snapshot.avsc")).unwrap(),
            )),
            Codec::Null,
            PathBuf::from("/tmp"),
            &market,
            [0; 20],
            None,
            None,
        ),
    };

    let request = OrderRequest {
        perp_id: 30,
        account_id: 25,
        order_desc_id: 1,
        order_id: 0,
        order_type: OrderType::OpenShort,
        price_pns: BigUint::from(6_280u64),
        lot_lns: BigUint::from(21_711u64),
        expiry_block: None,
        post_only: true,
        fill_or_kill: false,
        immediate_or_cancel: false,
        max_matches: 0,
        leverage_hdths: 300,
        last_execution_block: None,
        amount_cns: BigInt::zero(),
        max_neg_pnl_collat_bps: 1_000,
        gas_left: 10,
    };
    let placed = NormalizedOrder {
        order_id: 14,
        account_id: request.account_id,
        order_type: request.order_type,
        side: request.order_type.side().unwrap(),
        price_raw: request.price_pns.clone(),
        lot_raw: BigUint::from(21_711u64),
        expiry_block: None,
        locked_balance_cns: None,
        amount_cns: None,
        balance_cns: None,
    };
    runtime.insert_order(&placed, &event(RawPayload::OrderRequest(request), 1));
    assert_eq!(
        runtime.orders[&OrderKey::new(25, 14)].lot_raw,
        BigUint::from(21_711u64)
    );

    let other_account_same_order_id = NormalizedOrder {
        account_id: 26,
        lot_raw: BigUint::from(5u64),
        ..placed.clone()
    };
    runtime.insert_order(
        &other_account_same_order_id,
        &event(
            RawPayload::MakerOrderFilled(MakerOrderFilled {
                perp_id: 30,
                account_id: 26,
                order_id: 14,
                price_pns: BigUint::from(6_280u64),
                lot_lns: BigUint::from(5u64),
                fee_cns: BigUint::zero(),
                locked_balance_cns: BigUint::zero(),
                amount_cns: BigInt::zero(),
                balance_cns: BigUint::zero(),
            }),
            2,
        ),
    );
    assert_eq!(runtime.orders.len(), 2);

    let fill = NormalizedMakerFill {
        account_id: 25,
        order_id: 14,
        price_raw: BigUint::from(6_280u64),
        filled_lot_raw: BigUint::from(1_000u64),
        fee_cns: BigUint::zero(),
        locked_balance_cns: BigUint::zero(),
        amount_cns: BigInt::zero(),
        balance_cns: BigUint::zero(),
        remaining_lot_raw: None,
    };
    runtime.fill_maker_order(
        &fill,
        &event(
            RawPayload::MakerOrderFilled(MakerOrderFilled {
                perp_id: 30,
                account_id: 25,
                order_id: 14,
                price_pns: BigUint::from(6_280u64),
                lot_lns: BigUint::from(1_000u64),
                fee_cns: BigUint::zero(),
                locked_balance_cns: BigUint::zero(),
                amount_cns: BigInt::zero(),
                balance_cns: BigUint::zero(),
            }),
            2,
        ),
    );
    assert_eq!(
        runtime.orders[&OrderKey::new(25, 14)].lot_raw,
        BigUint::from(20_711u64)
    );
    assert_eq!(
        runtime.orders[&OrderKey::new(26, 14)].lot_raw,
        BigUint::from(5u64)
    );

    let forced_removal_fill = NormalizedMakerFill {
        remaining_lot_raw: Some(BigUint::zero()),
        ..fill
    };
    runtime.fill_maker_order(
        &forced_removal_fill,
        &event(
            RawPayload::MakerOrderFilled(MakerOrderFilled {
                perp_id: 30,
                account_id: 25,
                order_id: 14,
                price_pns: BigUint::from(6_280u64),
                lot_lns: BigUint::from(1u64),
                fee_cns: BigUint::zero(),
                locked_balance_cns: BigUint::zero(),
                amount_cns: BigInt::zero(),
                balance_cns: BigUint::zero(),
            }),
            3,
        ),
    );
    assert!(!runtime.orders.contains_key(&OrderKey::new(25, 14)));
    assert!(runtime.orders.contains_key(&OrderKey::new(26, 14)));
}

#[test]
fn runtime_prunes_orders_expired_before_block() {
    let market = test_market();
    let mut runtime = test_runtime(market);
    let event = event(
        RawPayload::OrderPlaced(OrderPlaced {
            order_id: 14,
            lot_lns: BigUint::from(100u64),
            locked_balance_cns: BigUint::zero(),
            amount_cns: BigInt::zero(),
            balance_cns: BigUint::zero(),
        }),
        1,
    );
    let expiring = NormalizedOrder {
        order_id: 14,
        account_id: 25,
        order_type: OrderType::OpenLong,
        side: BookSide::Buy,
        price_raw: BigUint::from(630_275u64),
        lot_raw: BigUint::from(100u64),
        expiry_block: Some(10),
        locked_balance_cns: None,
        amount_cns: None,
        balance_cns: None,
    };
    let live = NormalizedOrder {
        order_id: 15,
        price_raw: BigUint::from(18_800u64),
        expiry_block: Some(11),
        ..expiring.clone()
    };

    runtime.insert_order(&expiring, &event);
    runtime.insert_order(&live, &event);
    let updates = runtime
        .prune_expired_orders_before(10, Some(&synthetic_expiry_event(9, 1)))
        .unwrap();
    assert!(updates.is_empty());
    assert!(runtime.orders.contains_key(&OrderKey::new(25, 14)));
    assert!(runtime.orders.contains_key(&OrderKey::new(25, 15)));

    let updates = runtime
        .prune_expired_orders_before(11, Some(&synthetic_expiry_event(10, 1)))
        .unwrap();
    assert_eq!(updates.len(), 1);
    assert!(!runtime.orders.contains_key(&OrderKey::new(25, 14)));
    assert!(runtime.orders.contains_key(&OrderKey::new(25, 15)));
    assert!(matches!(
        &updates[0],
        LiveMarketDataUpdate::PerplOrderUpdate {
            source_event_type: PerplSourceEventType::OrderExpired,
            update,
        } if update.book_update.side == CoreSide::Buy
            && update.book_update.price == 6_302.75
            && update.order_id.as_str() == "25:14"
            && update.order_qty_after == 0.0
    ));
}

#[test]
fn live_maker_fill_trade_uses_taker_side() {
    let market = test_market();
    let mut runtime = test_runtime(market);
    let order_event = event(
        RawPayload::OrderPlaced(OrderPlaced {
            order_id: 14,
            lot_lns: BigUint::from(100u64),
            locked_balance_cns: BigUint::zero(),
            amount_cns: BigInt::zero(),
            balance_cns: BigUint::zero(),
        }),
        1,
    );
    let resting_bid = NormalizedOrder {
        order_id: 14,
        account_id: 25,
        order_type: OrderType::OpenLong,
        side: BookSide::Buy,
        price_raw: BigUint::from(6_280u64),
        lot_raw: BigUint::from(100u64),
        expiry_block: None,
        locked_balance_cns: None,
        amount_cns: None,
        balance_cns: None,
    };
    runtime.insert_order(&resting_bid, &order_event);
    let fill = NormalizedMakerFill {
        account_id: 25,
        order_id: 14,
        price_raw: BigUint::from(6_280u64),
        filled_lot_raw: BigUint::from(25u64),
        fee_cns: BigUint::zero(),
        locked_balance_cns: BigUint::zero(),
        amount_cns: BigInt::zero(),
        balance_cns: BigUint::zero(),
        remaining_lot_raw: Some(BigUint::from(75u64)),
    };

    let updates = runtime
        .live_order_updates(
            &event(
                RawPayload::MakerOrderFilled(MakerOrderFilled {
                    perp_id: 30,
                    account_id: 25,
                    order_id: 14,
                    price_pns: BigUint::from(6_280u64),
                    lot_lns: BigUint::from(25u64),
                    fee_cns: BigUint::zero(),
                    locked_balance_cns: BigUint::zero(),
                    amount_cns: BigInt::zero(),
                    balance_cns: BigUint::zero(),
                }),
                2,
            ),
            &NormalizedPayload::MakerOrderFilled(fill),
        )
        .unwrap();

    assert!(matches!(
        &updates[0],
        LiveMarketDataUpdate::PerplMakerOrderFilled { update }
            if update.taker_side == algo_mm_core::Side::Sell
    ));
}

#[test]
fn pending_context_forces_close_order_removal_after_position_closed() {
    let context = PendingOrderContext {
        request: OrderRequest {
            perp_id: 30,
            account_id: 25,
            order_desc_id: 1,
            order_id: 14,
            order_type: OrderType::CloseLong,
            price_pns: BigUint::from(6_280u64),
            lot_lns: BigUint::from(21_711u64),
            expiry_block: None,
            post_only: true,
            fill_or_kill: false,
            immediate_or_cancel: false,
            max_matches: 0,
            leverage_hdths: 300,
            last_execution_block: None,
            amount_cns: BigInt::zero(),
            max_neg_pnl_collat_bps: 1_000,
            gas_left: 10,
        },
        clearing_remaining_order: false,
        position_closed_at_log_index: Some(10),
    };

    assert!(context.maker_fill_forces_removal(11, OrderType::CloseLong));
    assert!(context.maker_fill_forces_removal(12, OrderType::CloseShort));
    assert!(!context.maker_fill_forces_removal(13, OrderType::CloseLong));
    assert!(!context.maker_fill_forces_removal(11, OrderType::OpenLong));
}

#[test]
fn scaled_decimal_uses_market_decimals() {
    let price = round_to_scale_6(&BigUint::from(6_280u64), &pow10_biguint(2));
    let size = round_to_scale_6(&BigUint::from(21_711u64), &pow10_biguint(3));
    assert_eq!(price.to_str_radix(10), "62800000");
    assert_eq!(size.to_str_radix(10), "21711000");
}

#[test]
fn order_event_filter_keeps_closing_order_context() {
    assert!(ORDER_EVENT_TOPIC0S.contains(&POSITION_CLOSED_TOPIC0));
    assert!(ORDER_EVENT_TOPIC0S.contains(&ORDER_BATCH_COMPLETED_TOPIC0));
}

mod regressions;

#[test]
fn default_markets_match_the_checked_in_config() {
    // The hardcoded fallback and the shipped JSON are two copies of the same
    // market list. They silently drifted once already, and a market missing
    // from either is dropped from capture with only a log line to show for it.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/perpl-market-data.json");
    let file: PerplMarketDataConfigFile =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let shipped: Vec<_> = file
        .markets
        .iter()
        .map(|m| (m.id, m.symbol.clone(), m.price_decimals, m.size_decimals))
        .collect();
    let fallback: Vec<_> = default_markets()
        .iter()
        .map(|m| (m.id, m.symbol.clone(), m.price_decimals, m.size_decimals))
        .collect();
    assert_eq!(shipped, fallback);
}
