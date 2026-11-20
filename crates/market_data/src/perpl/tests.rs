use super::*;
use crate::onchain::BlockOutput;
use algo_mm_core::Side as CoreSide;
use algo_mm_engine::{
    MarketDataUpdatePayload, PerplSourceEventType, SourceEventType, TradeOrderUpdate,
};

fn word(value: u64) -> Vec<u8> {
    let mut out = vec![0u8; 32];
    out[24..32].copy_from_slice(&value.to_be_bytes());
    out
}

/// A 32-byte ABI word from a decimal string, for values beyond `u64`.
fn wide_word(decimal: &str) -> Vec<u8> {
    let bytes = decimal.parse::<BigUint>().expect("decimal").to_bytes_be();
    let mut out = vec![0u8; 32];
    out[32 - bytes.len()..].copy_from_slice(&bytes);
    out
}

fn event(payload: RawPayload, log_index: u64) -> DecodedEvent {
    DecodedEvent {
        block_number: 1,
        transaction_index: 0,
        log_index,
        timestamp_ns: 1_000_000_000,
        transaction_hash: [7; 32],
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

/// One market's empty book, as the checkpoint would hold it.
fn test_book() -> PerplMarketState {
    PerplMarketState {
        market_id: test_market().id,
        next_queue_sequence: 1,
        ..Default::default()
    }
}

/// A venue and state over one market, pre-seeded with `book`. Persisting is
/// off, as the old App-based harness had it, so these tests see book and
/// context effects without writing rows.
fn test_driver(book: PerplMarketState) -> (PerplVenue, PerplState) {
    (
        test_venue((Some(i64::MAX), None)),
        PerplState {
            markets: vec![book],
        },
    )
}

/// Apply one decoded event, discarding the rows it would have produced.
fn apply(venue: &mut PerplVenue, state: &mut PerplState, event: DecodedEvent) {
    let mut output = BlockOutput::default();
    venue
        .apply_decoded(
            state,
            &event,
            &mut output,
            &crate::onchain::HeldMarkets::default(),
        )
        .unwrap();
}

fn test_state() -> PerplState {
    PerplState {
        markets: vec![test_book()],
    }
}

/// Drive the shared reducer the way the recorder does: map a normalized
/// payload to its book event and apply it, returning the feed updates.
impl PerplMarketState {
    fn payload_updates(
        &mut self,
        config: &MarketConfig,
        event: &DecodedEvent,
        payload: &NormalizedPayload,
    ) -> Result<Vec<algo_mm_engine::MarketDataUpdate>> {
        match BookEvent::from_payload(payload) {
            Some(book_event) => self.apply(config, book_event, &EventAt::from_event(event)),
            None => Ok(Vec::new()),
        }
    }

    fn insert_order(&mut self, order: &NormalizedOrder, event: &DecodedEvent) {
        let payload = NormalizedPayload::OrderPlaced(order.clone());
        self.payload_updates(&test_market(), event, &payload)
            .unwrap();
    }

    fn change_order(&mut self, order: &NormalizedOrder, event: &DecodedEvent) {
        let payload = NormalizedPayload::OrderChanged(order.clone());
        self.payload_updates(&test_market(), event, &payload)
            .unwrap();
    }

    fn fill_maker_order(&mut self, fill: &NormalizedMakerFill, event: &DecodedEvent) {
        let payload = NormalizedPayload::MakerOrderFilled(fill.clone());
        self.payload_updates(&test_market(), event, &payload)
            .unwrap();
    }

    fn prune_expired_orders_before(
        &mut self,
        config: &MarketConfig,
        block_number: u64,
        event: Option<&DecodedEvent>,
    ) -> Result<Vec<algo_mm_engine::MarketDataUpdate>> {
        let attrs = event.map(blockchain_attrs_from_event);
        let timestamp_ns = event.map_or(0, |event| event.timestamp_ns);
        self.prune_expired_before(config, block_number, timestamp_ns, attrs.as_ref())
    }
}

/// A venue over one market. `write` bounds which timestamps are persisted;
/// `None`s persist everything.
fn test_venue(write: (Option<i64>, Option<i64>)) -> PerplVenue {
    PerplVenue::new(
        [0; 20],
        vec![test_market()],
        write.0,
        write.1,
        Duration::from_secs(60),
    )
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

/// Block 107367756 log 176: an `orderDescId` of 458286222108640476672, 25x
/// wider than `u64`, halted Perpl recording from 2026-09-23. Every
/// `OrderRequest` field is the caller's own `OrderDesc` echoed before the
/// exchange validates it, so refusing to decode one lets anyone stop recording
/// with a single transaction. Clamp it the way the Perpl SDK does.
#[test]
fn an_over_wide_caller_chosen_order_desc_id_does_not_stop_recording() {
    let mut words = vec![
        word(30),
        word(25),
        wide_word("458286222108640476672"),
        word(7),
        word(3),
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
        .expect("a caller-chosen width must not fail the decode")
        .expect("OrderRequest is modelled");
    match payload {
        RawPayload::OrderRequest(request) => {
            assert_eq!(request.order_desc_id, u64::MAX, "saturated, not rejected");
            // The fields either side still decode normally.
            assert_eq!(request.perp_id, 30);
            assert_eq!(request.account_id, 25);
            assert_eq!(request.order_id, 7);
        }
        _ => panic!("expected OrderRequest"),
    }

    // Unbounded by the contract too, per the exchange ABI.
    words[12] =
        wide_word("115792089237316195423570985008687907853269984665640564039457584007913129639935");
    decode_payload(ORDER_REQUEST_TOPIC0, &words)
        .expect("a full-width leverage must not fail the decode")
        .expect("OrderRequest is modelled");
}

/// A book recovered from a snapshot that recorded no transaction hash still
/// has to be writable. `parse_hash32("")` refused, so the first snapshot
/// published after any such resume failed and took recording with it.
#[test]
fn a_recovered_book_without_a_transaction_hash_still_writes() {
    let mut market = PerplMarketState::default();
    market.last_position = Some(PersistedPosition {
        block_number: 1_234,
        log_index: 7,
        transaction_hash_hex: String::new(),
    });
    let config = test_market();
    market.market_id = config.id;

    let value = build_snapshot_avro(1_782_061_500_000_000_000, 1_234, &market, &config)
        .expect("a missing hash must not fail the snapshot");

    let Value::Record(fields) = value else {
        panic!("expected a record");
    };
    let hash = fields
        .iter()
        .find(|(name, _)| name == "lastTransactionHash")
        .map(|(_, value)| value);
    assert!(
        matches!(hash, Some(Value::Union(0, _))),
        "a missing hash is written as null, not refused: {hash:?}"
    );
}

/// The position a snapshot records has to survive the trip back through
/// recovery; `--explain-seed` and the next snapshot both read it.
#[test]
fn a_snapshot_position_round_trips_through_recovery() {
    let mut market = PerplMarketState::default();
    market.last_position = Some(PersistedPosition {
        block_number: 108_316_532,
        log_index: 110,
        transaction_hash_hex: format!("0x{}", "ab".repeat(32)),
    });
    let config = test_market();
    market.market_id = config.id;

    let row =
        build_snapshot_avro(1_782_061_500_000_000_000, 108_316_540, &market, &config).unwrap();
    let mut writer = apache_avro::Writer::new(snapshot_schema(), Vec::new());
    writer.append(row).unwrap();
    let path = std::env::temp_dir().join(format!(
        "perpl-snapshot-position-{}.avro",
        std::process::id()
    ));
    std::fs::write(&path, writer.into_inner().unwrap()).unwrap();
    let snapshots = crate::avro_decode::read_all::<recover::ArchivedSnapshot>(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let position = snapshots[0].position().unwrap();
    assert_eq!(position.block_number, 108_316_532);
    assert_eq!(position.log_index, 110);
    assert_eq!(
        position.transaction_hash_hex,
        format!("0x{}", "ab".repeat(32))
    );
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
    let mut runtime = test_book();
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
    let state = PerplState {
        markets: vec![runtime],
    };

    assert_eq!(
        state.order_change_book_attrs(&request, 14),
        Some((OrderType::OpenLong, BookSide::Buy))
    );
}

#[test]
fn unconfigured_market_request_claims_following_payload_events() {
    let market = test_market();
    let mut runtime = test_book();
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
    let (mut venue, mut state) = test_driver(runtime);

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
    apply(
        &mut venue,
        &mut state,
        event(RawPayload::OrderRequest(configured_change_request), 79),
    );
    assert_eq!(venue.order_context().unwrap().request.perp_id, market.id);

    apply(
        &mut venue,
        &mut state,
        event(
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
        ),
    );
    assert_eq!(venue.order_context().unwrap().request.perp_id, 40);

    apply(
        &mut venue,
        &mut state,
        event(
            RawPayload::OrderChanged(OrderChanged {
                order_id: 10,
                price_pns: BigUint::from(629_251u64),
                lot_lns: BigUint::from(47_724u64),
                expiry_block: Some(83138826),
                locked_balance_cns: BigUint::zero(),
                balance_cns: BigUint::zero(),
            }),
            82,
        ),
    );

    let order = &state.markets[0].orders[&OrderKey::new(25, 10)];
    assert_eq!(order.price_raw, BigUint::from(19_905u64));
    assert_eq!(order.lot_raw, BigUint::from(1_502_707u64));

    assert_eq!(
        venue
            .unconfigured_market_diagnostics()
            .pending_total_count(),
        1
    );
    let summary = venue
        .unconfigured_market_diagnostics()
        .flush()
        .expect("unconfigured market diagnostics should summarize skipped events");
    assert_eq!(summary.total_count, 1);
    assert_eq!(summary.keys.len(), 1);
    assert_eq!(summary.keys[0].key, 40);
    assert_eq!(summary.keys[0].count, 1);
}

#[test]
fn reducer_places_fills_and_cancels_order() {
    let mut runtime = test_book();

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
    let mut runtime = test_book();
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
        .prune_expired_orders_before(&test_market(), 10, Some(&synthetic_expiry_event(9, 1)))
        .unwrap();
    assert!(updates.is_empty());
    assert!(runtime.orders.contains_key(&OrderKey::new(25, 14)));
    assert!(runtime.orders.contains_key(&OrderKey::new(25, 15)));

    let updates = runtime
        .prune_expired_orders_before(&test_market(), 11, Some(&synthetic_expiry_event(10, 1)))
        .unwrap();
    assert_eq!(updates.len(), 1);
    assert!(!runtime.orders.contains_key(&OrderKey::new(25, 14)));
    assert!(runtime.orders.contains_key(&OrderKey::new(25, 15)));
    assert_eq!(
        updates[0].header.source_event_type,
        SourceEventType::Perpl(PerplSourceEventType::OrderExpired)
    );
    let update = updates[0].as_order_book_update().unwrap();
    assert_eq!(update.book_update.side, CoreSide::Buy);
    assert_eq!(update.book_update.price, 6_302.75);
    assert_eq!(update.order_id.as_str(), "25:14");
    assert_eq!(update.order_qty_after, 0.0);
}

#[test]
fn live_maker_fill_trade_uses_taker_side() {
    let mut runtime = test_book();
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
        .payload_updates(
            &test_market(),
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
        &updates[0].payload,
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Perpl(update))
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
    // from either is dropped from recording with only a log line to show for it.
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

#[test]
fn market_ids_come_from_the_market_list() {
    assert_eq!(market_id("PERPL.MONAUSDP"), Some(10));
    assert_eq!(market_id("PERPL.SOLAUSDPV1"), Some(30));
    assert_eq!(market_id("PERPL.SOLAUSDP"), Some(31));
    assert_eq!(market_id("PERPL.DOGEAUSDP"), None);
    assert_eq!(market_id("CRYSTAL.MONUSDC"), None);
}

/// A maker whose settlement fails is removed from the book by the contract
/// (mainnet block 72917308: account 561's bid, order 26). The live feed was
/// told, but the recorder's own book kept the order, so every later snapshot
/// carried it and replays seeded from them held a bid far through the ask.
#[test]
fn a_failed_maker_settlement_removes_the_order_from_the_book() {
    let mut book = test_book();
    let resting = NormalizedOrder {
        order_id: 26,
        account_id: 561,
        order_type: OrderType::OpenLong,
        side: BookSide::Buy,
        price_raw: BigUint::from(814_186u64),
        lot_raw: BigUint::from(1_180u64),
        expiry_block: None,
        locked_balance_cns: None,
        amount_cns: None,
        balance_cns: None,
    };
    book.insert_order(
        &resting,
        &event(
            RawPayload::OrderBatchCompleted(OrderBatchCompleted { gas_left: 0 }),
            1,
        ),
    );
    let (mut venue, mut state) = test_driver(book);

    apply(
        &mut venue,
        &mut state,
        event(
            RawPayload::MakerOrderSettlementFailed(MakerOrderSettlementFailed {
                perp_id: test_market().id,
                account_id: 561,
                order_id: 26,
                order_type: 0,
                price_pns: BigUint::from(814_186u64),
                lot_lns: BigUint::from(1_179u64),
                reason: 3,
            }),
            58,
        ),
    );

    assert!(state.markets[0].orders.is_empty());
}
