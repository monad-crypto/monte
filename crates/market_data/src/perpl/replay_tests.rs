use super::*;
use crate::onchain::BlockOutput;
use monte_core::Side;
use monte_engine::{PerplSourceEventType, SourceEventType};
use monte_feed::Feed;

const INSTRUMENT: &str = "PERPL.MONAUSDP";

fn mon() -> MarketConfig {
    MarketConfig {
        id: 10,
        symbol: "MONAUSDP".to_string(),
        price_decimals: 6,
        size_decimals: 0,
        definition: None,
    }
}

fn at(block: u64, timestamp_ns: i64) -> EventAt {
    let attrs = BlockchainAttrs::new(block, 0, 0);
    EventAt {
        timestamp_ns,
        block_number: block,
        log_index: 0,
        attrs: Some(attrs),
    }
}

fn order(account_id: u64, order_id: u64, side: BookSide, price: u64, lot: u64) -> BookOrder {
    BookOrder {
        account_id,
        order_id,
        order_type: match side {
            BookSide::Buy => OrderType::OpenLong,
            BookSide::Sell => OrderType::OpenShort,
        },
        side,
        price_raw: price.into(),
        lot_raw: lot.into(),
        expiry_block: None,
    }
}

fn replay(
    book: &mut PerplMarketState,
    at: EventAt,
    book_event: Option<BookEvent>,
) -> Vec<MarketDataUpdate> {
    let event = ReplayEvent {
        at,
        received_timestamp_ns: None,
        book_event,
    };
    apply_event(book, &mon(), event).unwrap()
}

fn cancel(account_id: u64, order_id: u64) -> Option<BookEvent> {
    Some(BookEvent::Remove {
        account_id,
        order_id,
        source: PerplSourceEventType::OrderCancelled,
    })
}

/// A market recorded before definitions were written replays in the units
/// its sidecar holds.
#[test]
fn a_sidecar_gives_a_market_recorded_before_headers_its_units() {
    let root = std::env::temp_dir().join(format!("perpl_sidecar_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    crate::replay::recorded_markets::write_legacy_market(
        &root.join("perpl/order_events/31"),
        "perpl",
        "PERPL.SOLAUSDP",
        serde_json::json!({"id": 31, "symbol": "SOLAUSDP", "price_decimals": 3, "size_decimals": 3}),
        serde_json::json!({"chain_id": 143, "instance_address": DEFAULT_INSTANCE_ADDRESS}),
    );
    let market = PerplHistoricalSource
        .market(&root, &InstrumentId::from("PERPL.SOLAUSDP"))
        .unwrap();
    assert_eq!(market.id, 31);
    assert_eq!(instrument_id(&market).as_str(), "PERPL.SOLAUSDP");
    assert_eq!((market.price_decimals, market.size_decimals), (3, 3));
    assert!(
        PerplHistoricalSource
            .market(&root, &InstrumentId::from("PERPL.BTCAUSDP"))
            .is_err()
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn order_events_emit_order_level_book_updates_with_attrs() {
    let mut book = PerplMarketState::default();
    let attrs = BlockchainAttrs::new(79532051, 12, 34).with_transaction_hash("0xabc");
    let at = EventAt {
        attrs: Some(attrs.clone()),
        ..at(79532051, 1)
    };
    let updates = replay(
        &mut book,
        at.clone(),
        Some(BookEvent::Place(order(25, 42, BookSide::Buy, 21_000, 100))),
    );
    let order_update = updates[0].as_order_book_update().unwrap();
    assert_eq!(order_update.order_id.to_string(), "25:42");
    assert_eq!(order_update.order_qty_after, 100.0);
    assert_eq!(
        updates[0]
            .as_book_update()
            .unwrap()
            .blockchain_attrs
            .as_ref(),
        Some(&attrs)
    );

    let updates = replay(&mut book, at, cancel(25, 42));
    let update = updates[0].as_book_update().unwrap();
    assert_eq!(
        updates[0].as_order_book_update().unwrap().order_qty_after,
        0.0
    );
    assert_eq!((update.qty_before, update.qty_after), (100.0, 0.0));
}

#[test]
fn snapshot_ignores_orders_expired_before_snapshot_block() {
    let mut seed = PerplMarketState::default();
    let expiring = |order_id, price, lot, expiry| BookOrder {
        expiry_block: expiry,
        ..order(25, order_id, BookSide::Buy, price, lot)
    };
    for book_order in [
        expiring(1, 630_275, 100, Some(10)),
        expiring(2, 18_800, 200, Some(11)),
        order(25, 3, BookSide::Sell, 18_900, 300),
    ] {
        seed.apply(&mon(), BookEvent::Place(book_order), &at(1, 1))
            .unwrap();
    }
    seed.last_position = Some(PersistedPosition {
        block_number: 11,
        log_index: 0,
        transaction_hash_hex: String::new(),
    });

    let mut book = PerplMarketState::default();
    let (snapshot, position) = seed_book(&mut book, seed, &mon(), 1).unwrap();
    let snapshot = snapshot.as_book_snapshot().unwrap();
    assert_eq!(position.map(|position| position.block_number), Some(11));
    assert_eq!(snapshot.bids.len(), 1);
    assert_eq!(snapshot.bids[0].price, 0.0188);
    assert_eq!(snapshot.asks.len(), 1);
    assert!(!book.orders.contains_key(&OrderKey::new(25, 1)));
    assert!(book.orders.contains_key(&OrderKey::new(25, 2)));
}

#[test]
fn snapshot_without_a_recorded_position_seeds_no_position() {
    // A market that had seen no event snapshots a null position, which the
    // recovery parser reads back as block 0. Reporting that as a real
    // position would require the archive to cover the ten seconds before the
    // snapshot, and would replay those events on top of the book it seeds.
    for last_position in [
        None,
        Some(PersistedPosition {
            block_number: 0,
            log_index: 0,
            transaction_hash_hex: String::new(),
        }),
    ] {
        let mut seed = PerplMarketState {
            last_position,
            ..PerplMarketState::default()
        };
        seed.apply(
            &mon(),
            BookEvent::Place(order(25, 1, BookSide::Buy, 18_800, 100)),
            &at(1, 1),
        )
        .unwrap();
        let mut book = PerplMarketState::default();
        let (snapshot, position) = seed_book(&mut book, seed, &mon(), 1).unwrap();
        assert_eq!(position, None);
        assert_eq!(snapshot.as_book_snapshot().unwrap().bids.len(), 1);
    }
}

#[test]
fn maker_fill_with_zero_remaining_removes_order() {
    let mut book = PerplMarketState::default();
    replay(
        &mut book,
        at(1, 1),
        Some(BookEvent::Place(order(25, 42, BookSide::Sell, 21_000, 100))),
    );
    let updates = replay(
        &mut book,
        at(2, 2),
        Some(BookEvent::MakerFill {
            account_id: 25,
            order_id: 42,
            price_raw: 21_000u64.into(),
            filled_lot_raw: 1u64.into(),
            remaining_lot_raw: Some(BigUint::zero()),
        }),
    );
    let update = updates[0].as_book_update().unwrap();
    assert_eq!(
        updates[0].as_order_book_update().unwrap().order_qty_after,
        0.0
    );
    assert_eq!((update.qty_before, update.qty_after), (100.0, 0.0));
    assert!(!book.orders.contains_key(&OrderKey::new(25, 42)));
}

#[test]
fn maker_fill_preserves_resting_order_price() {
    let mut book = PerplMarketState::default();
    replay(
        &mut book,
        at(1, 1),
        Some(BookEvent::Place(order(
            900,
            12,
            BookSide::Buy,
            21_098,
            97_998,
        ))),
    );
    let updates = replay(
        &mut book,
        at(2, 2),
        Some(BookEvent::MakerFill {
            account_id: 900,
            order_id: 12,
            price_raw: 21_000u64.into(),
            filled_lot_raw: 117u64.into(),
            remaining_lot_raw: Some(97_881u64.into()),
        }),
    );
    let update = updates[0].as_book_update().unwrap();
    assert_eq!((update.price, update.qty_after), (0.021098, 97_881.0));
    assert_eq!(book.orders[&OrderKey::new(900, 12)].price, 0.021098);
    let trade = updates[0].as_trade_update().unwrap();
    assert_eq!((trade.side, trade.price), (Side::Sell, 0.021));
}

#[test]
fn same_raw_order_id_from_different_accounts_does_not_collide() {
    let mut book = PerplMarketState::default();
    for (account_id, side, price) in [(927, BookSide::Buy, 21_437), (744, BookSide::Sell, 21_890)] {
        replay(
            &mut book,
            at(1, 1),
            Some(BookEvent::Place(order(account_id, 69, side, price, 6))),
        );
    }
    let updates = replay(&mut book, at(2, 2), cancel(927, 69));
    assert_eq!(
        updates[0]
            .as_order_book_update()
            .unwrap()
            .order_id
            .to_string(),
        "927:69"
    );
    assert!(!book.orders.contains_key(&OrderKey::new(927, 69)));
    assert!(book.orders.contains_key(&OrderKey::new(744, 69)));
}

fn decimal(value: u64) -> UnscaledDecimal {
    UnscaledDecimal::from(BigInt::from(value))
}

#[test]
fn rows_read_remaining_lots_skip_remaining_locks_and_remove_failed_settlements() {
    let fill = book_event_from_row(
        &ArchivedPayload::MakerOrderFilled(ArchivedMakerFill {
            account_id: 25,
            order_id: 42,
            price_raw: decimal(21_000),
            filled_lot_raw: decimal(1),
            remaining_lot_raw: Some(decimal(12_345)),
        }),
        &None,
    )
    .unwrap();
    assert!(matches!(
        fill,
        Some(BookEvent::MakerFill { remaining_lot_raw: Some(remaining), .. })
            if remaining == BigUint::from(12_345u64)
    ));

    let remaining_lock = book_event_from_row(
        &ArchivedPayload::ClearingOrder(ArchivedClearing {
            reason: "RemainingLockBeyondBalance".to_string(),
            account_id: 25,
            order_id: 42,
        }),
        &None,
    )
    .unwrap();
    assert!(remaining_lock.is_none());

    let failed = book_event_from_row(
        &ArchivedPayload::MakerOrderSettlementFailed(ArchivedOrderId {
            account_id: 25,
            order_id: 42,
        }),
        &None,
    )
    .unwrap();
    assert!(matches!(
        failed,
        Some(BookEvent::Remove {
            account_id: 25,
            order_id: 42,
            source: PerplSourceEventType::MakerOrderSettlementFailed,
        })
    ));
}

fn apply_to_feed(feed: &mut Feed, updates: Vec<MarketDataUpdate>) {
    for update in updates {
        if let Some(snapshot) = update.as_book_snapshot() {
            *feed = Feed::from_levels(INSTRUMENT, snapshot.bids.clone(), snapshot.asks.clone());
        } else if let Some(update) = update.as_order_book_update() {
            feed.apply_order_book_update(update);
        }
    }
}

#[test]
fn expiry_removes_downstream_order_even_on_unrelated_event() {
    let mut book = PerplMarketState::default();
    let mut feed = Feed::new(INSTRUMENT);
    let expiring = BookOrder {
        expiry_block: Some(10),
        ..order(7, 1, BookSide::Buy, 100_000_000, 10)
    };
    let updates = replay(&mut book, at(9, 9), Some(BookEvent::Place(expiring)));
    apply_to_feed(&mut feed, updates);
    let updates = replay(
        &mut book,
        at(11, 11),
        Some(BookEvent::Place(order(7, 2, BookSide::Buy, 99_000_000, 10))),
    );
    apply_to_feed(&mut feed, updates);
    assert_eq!(feed.buy_book().best().unwrap().price, 99.0);
    let updates = replay(&mut book, at(12, 12), cancel(7, 1));
    apply_to_feed(&mut feed, updates);
    assert_eq!(feed.buy_book().best().unwrap().price, 99.0);
}

#[test]
fn snapshot_and_deltas_keep_venue_queue_order() {
    let mut seed = PerplMarketState::default();
    seed.apply(
        &mon(),
        BookEvent::Place(order(7, 50, BookSide::Buy, 100_000_000, 10)),
        &at(1, 1),
    )
    .unwrap();
    seed.apply(
        &mon(),
        BookEvent::Place(order(7, 2, BookSide::Buy, 100_000_000, 10)),
        &at(1, 1),
    )
    .unwrap();
    let mut book = PerplMarketState::default();
    let mut feed = Feed::new(INSTRUMENT);
    let (snapshot, _) = seed_book(&mut book, seed, &mon(), 1).unwrap();
    apply_to_feed(&mut feed, vec![snapshot]);
    let ids = |feed: &Feed| {
        feed.buy_book()
            .best()
            .unwrap()
            .orders()
            .iter()
            .map(|order| order.order_id.as_ref().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&feed), vec!["7:50", "7:2"]);
    // Growing an order sends it to the back of its level; shrinking keeps
    // its place.
    let updates = replay(
        &mut book,
        at(2, 2),
        Some(BookEvent::Change(order(
            7,
            50,
            BookSide::Buy,
            100_000_000,
            20,
        ))),
    );
    apply_to_feed(&mut feed, updates);
    assert_eq!(ids(&feed), vec!["7:2", "7:50"]);
    let updates = replay(
        &mut book,
        at(3, 3),
        Some(BookEvent::Change(order(
            7,
            50,
            BookSide::Buy,
            100_000_000,
            5,
        ))),
    );
    apply_to_feed(&mut feed, updates);
    assert_eq!(ids(&feed), vec!["7:2", "7:50"]);
}

#[test]
fn legacy_placement_recovers_expiry_from_request() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../tests/fixtures/perpl_position_closed/market_data/perpl/order_events/10/2026/07/15/1784073600000000000_1784073661000000000.avro",
    );
    let mut events = Vec::new();
    read_order_event_rows(
        Segments::transient().rows(&path).unwrap(),
        0,
        i64::MAX,
        &mut events,
        &mut None,
    )
    .unwrap();
    let expiry = events.iter().find_map(|event| match &event.book_event {
        Some(BookEvent::Place(order)) if order.account_id == 777 && order.order_id == 37 => {
            Some(order.expiry_block)
        }
        _ => None,
    });
    assert_eq!(expiry, Some(Some(87803866)));
}

#[test]
fn expiry_reports_the_same_source_event_type_with_and_without_recorded_records() {
    // Files written before OrderExpired records existed lose their depth through
    // the synthetic prune; newer files carry an explicit record. Both are the
    // same economic event and must not be labelled differently.
    let source_event_types = |book_event: Option<BookEvent>| {
        let mut book = PerplMarketState::default();
        let expiring = BookOrder {
            expiry_block: Some(10),
            ..order(7, 1, BookSide::Buy, 100_000_000, 10)
        };
        replay(&mut book, at(9, 9), Some(BookEvent::Place(expiring)));
        // Block 11 is the first block that can no longer show the order.
        replay(&mut book, at(11, 11), book_event)
            .into_iter()
            .map(|update| update.header.source_event_type.clone())
            .collect::<Vec<_>>()
    };
    let expected = vec![SourceEventType::Perpl(PerplSourceEventType::OrderExpired)];
    assert_eq!(
        source_event_types(Some(BookEvent::Remove {
            account_id: 7,
            order_id: 1,
            source: PerplSourceEventType::OrderExpired,
        })),
        expected
    );
    assert_eq!(source_event_types(None), expected);
}

fn decoded(block: u64, log_index: u64, payload: RawPayload) -> DecodedEvent {
    DecodedEvent {
        block_number: block,
        transaction_index: 0,
        log_index,
        timestamp_ns: block as i64 * 1_000_000_000,
        transaction_hash: [block as u8; 32],
        payload,
    }
}

/// The recorder and replay must be one reducer: driving the same chain
/// events through the recorder, and its archived rows through replay, gives
/// the same feed updates.
#[test]
fn replaying_archived_rows_reproduces_the_recorders_live_updates() {
    let mut venue = PerplVenue::new(
        [0; 20],
        vec![mon()],
        None,
        None,
        std::time::Duration::from_secs(60),
    );
    let mut state = PerplState {
        markets: vec![PerplMarketState {
            market_id: 10,
            ..Default::default()
        }],
    };
    let request = |order_id, order_type, price: u64, lot: u64| {
        RawPayload::OrderRequest(OrderRequest {
            perp_id: 10,
            account_id: 25,
            order_desc_id: order_id,
            order_id,
            order_type,
            price_pns: price.into(),
            lot_lns: lot.into(),
            expiry_block: None,
            post_only: true,
            fill_or_kill: false,
            immediate_or_cancel: false,
            max_matches: 0,
            leverage_hdths: 100,
            last_execution_block: None,
            amount_cns: BigInt::zero(),
            max_neg_pnl_collat_bps: 300,
            gas_left: 0,
        })
    };
    let placed = |order_id, lot: u64| {
        RawPayload::OrderPlaced(OrderPlaced {
            order_id,
            lot_lns: lot.into(),
            locked_balance_cns: BigUint::zero(),
            amount_cns: BigInt::zero(),
            balance_cns: BigUint::zero(),
        })
    };
    let done = || RawPayload::OrderBatchCompleted(OrderBatchCompleted { gas_left: 0 });
    let events = vec![
        decoded(1, 0, request(1, OrderType::OpenLong, 21_000, 100)),
        decoded(1, 1, placed(1, 100)),
        decoded(1, 2, done()),
        decoded(2, 0, request(2, OrderType::OpenLong, 21_000, 50)),
        decoded(2, 1, placed(2, 50)),
        decoded(2, 2, done()),
        decoded(3, 0, request(3, OrderType::OpenShort, 20_000, 40)),
        decoded(
            3,
            1,
            RawPayload::MakerOrderFilled(MakerOrderFilled {
                perp_id: 10,
                account_id: 25,
                order_id: 1,
                price_pns: 21_000u64.into(),
                lot_lns: 30u64.into(),
                fee_cns: BigUint::zero(),
                locked_balance_cns: BigUint::zero(),
                amount_cns: BigInt::zero(),
                balance_cns: BigUint::zero(),
            }),
        ),
        decoded(
            3,
            2,
            RawPayload::MakerOrderSettlementFailed(MakerOrderSettlementFailed {
                perp_id: 10,
                account_id: 25,
                order_id: 2,
                order_type: 0,
                price_pns: 21_000u64.into(),
                lot_lns: 50u64.into(),
                reason: 3,
            }),
        ),
        decoded(3, 3, done()),
        decoded(4, 0, request(1, OrderType::Cancel, 0, 0)),
        decoded(
            4,
            1,
            RawPayload::OrderCancelled(OrderCancelled {
                locked_balance_cns: BigUint::zero(),
                amount_cns: BigInt::zero(),
                balance_cns: BigUint::zero(),
            }),
        ),
        decoded(4, 2, done()),
    ];
    let mut output = BlockOutput::default();
    for event in &events {
        venue
            .apply_decoded(
                &mut state,
                event,
                &mut output,
                &crate::onchain::HeldMarkets::default(),
            )
            .unwrap();
    }
    let live: Vec<MarketDataUpdate> = output.live.into_iter().map(|(_, update)| update).collect();
    assert!(state.markets[0].orders.is_empty());

    // Archive the rows as the recorder does, and read them back as replay does.
    let dir = std::env::temp_dir().join(format!("perpl-replay-rows-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("order_events.avro");
    let mut writer = apache_avro::Writer::new(order_event_schema(), Vec::new());
    for (_, row) in &output.rows {
        writer.append(row.clone()).unwrap();
    }
    std::fs::write(&path, writer.into_inner().unwrap()).unwrap();
    let mut events = Vec::new();
    read_order_event_rows(
        Segments::transient().rows(&path).unwrap(),
        0,
        i64::MAX,
        &mut events,
        &mut None,
    )
    .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    assert_eq!(events.len(), output.rows.len());

    let mut book = PerplMarketState::default();
    let mut replayed = Vec::new();
    for event in events {
        replayed.extend(replay(&mut book, event.at, event.book_event));
    }
    assert_eq!(replayed, live);
    let removals: Vec<_> = live
        .iter()
        .map(|update| update.header.source_event_type.clone())
        .collect();
    assert_eq!(
        removals,
        [
            PerplSourceEventType::OrderPlaced,
            PerplSourceEventType::OrderPlaced,
            PerplSourceEventType::MakerOrderFilled,
            PerplSourceEventType::MakerOrderSettlementFailed,
            PerplSourceEventType::OrderCancelled,
        ]
        .map(SourceEventType::Perpl)
    );
}

/// A new bid proves an ask resting below it stale, whose cancel must have
/// been missed. The book drops it without publishing anything, so neither its
/// snapshots nor replay keep what every consumer's feed removed, and remembers
/// it like an expired order so a later change naming it still finds its side.
#[test]
fn a_new_bid_drops_the_stale_asks_it_crosses() {
    let mut book = PerplMarketState::default();
    book.apply(
        &mon(),
        BookEvent::Place(order(25, 1, BookSide::Sell, 20_900, 100)),
        &at(1, 1),
    )
    .unwrap();
    book.apply(
        &mon(),
        BookEvent::Place(order(25, 2, BookSide::Sell, 21_100, 100)),
        &at(1, 1),
    )
    .unwrap();

    let updates = book
        .apply(
            &mon(),
            BookEvent::Place(order(26, 3, BookSide::Buy, 21_000, 50)),
            &at(2, 2),
        )
        .unwrap();

    assert_eq!(updates.len(), 1, "only the new bid is published");
    let mut resting: Vec<_> = book.orders.keys().copied().collect();
    resting.sort_by_key(|key| (key.account_id, key.order_id));
    assert_eq!(resting, [OrderKey::new(25, 2), OrderKey::new(26, 3)]);
    assert!(book.expired_orders.contains_key(&OrderKey::new(25, 1)));
}

/// Caller-chosen `OrderRequest` fields can be `>= 2^63` (clamped to `u64::MAX`
/// on decode). Avro `long` is signed, so writing them with `as i64` produced
/// negative values that broke `Option<u64>` readers in replay and recovery.
#[test]
fn u64_fields_at_or_above_i64_max_round_trip_through_replay_and_recovery() {
    let config = mon();
    let mut venue = PerplVenue::new(
        [0; 20],
        vec![config.clone()],
        None,
        None,
        std::time::Duration::from_secs(60),
    );
    let mut state = PerplState {
        markets: vec![PerplMarketState {
            market_id: config.id,
            ..Default::default()
        }],
    };
    let events = vec![
        decoded(
            1,
            0,
            RawPayload::OrderRequest(OrderRequest {
                perp_id: config.id,
                account_id: 25,
                order_desc_id: u64::MAX,
                order_id: u64::MAX,
                order_type: OrderType::OpenLong,
                price_pns: 21_000u64.into(),
                lot_lns: 100u64.into(),
                expiry_block: Some(u64::MAX),
                post_only: true,
                fill_or_kill: false,
                immediate_or_cancel: false,
                max_matches: u64::MAX,
                leverage_hdths: 1u64 << 63,
                last_execution_block: Some(u64::MAX),
                amount_cns: BigInt::zero(),
                max_neg_pnl_collat_bps: u64::MAX,
                gas_left: u64::MAX,
            }),
        ),
        decoded(
            1,
            1,
            RawPayload::OrderPlaced(OrderPlaced {
                order_id: 1,
                lot_lns: 100u64.into(),
                locked_balance_cns: BigUint::zero(),
                amount_cns: BigInt::zero(),
                balance_cns: BigUint::zero(),
            }),
        ),
        decoded(
            1,
            2,
            RawPayload::OrderBatchCompleted(OrderBatchCompleted { gas_left: 0 }),
        ),
    ];

    let mut output = BlockOutput::default();
    for event in &events {
        venue
            .apply_decoded(
                &mut state,
                event,
                &mut output,
                &crate::onchain::HeldMarkets::default(),
            )
            .unwrap();
    }
    assert_eq!(
        state.markets[0]
            .orders
            .get(&OrderKey::new(25, 1))
            .and_then(|order| order.expiry_block),
        Some(u64::MAX)
    );

    // Every caller-clamped long in the OrderRequest Avro payload must be
    // clamped to i64::MAX rather than wrapping negative.
    let Value::Record(top_fields) = &output.rows[0].1 else {
        panic!("expected order event record");
    };
    let Value::Union(0, req_val) = &top_fields
        .iter()
        .find(|(name, _)| name == "payload")
        .unwrap()
        .1
    else {
        panic!("expected OrderRequest union branch");
    };
    let Value::Record(req_fields) = req_val.as_ref() else {
        panic!("expected OrderRequest record");
    };
    for field_name in [
        "orderDescId",
        "orderId",
        "maxMatches",
        "leverageHdths",
        "maxNegPnlCollatBPS",
        "gasLeft",
    ] {
        let value = &req_fields
            .iter()
            .find(|(name, _)| name == field_name)
            .unwrap()
            .1;
        assert_eq!(
            *value,
            Value::Long(i64::MAX),
            "{field_name} must clamp to i64::MAX"
        );
    }
    for field_name in ["expiryBlock", "lastExecutionBlock"] {
        let value = &req_fields
            .iter()
            .find(|(name, _)| name == field_name)
            .unwrap()
            .1;
        assert!(
            matches!(value, Value::Union(1, inner) if **inner == Value::Long(i64::MAX)),
            "{field_name} must clamp to Some(i64::MAX), got {value:?}"
        );
    }

    let root = std::env::temp_dir().join(format!(
        "perpl-clamped-u64-roundtrip-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);

    // Round-trip through replay's order_events reader (ArchivedOrderRequest / ArchivedOrder).
    let events_path = root.join("order_events.avro");
    std::fs::create_dir_all(&root).unwrap();
    let mut writer = apache_avro::Writer::new(order_event_schema(), Vec::new());
    for (_, row) in &output.rows {
        writer.append(row.clone()).unwrap();
    }
    std::fs::write(&events_path, writer.into_inner().unwrap()).unwrap();
    let mut replayed_events = Vec::new();
    read_order_event_rows(
        Segments::transient().rows(&events_path).unwrap(),
        0,
        i64::MAX,
        &mut replayed_events,
        &mut None,
    )
    .unwrap();
    assert_eq!(replayed_events.len(), output.rows.len());
    let placed_expiry = replayed_events
        .iter()
        .find_map(|event| match &event.book_event {
            Some(BookEvent::Place(order)) => Some(order.expiry_block),
            _ => None,
        });
    assert_eq!(placed_expiry, Some(Some(i64::MAX as u64)));

    // Round-trip through recovery's orderbook_snapshots reader (recover::ArchivedOrder).
    let snap_dir = root
        .join("perpl/orderbook_snapshots")
        .join(config.id.to_string())
        .join("2026")
        .join("01")
        .join("01");
    std::fs::create_dir_all(&snap_dir).unwrap();
    let snap_path = snap_dir.join("1000000000.avro");
    let snap_row = build_snapshot_avro(1_000_000_000, 1, &state.markets[0], &config).unwrap();
    let mut snap_writer = apache_avro::Writer::new(snapshot_schema(), Vec::new());
    snap_writer.append(snap_row).unwrap();
    std::fs::write(&snap_path, snap_writer.into_inner().unwrap()).unwrap();

    let (recovered_book, snapshot_block, _) = recover::newest_snapshot(&root, &config, i64::MAX)
        .unwrap()
        .expect("snapshot recovered");
    assert_eq!(snapshot_block, Some(1));
    assert_eq!(
        recovered_book
            .orders
            .get(&OrderKey::new(25, 1))
            .and_then(|order| order.expiry_block),
        Some(i64::MAX as u64)
    );

    let _ = std::fs::remove_dir_all(&root);
}

