use super::*;
use algo_mm_engine::{
    AddOrderUpdate, CancelOrderUpdate, MarketDataUpdatePayload, OrderUpdate, PublicTradeUpdate,
    SourceEventType, TradeOrderUpdate,
};
use algo_mm_venues::kuru2::packed::Outcome;

/// 1 MON in raw size units.
const MON: u128 = 10_000_000_000;

fn market() -> Kuru2Market {
    Kuru2Market {
        symbol: "MONUSDC".to_owned(),
        address: "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D".to_owned(),
        base_decimals: 18,
        quote_decimals: 6,
        price_precision: 100_000_000,
        size_precision: MON.to_string(),
        tick_size: 100,
        passive_spread_ticks: 100,
    }
}

fn ctx(log_index: u64) -> LogContext {
    LogContext {
        timestamp_ns: 1_000,
        block_number: 7,
        transaction_index: 0,
        log_index,
        transaction_hash: "0xaa".to_owned(),
        account_id: Some(9),
        executor: Some("0xbb".to_owned()),
        client_order_id: Some("0x00".to_owned()),
    }
}

fn book_record(
    kind: BookRecordKind,
    is_buy: bool,
    price: u32,
    size: u128,
    order_id: u64,
) -> DecodedRecord {
    DecodedRecord {
        ctx: ctx(0),
        record_index: 0,
        event: Kuru2Event::Book(BookRecord {
            user_id: 4,
            slot_idx: 3,
            is_buy,
            kind,
            outcome: Outcome::None,
            price,
            size,
            order_id,
            operation_index: 0,
            min_size_after_block: 0,
            maker_fee_pps: 1_000,
        }),
    }
}

fn trade(
    maker_is_buy: bool,
    price: u32,
    fill: u128,
    updated: u128,
    order_id: u64,
) -> DecodedRecord {
    DecodedRecord {
        ctx: ctx(1),
        record_index: 0,
        event: Kuru2Event::Trade(
            TradeRecord {
                user_id: 4,
                slot_idx: 3,
                maker_is_buy,
                passive: false,
                match_end: true,
                outcome: Outcome::Filled,
                price,
                fill_size: fill,
                order_id,
                operation_index: 0,
                updated_size: updated,
                maker_fee_pps: 1_000,
                replacement_slot: 0xff,
                trade_id: 55,
            },
            TradeFees {
                effective_taker_fee_pps: 2_000,
                builder: "0x00".to_owned(),
                builder_fee_pps: 0,
            },
        ),
    }
}

fn order_update(update: &MarketDataUpdate) -> &OrderBookUpdate {
    update.as_order_book_update().expect("an order update")
}

#[test]
fn a_live_record_rests_an_order_and_a_delete_removes_it() {
    let mut book = Kuru2Book::new(market());
    let placed = book.apply(&book_record_live());
    assert_eq!(placed.len(), 1);
    assert!(matches!(
        placed[0].payload,
        MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(_)))
    ));
    let update = order_update(&placed[0]);
    assert_eq!(update.order_id.as_str(), "11");
    assert_eq!(update.book_update.price, 0.0206);
    assert_eq!(
        (update.book_update.qty_before, update.book_update.qty_after),
        (0.0, 2.0)
    );

    let removed = book.apply(&book_record(
        BookRecordKind::Delete,
        true,
        2_060_000,
        2 * MON,
        11,
    ));
    assert!(matches!(
        removed[0].payload,
        MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::BookUpdate(_)))
    ));
    assert_eq!(
        removed[0].header.source_event_type,
        SourceEventType::Kuru2(Kuru2SourceEventType::OrderRemoved)
    );
    let update = order_update(&removed[0]);
    assert_eq!(
        (update.book_update.qty_before, update.book_update.qty_after),
        (2.0, 0.0)
    );
    assert_eq!(book.top_levels(5), (Vec::new(), Vec::new()));
}

fn book_record_live() -> DecodedRecord {
    book_record(BookRecordKind::Live, true, 2_060_000, 2 * MON, 11)
}

#[test]
fn a_partial_fill_leaves_the_remainder_and_prints_the_trade() {
    let mut book = Kuru2Book::new(market());
    book.apply(&book_record(
        BookRecordKind::Live,
        false,
        2_070_000,
        3 * MON,
        12,
    ));
    let updates = book.apply(&trade(false, 2_070_000, MON, 2 * MON, 12));
    let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(fill)) = &updates[0].payload
    else {
        panic!("expected a KURU2 trade-order update");
    };
    assert_eq!(fill.maker_side, Side::Sell);
    assert_eq!(fill.taker_side, Side::Buy);
    assert_eq!(fill.trade_update.side, Side::Buy);
    assert_eq!((fill.filled_size, fill.remaining_size), (1.0, 2.0));
    assert_eq!(fill.order_book_update.order_qty_after, 2.0);
    assert_eq!(fill.order_book_update.book_update.qty_after, 2.0);
    // 1 MON at 0.0207 is 20_700 quote atoms; 1 bps of that floors to 2.
    assert_eq!(fill.notional, 0.0207);
    assert_eq!(fill.maker_fee_quote, 0.000002);
    assert_eq!((fill.trade_id, fill.taker_account_id), (55, 9));
    assert_eq!(book.top_levels(1).1, vec![(2_070_000, 2 * MON)]);
}

#[test]
fn a_zero_remainder_removes_the_whole_order_including_dust() {
    let mut book = Kuru2Book::new(market());
    book.apply(&book_record(
        BookRecordKind::Live,
        true,
        2_060_000,
        3 * MON,
        13,
    ));
    // The fill covers less than the order; the rest was dust.
    book.apply(&trade(true, 2_060_000, 2 * MON, 0, 13));
    assert_eq!(book.top_levels(5), (Vec::new(), Vec::new()));
}

#[test]
fn records_for_unknown_orders_leave_the_book_alone() {
    let mut book = Kuru2Book::new(market());
    assert!(
        book.apply(&book_record(BookRecordKind::Delete, true, 1, 1, 99))
            .is_empty()
    );
    let updates = book.apply(&trade(true, 2_060_000, MON, 0, 99));
    assert!(matches!(
        updates[0].payload,
        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(_))
    ));
}

#[test]
fn a_sentinel_changes_nothing() {
    let mut book = Kuru2Book::new(market());
    let mut sentinel = book_record_live();
    if let Kuru2Event::Book(record) = &mut sentinel.event {
        record.kind = BookRecordKind::Sentinel;
    }
    assert!(book.apply(&sentinel).is_empty());
    assert_eq!(book.top_levels(5), (Vec::new(), Vec::new()));
}

#[test]
fn a_passive_band_adds_depth_beside_resting_orders_and_its_fills_are_tape_only() {
    let mut book = Kuru2Book::new(market());
    book.apply(&book_record(BookRecordKind::Live, true, 2_000_000, MON, 14));
    let band = |quote_at_low: u128, base_at_high: u128| DecodedRecord {
        ctx: ctx(2),
        record_index: 0,
        event: Kuru2Event::PassiveBand(PassiveBand {
            low_price: 2_000_000,
            base_at_high,
            quote_at_low,
            total_shares: 1,
        }),
    };
    // 10 USDC buys 500 MON at 0.02; 250 MON offered one spread above.
    let updates = book.apply(&band(10_000_000, 250 * MON));
    assert_eq!(updates.len(), 2);
    let bid = order_update(&updates[0]);
    assert_eq!(bid.order_id.as_str(), "passive-bid-2000000");
    assert_eq!(
        (bid.book_update.qty_before, bid.book_update.qty_after),
        (1.0, 501.0)
    );
    let ask = order_update(&updates[1]);
    assert_eq!(ask.order_id.as_str(), "passive-ask-2000000");
    assert_eq!(ask.book_update.price, 0.0201);
    assert_eq!(
        book.top_levels(1),
        (vec![(2_000_000, 501 * MON)], vec![(2_010_000, 250 * MON)])
    );

    // A passive fill prints a trade but the band update carries the depth.
    let mut fill = trade(false, 2_010_000, 50 * MON, 200 * MON, 2_000_000);
    if let Kuru2Event::Trade(record, _) = &mut fill.event {
        record.passive = true;
    }
    let printed = book.apply(&fill);
    assert!(matches!(
        printed[0].payload,
        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(_))
    ));
    assert_eq!(book.top_levels(1).1, vec![(2_010_000, 250 * MON)]);

    // An emptied band removes both sides.
    let emptied = book.apply(&DecodedRecord {
        event: Kuru2Event::PassiveBand(PassiveBand {
            low_price: 2_000_000,
            base_at_high: 0,
            quote_at_low: 0,
            total_shares: 0,
        }),
        ..band(0, 0)
    });
    assert!(emptied.iter().all(|update| matches!(
        update.payload,
        MarketDataUpdatePayload::Order(OrderUpdate::Cancel(_))
    )));
    assert_eq!(book.top_levels(1), (vec![(2_000_000, MON)], Vec::new()));
}

#[test]
fn a_snapshot_round_trips_orders_in_queue_order_and_bands() {
    let mut book = Kuru2Book::new(market());
    book.apply(&book_record(
        BookRecordKind::Live,
        true,
        2_060_000,
        2 * MON,
        21,
    ));
    book.apply(&book_record(BookRecordKind::Live, true, 2_060_000, MON, 20));
    book.apply(&book_record(
        BookRecordKind::Live,
        false,
        2_070_000,
        MON,
        22,
    ));
    book.apply(&DecodedRecord {
        ctx: ctx(3),
        record_index: 0,
        event: Kuru2Event::PassiveBand(PassiveBand {
            low_price: 1_900_000,
            base_at_high: 0,
            quote_at_low: 10_000_000,
            total_shares: 3,
        }),
    });
    let stored = book.stored_snapshot(5, 7, "0xcc");
    let order_ids: Vec<&str> = stored.orders.iter().map(|o| o.order_id.as_str()).collect();
    assert_eq!(order_ids, ["21", "20", "22"], "FIFO within a level");
    let restored = Kuru2Book::from_snapshot(market(), &stored).unwrap();
    assert_eq!(restored.stored_snapshot(5, 7, "0xcc"), stored);
    assert_eq!(restored.top_levels(5), book.top_levels(5));

    let live = restored.book_snapshot(5);
    let bid_ids: Vec<Vec<String>> = live
        .bids
        .iter()
        .map(|level| {
            level
                .orders
                .iter()
                .map(|order| order.order_id.as_ref().unwrap().to_string())
                .collect()
        })
        .collect();
    assert_eq!(
        bid_ids,
        vec![
            vec!["21".to_owned(), "20".to_owned()],
            vec!["passive-bid-1900000".to_owned()]
        ]
    );
}

/// A bid left resting after its cancel was missed is proved stale by a new
/// ask below it. The book drops it, publishing nothing for the removal, so
/// the archive snapshot does not restore what every consumer's feed removed.
#[test]
fn a_resting_order_drops_the_stale_orders_it_crosses_from_the_snapshot() {
    let mut book = Kuru2Book::new(market());
    book.apply(&book_record(BookRecordKind::Live, true, 2_080_000, MON, 30));
    book.apply(&book_record(BookRecordKind::Live, true, 2_050_000, MON, 31));

    let placed = book.apply(&book_record(
        BookRecordKind::Live,
        false,
        2_070_000,
        MON,
        32,
    ));

    assert_eq!(placed.len(), 1, "only the new ask is published");
    let stored = book.stored_snapshot(5, 7, "0xcc");
    let order_ids: Vec<&str> = stored.orders.iter().map(|o| o.order_id.as_str()).collect();
    assert_eq!(order_ids, ["31", "32"]);
    assert_eq!(
        book.top_levels(5),
        (vec![(2_050_000, MON)], vec![(2_070_000, MON)])
    );
}

/// A fill proves both sides: the bid above the trade price is dropped, and
/// the order the fill left resting stays.
#[test]
fn a_fill_drops_the_stale_orders_its_trade_crosses() {
    let mut book = Kuru2Book::new(market());
    book.apply(&book_record(BookRecordKind::Live, true, 2_080_000, MON, 30));
    book.apply(&book_record(
        BookRecordKind::Live,
        true,
        2_060_000,
        2 * MON,
        31,
    ));

    book.apply(&trade(true, 2_060_000, MON, MON, 31));

    assert_eq!(book.top_levels(5), (vec![(2_060_000, MON)], Vec::new()));
}
