use super::*;
use algo_mm_engine::SourceEventType;
use algo_mm_feed::Feed;

fn order(id: u64, price: f64, expiry: Option<u64>) -> PerplOrder {
    PerplOrder {
        account_id: 7,
        order_id: id,
        side: Side::Buy,
        price,
        lot: 10.0,
        expiry_block: expiry,
        queue_sequence: 0,
    }
}
fn event(block: u64, kind: PerplRawEventKind) -> PerplRawEvent {
    PerplRawEvent {
        timestamp_ns: block as i64,
        blockchain_attrs: Some(BlockchainAttrs::new(block, 0, 0)),
        chain_position: None,
        kind,
    }
}
fn apply(book: &mut PerplOrderBookState, feed: &mut Feed, e: PerplRawEvent) {
    for update in book
        .apply_to_updates(e, InstrumentId::from("PERPL.MONAUSDP"))
        .unwrap()
    {
        if let Some(snapshot) = update.as_book_snapshot() {
            *feed = Feed::from_levels(
                "PERPL.MONAUSDP",
                snapshot.bids.clone(),
                snapshot.asks.clone(),
            );
        } else if let Some(update) = update.as_order_book_update() {
            feed.apply_order_book_update(update);
        }
    }
}

#[test]
fn expiry_removes_downstream_order_even_on_unrelated_event() {
    let mut book = PerplOrderBookState::default();
    let mut feed = Feed::new("PERPL.MONAUSDP");
    apply(
        &mut book,
        &mut feed,
        event(9, PerplRawEventKind::OrderPlaced(order(1, 100.0, Some(10)))),
    );
    apply(
        &mut book,
        &mut feed,
        event(11, PerplRawEventKind::OrderPlaced(order(2, 99.0, None))),
    );
    assert_eq!(feed.buy_book().best().unwrap().price, 99.0);
    apply(
        &mut book,
        &mut feed,
        event(
            12,
            PerplRawEventKind::OrderCancelled {
                account_id: 7,
                order_id: 1,
            },
        ),
    );
    assert_eq!(feed.buy_book().best().unwrap().price, 99.0);
}

#[test]
fn snapshot_and_deltas_keep_venue_queue_order() {
    let mut book = PerplOrderBookState::default();
    let mut feed = Feed::new("PERPL.MONAUSDP");
    let mut first = order(50, 100.0, None);
    first.queue_sequence = 1;
    let mut second = order(2, 100.0, None);
    second.queue_sequence = 2;
    apply(
        &mut book,
        &mut feed,
        event(
            1,
            PerplRawEventKind::Snapshot {
                bids: vec![second, first.clone()],
                asks: vec![],
            },
        ),
    );
    let ids = |f: &Feed| {
        f.buy_book()
            .best()
            .unwrap()
            .orders
            .iter()
            .map(|o| o.order_id.as_ref().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&feed), vec!["7:50", "7:2"]);
    first.lot = 20.0;
    apply(
        &mut book,
        &mut feed,
        event(2, PerplRawEventKind::OrderChanged(first.clone())),
    );
    assert_eq!(ids(&feed), vec!["7:2", "7:50"]);
    first.lot = 5.0;
    apply(
        &mut book,
        &mut feed,
        event(3, PerplRawEventKind::OrderChanged(first)),
    );
    assert_eq!(ids(&feed), vec!["7:2", "7:50"]);
}

#[test]
fn legacy_placement_recovers_expiry_from_request() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/perpl_position_closed/market_data/perpl/order_events/10/2026/07/15/1784073600000000000_1784073661000000000.avro");
    let mut events = Vec::new();
    read_order_event_file(&path, 0, 0, i64::MAX, &mut events, &mut None).unwrap();
    let order = events
        .iter()
        .find_map(|e| match &e.kind {
            PerplRawEventKind::OrderPlaced(o) if o.account_id == 777 && o.order_id == 37 => Some(o),
            _ => None,
        })
        .unwrap();
    assert_eq!(order.expiry_block, Some(87803866));
}

#[test]
fn expiry_reports_the_same_source_event_type_with_and_without_recorded_records() {
    // Files written before OrderExpired records existed lose their depth through
    // the synthetic prune; newer files carry an explicit record. Both are the
    // same economic event and must not be labelled differently.
    let source_event_types = |kind: Option<PerplRawEventKind>| {
        let mut book = PerplOrderBookState::default();
        let instrument = InstrumentId::from("PERPL.MONAUSDP");
        book.apply_to_updates(
            event(9, PerplRawEventKind::OrderPlaced(order(1, 100.0, Some(10)))),
            instrument.clone(),
        )
        .unwrap();
        // Block 11 is the first block that can no longer show the order.
        let expiry = event(11, kind.unwrap_or(PerplRawEventKind::Clock));
        book.apply_to_updates(expiry, instrument)
            .unwrap()
            .into_iter()
            .map(|update| update.header.source_event_type.clone())
            .collect::<Vec<_>>()
    };
    let expected = vec![SourceEventType::Perpl(PerplSourceEventType::OrderExpired)];
    assert_eq!(
        source_event_types(Some(PerplRawEventKind::OrderExpired {
            account_id: 7,
            order_id: 1,
        })),
        expected
    );
    assert_eq!(source_event_types(None), expected);
}
