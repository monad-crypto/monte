use super::*;

const PREFIX: &str = "test-level";

fn level(price: f64, size: f64) -> Level {
    Level { price, size }
}

fn change(side: Side, price: f64, size: f64) -> LevelChange {
    LevelChange { side, price, size }
}

fn apply(
    book: &mut LevelBookState,
    timestamp_ns: i64,
    kind: LevelEventKind,
) -> Vec<MarketDataUpdate> {
    book.apply_to_updates(
        LevelEvent { timestamp_ns, kind },
        InstrumentId::from("TEST.MONUSD"),
        PREFIX,
    )
    .unwrap()
}

fn seeded_book() -> LevelBookState {
    let mut book = LevelBookState::default();
    // Best bid 100, next 99; best ask 101, next 102.
    apply(
        &mut book,
        1,
        LevelEventKind::Snapshot {
            bids: vec![level(99.0, 2.0), level(100.0, 1.0)],
            asks: vec![level(102.0, 4.0), level(101.0, 3.0)],
        },
    );
    book
}

fn multi_level_book_updates(updates: Vec<MarketDataUpdate>) -> Vec<BookUpdate> {
    assert_eq!(updates.len(), 1);
    updates[0]
        .as_multi_level_book_update()
        .unwrap_or_else(|| panic!("expected MultiLevelBookUpdate, got {:?}", updates[0]))
        .updates
        .clone()
}

#[test]
fn snapshot_replays_as_a_sorted_book_snapshot_with_one_order_per_level() {
    let updates = apply(
        &mut LevelBookState::default(),
        1,
        LevelEventKind::Snapshot {
            bids: vec![level(99.0, 2.0), level(100.0, 1.0)],
            asks: vec![level(102.0, 4.0), level(101.0, 3.0)],
        },
    );
    assert_eq!(updates.len(), 1);
    let snapshot = updates[0]
        .as_book_snapshot()
        .unwrap_or_else(|| panic!("expected snapshot, got {:?}", updates[0]));
    let prices = |levels: &[FeedBookLevel]| levels.iter().map(|l| l.price).collect::<Vec<_>>();
    assert_eq!(prices(&snapshot.bids), vec![100.0, 99.0]);
    assert_eq!(prices(&snapshot.asks), vec![101.0, 102.0]);
    // The simulator queues against these ids, so they are part of the
    // replay contract.
    assert_eq!(
        snapshot.bids[0].orders,
        vec![BookOrder::new("test-level:100.000000000000", 1.0)]
    );
}

#[test]
fn l2_update_emits_one_multi_level_book_update_with_level_indexes() {
    let mut book = seeded_book();
    // Resize an existing bid level, insert a new top bid, and remove the
    // second ask level.
    let updates = multi_level_book_updates(apply(
        &mut book,
        2,
        LevelEventKind::L2Update {
            changes: vec![
                change(Side::Buy, 99.0, 5.0),
                change(Side::Buy, 100.5, 7.0),
                change(Side::Sell, 102.0, 0.0),
            ],
        },
    ));

    assert_eq!(updates.len(), 3);
    let resize = &updates[0];
    assert_eq!(
        (
            resize.side,
            resize.price,
            resize.qty_before,
            resize.qty_after
        ),
        (Side::Buy, 99.0, 2.0, 5.0)
    );
    assert_eq!(resize.level, Some(1));

    let new_top = &updates[1];
    assert_eq!(
        (
            new_top.side,
            new_top.price,
            new_top.qty_before,
            new_top.qty_after
        ),
        (Side::Buy, 100.5, 0.0, 7.0)
    );
    assert_eq!(new_top.level, Some(0));

    let remove = &updates[2];
    assert_eq!(
        (
            remove.side,
            remove.price,
            remove.qty_before,
            remove.qty_after
        ),
        (Side::Sell, 102.0, 4.0, 0.0)
    );
    // A removal reports the level the price held before it went.
    assert_eq!(remove.level, Some(1));
}

#[test]
fn removing_an_absent_level_reports_no_level() {
    let mut book = seeded_book();
    let updates = multi_level_book_updates(apply(
        &mut book,
        2,
        LevelEventKind::L2Update {
            changes: vec![change(Side::Sell, 105.0, 0.0)],
        },
    ));
    assert_eq!((updates[0].qty_before, updates[0].qty_after), (0.0, 0.0));
    assert_eq!(updates[0].level, None);
}

#[test]
fn l2_update_with_no_changes_emits_no_updates() {
    let updates = apply(
        &mut LevelBookState::default(),
        1,
        LevelEventKind::L2Update {
            changes: Vec::new(),
        },
    );
    assert!(updates.is_empty());
}

fn trade_record(side: &str) -> Vec<(String, AvroValue)> {
    let payload = AvroValue::Record(vec![
        ("side".to_string(), AvroValue::Enum(0, side.to_string())),
        ("price".to_string(), AvroValue::Double(101.0)),
        ("size".to_string(), AvroValue::Double(3.0)),
    ]);
    vec![(
        "payload".to_string(),
        AvroValue::Union(2, Box::new(payload)),
    )]
}

fn archive(trade_side: ArchivedTradeSide) -> LevelArchive {
    LevelArchive {
        venue: "Test",
        order_id_prefix: PREFIX,
        received_timestamp_field: 0,
        payload_field: 0,
        trade_side,
    }
}

#[test]
fn trade_keeps_an_archived_aggressor_side() {
    let kind = event_kind(
        &archive(ArchivedTradeSide::Aggressor),
        &trade_record("Sell"),
    )
    .unwrap();
    assert!(matches!(
        kind,
        LevelEventKind::Trade {
            side: Side::Sell,
            price: 101.0,
            size: 3.0
        }
    ));
}

#[test]
fn trade_inverts_an_archived_maker_side() {
    // A resting sell was lifted: the aggressor bought.
    let kind = event_kind(&archive(ArchivedTradeSide::Maker), &trade_record("Sell")).unwrap();
    assert!(matches!(
        kind,
        LevelEventKind::Trade {
            side: Side::Buy,
            ..
        }
    ));
    let kind = event_kind(&archive(ArchivedTradeSide::Maker), &trade_record("Buy")).unwrap();
    assert!(matches!(
        kind,
        LevelEventKind::Trade {
            side: Side::Sell,
            ..
        }
    ));
}
