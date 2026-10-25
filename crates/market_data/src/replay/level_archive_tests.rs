use super::*;

fn level(price: f64, size: f64) -> Level {
    Level { price, size }
}

fn updates(kind: LevelEventKind) -> Vec<MarketDataUpdate> {
    LevelEvent {
        timestamp_ns: 1,
        kind,
    }
    .into_updates(InstrumentId::from("TEST.MONUSD"))
    .unwrap()
}

#[test]
fn snapshot_replays_as_the_venue_sent_it() {
    let updates = updates(LevelEventKind::Snapshot {
        bids: vec![level(99.0, 2.0), level(100.0, 1.0)],
        asks: vec![level(102.0, 4.0), level(101.0, 3.0)],
    });
    let snapshot = updates[0]
        .as_book_snapshot()
        .unwrap_or_else(|| panic!("expected snapshot, got {:?}", updates[0]));
    // As live: aggregate levels in the venue's order, which the feed sorts.
    assert_eq!(
        snapshot.bids,
        vec![
            FeedBookLevel::aggregate(99.0, 2.0),
            FeedBookLevel::aggregate(100.0, 1.0)
        ]
    );
    assert_eq!(
        snapshot.asks,
        vec![
            FeedBookLevel::aggregate(102.0, 4.0),
            FeedBookLevel::aggregate(101.0, 3.0)
        ]
    );
}

#[test]
fn l2_update_replays_the_quantity_after_and_nothing_else() {
    let updates = updates(LevelEventKind::L2Update {
        changes: vec![
            LevelChange {
                side: Side::Buy,
                price: 99.0,
                size: 5.0,
            },
            LevelChange {
                side: Side::Sell,
                price: 102.0,
                size: 0.0,
            },
        ],
    });
    assert_eq!(updates.len(), 1);
    assert_eq!(
        updates[0].as_multi_level_book_update().unwrap().updates,
        vec![
            BookUpdate::new(1, Side::Buy, 99.0, 0.0, 5.0),
            BookUpdate::new(1, Side::Sell, 102.0, 0.0, 0.0),
        ]
    );
}

#[test]
fn l2_update_with_no_changes_emits_no_updates() {
    assert!(
        updates(LevelEventKind::L2Update {
            changes: Vec::new(),
        })
        .is_empty()
    );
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
