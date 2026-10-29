use super::*;

fn levels(levels: &[(f64, f64)]) -> Vec<Level> {
    levels
        .iter()
        .map(|&(price, size)| Level { price, size })
        .collect()
}

fn snapshot(depth: u16, seq: i64, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> DepthMessage {
    DepthMessage {
        depth,
        snapshot: true,
        seq: Some(seq),
        update_id: Some(1),
        bids: levels(bids),
        asks: levels(asks),
    }
}

fn delta(
    depth: u16,
    seq: i64,
    update_id: i64,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
) -> DepthMessage {
    DepthMessage {
        depth,
        snapshot: false,
        seq: Some(seq),
        update_id: Some(update_id),
        bids: levels(bids),
        asks: levels(asks),
    }
}

fn change(side: Side, price: f64, size: f64) -> LevelChange {
    LevelChange { side, price, size }
}

fn changes(applied: Applied) -> Vec<LevelChange> {
    assert!(!applied.lost_delta);
    match applied.update {
        MergedUpdate::Changes(changes) => changes,
        other => panic!("expected changes, got {other:?}"),
    }
}

fn image(book: &MergedBook) -> (Vec<Level>, Vec<Level>) {
    book.image().expect("the merged book has started")
}

/// Depths 1 and 3 over a book of five levels a side, 100/101 at the touch.
fn two_depths() -> MergedBook {
    let mut book = MergedBook::new(&[1, 3]);
    book.apply(snapshot(
        3,
        10,
        &[(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)],
        &[(101.0, 1.0), (102.0, 2.0), (103.0, 3.0)],
    ))
    .unwrap();
    book.apply(snapshot(1, 10, &[(100.0, 1.0)], &[(101.0, 1.0)]))
        .unwrap();
    book
}

#[test]
fn the_first_book_is_written_whole_then_changes() {
    let mut book = MergedBook::new(&[1, 3]);
    let first = book
        .apply(snapshot(1, 10, &[(100.0, 1.0)], &[(101.0, 1.0)]))
        .unwrap();
    assert_eq!(
        first.update,
        MergedUpdate::Snapshot {
            bids: levels(&[(100.0, 1.0)]),
            asks: levels(&[(101.0, 1.0)]),
        }
    );
    // A deeper depth starting is written whole too.
    let deeper = book
        .apply(snapshot(
            3,
            11,
            &[(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)],
            &[(101.0, 1.0)],
        ))
        .unwrap();
    assert!(matches!(deeper.update, MergedUpdate::Snapshot { .. }));
    // Depth 1 sends nothing but venue snapshots; those are changes.
    let touch = book
        .apply(snapshot(1, 12, &[(100.0, 4.0)], &[(101.0, 1.0)]))
        .unwrap();
    assert_eq!(changes(touch), vec![change(Side::Buy, 100.0, 4.0)]);
}

#[test]
fn a_fresher_shallow_book_rules_the_prices_it_reaches() {
    let mut book = two_depths();
    // Depth 1 sees the best bid traded through and the best ask improve.
    let applied = book
        .apply(snapshot(1, 12, &[(99.0, 2.0)], &[(100.5, 0.5)]))
        .unwrap();
    assert_eq!(
        changes(applied),
        vec![
            change(Side::Buy, 100.0, 0.0),
            change(Side::Sell, 100.5, 0.5),
        ]
    );
    assert_eq!(
        image(&book),
        (
            levels(&[(99.0, 2.0), (98.0, 3.0)]),
            levels(&[(100.5, 0.5), (101.0, 1.0), (102.0, 2.0), (103.0, 3.0)]),
        )
    );
    // Depth 3 catching up says the same and changes nothing.
    let caught_up = book
        .apply(delta(
            3,
            13,
            2,
            &[(100.0, 0.0), (97.0, 4.0)],
            &[(100.5, 0.5), (103.0, 0.0)],
        ))
        .unwrap();
    assert_eq!(
        changes(caught_up),
        vec![change(Side::Buy, 97.0, 4.0), change(Side::Sell, 103.0, 0.0)]
    );
}

#[test]
fn an_older_message_arriving_late_changes_nothing_a_fresher_book_covers() {
    let mut book = two_depths();
    book.apply(snapshot(1, 20, &[(100.0, 5.0)], &[(101.0, 1.0)]))
        .unwrap();
    // Generated before the depth-1 message above, delivered after it.
    let late = book.apply(delta(3, 15, 2, &[(100.0, 2.0)], &[])).unwrap();
    assert_eq!(changes(late), vec![]);
    assert_eq!(
        image(&book).0[0],
        Level {
            price: 100.0,
            size: 5.0
        }
    );
}

#[test]
fn a_level_leaving_a_shallow_window_stays_while_a_deeper_book_holds_it() {
    let mut book = MergedBook::new(&[2, 3]);
    book.apply(snapshot(
        3,
        10,
        &[(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)],
        &[(101.0, 1.0)],
    ))
    .unwrap();
    book.apply(snapshot(
        2,
        10,
        &[(100.0, 1.0), (99.0, 2.0)],
        &[(101.0, 1.0)],
    ))
    .unwrap();
    // A new best bid pushes 99 out of depth 2's window, which Bybit sends as a
    // delete.
    let applied = book
        .apply(delta(2, 11, 2, &[(100.5, 1.0), (99.0, 0.0)], &[]))
        .unwrap();
    assert_eq!(changes(applied), vec![change(Side::Buy, 100.5, 1.0)]);
    assert_eq!(
        image(&book).0,
        levels(&[(100.5, 1.0), (100.0, 1.0), (99.0, 2.0), (98.0, 3.0)])
    );
}

#[test]
fn a_side_shorter_than_its_depth_is_the_whole_side() {
    let mut book = MergedBook::new(&[3, 1000]);
    book.apply(snapshot(
        1000,
        10,
        &[(100.0, 1.0), (90.0, 1.0)],
        &[(101.0, 1.0)],
    ))
    .unwrap();
    // Depth 3 holds two bids: there are no others, so 90 is gone.
    let applied = book
        .apply(snapshot(
            3,
            11,
            &[(100.0, 1.0), (95.0, 1.0)],
            &[(101.0, 1.0)],
        ))
        .unwrap();
    assert_eq!(
        applied.update,
        MergedUpdate::Snapshot {
            bids: levels(&[(100.0, 1.0), (95.0, 1.0)]),
            asks: levels(&[(101.0, 1.0)]),
        }
    );
}

#[test]
fn a_lost_delta_drops_that_depth_until_its_next_snapshot() {
    let mut book = two_depths();
    book.apply(delta(3, 11, 2, &[(97.0, 4.0)], &[])).unwrap();
    let lost = book.apply(delta(3, 12, 4, &[(96.0, 5.0)], &[])).unwrap();
    assert!(lost.lost_delta);
    // Depth 1 is all that is left.
    assert_eq!(
        lost.update,
        MergedUpdate::Changes(vec![
            change(Side::Buy, 97.0, 0.0),
            change(Side::Buy, 98.0, 0.0),
            change(Side::Buy, 99.0, 0.0),
            change(Side::Sell, 102.0, 0.0),
            change(Side::Sell, 103.0, 0.0),
        ])
    );
    // Its deltas are ignored until a venue snapshot restarts it.
    assert_eq!(
        changes(book.apply(delta(3, 13, 5, &[(95.0, 1.0)], &[])).unwrap()),
        vec![]
    );
    let restarted = book
        .apply(snapshot(
            3,
            14,
            &[(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)],
            &[(101.0, 1.0), (102.0, 2.0), (103.0, 3.0)],
        ))
        .unwrap();
    assert!(matches!(restarted.update, MergedUpdate::Snapshot { .. }));
}

#[test]
fn losing_every_depth_writes_an_empty_book() {
    let mut book = MergedBook::new(&[3]);
    book.apply(snapshot(3, 10, &[(100.0, 1.0)], &[(101.0, 1.0)]))
        .unwrap();
    let lost = book.apply(delta(3, 11, 3, &[], &[])).unwrap();
    assert!(lost.lost_delta);
    assert_eq!(
        lost.update,
        MergedUpdate::Snapshot {
            bids: vec![],
            asks: vec![],
        }
    );
    assert_eq!(book.image(), None);
    // The next book is written whole again.
    let restarted = book
        .apply(snapshot(3, 12, &[(100.0, 1.0)], &[(101.0, 1.0)]))
        .unwrap();
    assert!(matches!(restarted.update, MergedUpdate::Snapshot { .. }));
}

#[test]
fn seq_is_the_freshest_merged_book() {
    let mut book = two_depths();
    book.apply(snapshot(1, 20, &[(100.0, 1.0)], &[(101.0, 1.0)]))
        .unwrap();
    assert_eq!(book.seq(), Some(20));
}

#[test]
fn an_unsubscribed_depth_is_an_error() {
    let mut book = MergedBook::new(&[1, 50]);
    assert!(book.apply(snapshot(200, 1, &[], &[])).is_err());
}
