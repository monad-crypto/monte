use super::*;

fn event(timestamp_ns: i64, block_number: i64, event_type: StoredEventType) -> StoredEvent {
    StoredEvent {
        timestamp_ns,
        block_number,
        transaction_index: Some(0),
        log_index: 3,
        transaction_hash: Some("0xhash".into()),
        event_type,
        side: StoredSide::Buy,
        price_raw: "26819000".into(),
        order_id: "26819000:2199023255554".into(),
        size_raw: Some("2000000".into()),
        fill_raw: None,
        remaining_raw: None,
        maker: String::new(),
    }
}

fn snapshot(timestamp_ns: i64, block_number: i64) -> StoredSnapshot {
    StoredSnapshot {
        snapshot_timestamp_ns: timestamp_ns,
        block_number,
        block_hash: format!("0x{block_number:x}"),
        orders: vec![StoredSnapshotOrder {
            side: StoredSide::Sell,
            price_raw: "26839000".into(),
            order_id: "26839000:7".into(),
            size_raw: "14364374437372559884288".into(),
        }],
    }
}

#[test]
fn window_files_round_trip_events_and_every_snapshot() {
    let dir = std::env::temp_dir().join(format!("crystal_store_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let addr = "0xabc";
    let start = 1_699_999_200_000_000_000;
    let window = (start, start + 900_000_000_000);
    let events = vec![
        event(start + 1, 10, StoredEventType::OrderPlaced),
        StoredEvent {
            fill_raw: Some("600000".into()),
            remaining_raw: Some("1400000".into()),
            size_raw: None,
            maker: "0xowner".into(),
            ..event(start + 2, 11, StoredEventType::Fill)
        },
    ];
    let path = write_test_file(&dir, "incremental", addr, &events, window);
    assert!(path.starts_with(incremental_partition_root(&dir, addr)));
    assert_eq!(read_incremental_file(&path).unwrap(), events);

    // A window's snapshot file holds one snapshot per minute.
    let snapshots: Vec<_> = (0..15)
        .map(|minute| snapshot(start + minute * 60_000_000_000, 10 + minute))
        .collect();
    let path = write_test_file(&dir, "snapshot", addr, &snapshots, window);
    assert!(path.starts_with(snapshot_partition_root(&dir, addr)));
    assert_eq!(read_snapshot_file(&path).unwrap(), snapshots);
    let _ = fs::remove_dir_all(&dir);
}
