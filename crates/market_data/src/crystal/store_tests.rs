use super::*;

#[test]
fn incremental_and_snapshot_roundtrip() {
    let dir = std::env::temp_dir().join(format!("crystal_store_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let addr = "0xabc";
    let events = vec![
        StoredEvent {
            timestamp_ns: 1_700_000_000_000_000_000,
            block_number: 10,
            transaction_index: Some(0),
            log_index: 3,
            transaction_hash: Some("0xhash".into()),
            event_type: StoredEventType::OrderPlaced,
            side: StoredSide::Buy,
            price_raw: "26819000".into(),
            order_id: "26819000:2199023255554".into(),
            size_raw: Some("2000000".into()),
            fill_raw: None,
            remaining_raw: None,
            maker: String::new(),
        },
        StoredEvent {
            timestamp_ns: 1_700_000_000_000_000_000,
            block_number: 10,
            transaction_index: Some(1),
            log_index: 5,
            transaction_hash: None,
            event_type: StoredEventType::Fill,
            side: StoredSide::Buy,
            price_raw: "26819000".into(),
            order_id: "26819000:2199023255554".into(),
            size_raw: None,
            fill_raw: Some("600000".into()),
            remaining_raw: Some("1400000".into()),
            maker: "0xowner".into(),
        },
    ];
    write_incrementals(
        &dir,
        addr,
        &events,
        (events[0].timestamp_ns, events[1].timestamp_ns),
        None,
    )
    .unwrap();
    let files = crate::avro_files::discover_avro_files(
        &incremental_partition_root(&dir, addr),
        1_699_000_000_000_000_000,
        1_701_000_000_000_000_000,
    )
    .unwrap();
    assert_eq!(files.len(), 1);
    let read = read_incremental_file(&files[0]).unwrap();
    assert_eq!(read, events);

    let snapshot = StoredSnapshot {
        snapshot_timestamp_ns: 1_700_000_000_000_000_000,
        block_number: 10,
        block_hash: "0xblock".into(),
        orders: vec![StoredSnapshotOrder {
            side: StoredSide::Sell,
            price_raw: "26839000".into(),
            order_id: "26839000:7".into(),
            size_raw: "14364374437372559884288".into(),
        }],
    };
    write_snapshot(&dir, addr, &snapshot, None).unwrap();
    let snap_files = crate::avro_files::discover_avro_files_at_or_before(
        &snapshot_partition_root(&dir, addr),
        i64::MAX,
    )
    .unwrap();
    assert_eq!(snap_files.len(), 1);
    let read_snap = read_snapshot_file(&snap_files[0]).unwrap();
    assert_eq!(read_snap, vec![snapshot]);

    // Idempotent re-write: no error, no duplicate files.
    write_incrementals(
        &dir,
        addr,
        &events,
        (events[0].timestamp_ns, events[1].timestamp_ns),
        None,
    )
    .unwrap();
    write_snapshot(&dir, addr, &read_snap[0], None).unwrap();
    let inc_again = crate::avro_files::discover_avro_files(
        &incremental_partition_root(&dir, addr),
        1_699_000_000_000_000_000,
        1_701_000_000_000_000_000,
    )
    .unwrap();
    assert_eq!(inc_again.len(), 1);

    // Resume helper reads the latest snapshot's block.
    assert_eq!(latest_snapshot_block(&dir, addr).unwrap(), Some(10));

    let _ = fs::remove_dir_all(&dir);
}

fn spool_events(spool: &Path) -> Vec<serde_json::Value> {
    let mut events: Vec<serde_json::Value> = fs::read_dir(spool)
        .unwrap()
        .map(|entry| serde_json::from_slice(&fs::read(entry.unwrap().path()).unwrap()).unwrap())
        .collect();
    events.sort_by_key(|event| event["local_path"].as_str().unwrap().to_owned());
    events
}

#[test]
fn published_files_are_announced_to_the_segment_spool() {
    let dir = std::env::temp_dir().join(format!("crystal_spool_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let (root, spool) = (dir.join("market_data"), dir.join("spool"));
    let addr = "0xabc";
    let day = 1_700_000_000_000_000_000;
    let event = |timestamp_ns: i64, block_number: i64| StoredEvent {
        timestamp_ns,
        block_number,
        transaction_index: Some(0),
        log_index: 0,
        transaction_hash: None,
        event_type: StoredEventType::OrderPlaced,
        side: StoredSide::Buy,
        price_raw: "26819000".into(),
        order_id: "26819000:1".into(),
        size_raw: Some("2000000".into()),
        fill_raw: None,
        remaining_raw: None,
        maker: String::new(),
    };
    // Straddles a UTC midnight, so the batch publishes two files, each named
    // after the checked block range clamped to its day.
    let midnight = crate::avro_files::next_utc_day_start(day);
    let events = vec![event(midnight - 5, 10), event(midnight + 5, 11)];
    let range_ns = (midnight - 20, midnight + 30);
    let snapshot = StoredSnapshot {
        snapshot_timestamp_ns: day,
        block_number: 9,
        block_hash: "0xblock".into(),
        orders: vec![],
    };
    write_incrementals(&root, addr, &events, range_ns, Some(&spool)).unwrap();
    write_snapshot(&root, addr, &snapshot, Some(&spool)).unwrap();

    let announced = spool_events(&spool);
    let file = |dataset: PathBuf, date: &str, start: i64, stop: i64| {
        (
            dataset.join(date).join(format!("{start}_{stop}.avro")),
            start,
            stop,
        )
    };
    let incremental = incremental_partition_root(&root, addr);
    let expected = [
        file(
            incremental.clone(),
            "2023/11/14",
            midnight - 20,
            midnight - 1,
        ),
        file(incremental, "2023/11/15", midnight, midnight + 30),
        file(snapshot_partition_root(&root, addr), "2023/11/14", day, day),
    ];
    assert_eq!(announced.len(), expected.len());
    for (event, (path, start, stop)) in announced.iter().zip(&expected) {
        assert!(path.exists(), "{} was not published", path.display());
        assert_eq!(event["local_path"], path.to_string_lossy().as_ref());
        assert_eq!(event["segment_start_ns"], *start);
        assert_eq!(event["segment_end_ns"], *stop);
    }

    // Re-publishing an existing file re-announces it without rewriting it.
    write_snapshot(&root, addr, &snapshot, Some(&spool)).unwrap();
    assert_eq!(spool_events(&spool).len(), expected.len() + 1);

    let _ = fs::remove_dir_all(&dir);
}

fn placed(timestamp_ns: i64, block_number: i64, order_id: &str) -> StoredEvent {
    StoredEvent {
        timestamp_ns,
        block_number,
        transaction_index: Some(0),
        log_index: 0,
        transaction_hash: None,
        event_type: StoredEventType::OrderPlaced,
        side: StoredSide::Sell,
        price_raw: "26839000".into(),
        order_id: order_id.into(),
        size_raw: Some("1000".into()),
        fill_raw: None,
        remaining_raw: None,
        maker: String::new(),
    }
}

#[test]
fn batches_with_events_in_the_same_second_get_distinct_files() {
    let dir = std::env::temp_dir().join(format!("crystal_same_second_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let addr = "0xabc";
    let second = 1_700_000_000_000_000_000;
    // Two polls whose only events share a block-timestamp second. Event-based
    // names would both be `{second}_{second}` and drop the second batch.
    let first = vec![placed(second, 10, "1")];
    let next = vec![placed(second, 12, "2")];
    write_incrementals(&dir, addr, &first, (second - 4_000_000_000, second), None).unwrap();
    write_incrementals(&dir, addr, &next, (second, second + 3_000_000_000), None).unwrap();

    let files = crate::avro_files::discover_avro_files(
        &incremental_partition_root(&dir, addr),
        second - 10_000_000_000,
        second + 10_000_000_000,
    )
    .unwrap();
    let mut read = Vec::new();
    for path in &files {
        read.extend(read_incremental_file(path).unwrap());
    }
    assert_eq!(files.len(), 2);
    assert_eq!(read, [first, next].concat());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn name_collisions_with_different_events_fail_instead_of_dropping_them() {
    let dir = std::env::temp_dir().join(format!("crystal_collision_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let addr = "0xabc";
    let second = 1_700_000_000_000_000_000;
    let range_ns = (second, second);
    let events = vec![placed(second, 10, "1")];
    write_incrementals(&dir, addr, &events, range_ns, None).unwrap();
    // Republishing identical events (a restart) is a no-op.
    write_incrementals(&dir, addr, &events, range_ns, None).unwrap();

    let error = write_incrementals(&dir, addr, &[placed(second, 11, "2")], range_ns, None)
        .unwrap_err()
        .to_string();
    assert!(error.contains("different contents"), "{error}");
    let path = incremental_partition_root(&dir, addr)
        .join("2023/11/14")
        .join(format!("{second}_{second}.avro"));
    assert_eq!(read_incremental_file(&path).unwrap(), events);
    let _ = fs::remove_dir_all(&dir);
}
