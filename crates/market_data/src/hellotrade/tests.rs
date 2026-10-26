use super::event::{Direction, Payload};
use super::*;
fn book(bids: Value, asks: Value) -> Value {
    json!({"type":"marketData","channel":"orderbook","data":{"symbol":"BTC","timeStamp":10,"bids":bids,"asks":asks}})
}
fn trade(q: &str) -> Value {
    json!({"type":"marketData","channel":"trades","data":{"symbol":"BTC","price":"101","quantity":q,"timestamp":11}})
}
fn parse(state: &mut MarketState, m: Value) -> event::Event {
    state.parse(&m, 20_000_000, 0, "test").unwrap()
}
#[test]
fn snapshot_boundaries_corrections_and_side_inference() {
    let mut s = MarketState::default();
    parse(
        &mut s,
        book(
            json!([{"price":"99","quantity":"2"}]),
            json!([{"price":"101","quantity":"3"}]),
        ),
    );
    assert!(
        parse(&mut s, trade("1"))
            .updates("HELLOTRADE.BTCUSDCP")
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        parse(&mut s, trade("0")).payload,
        Payload::SnapshotEnd
    ));
    let event = parse(&mut s, trade("1"));
    assert!(matches!(
        event.payload,
        Payload::Trade {
            side: Some(Direction::Buy),
            snapshot: false,
            ..
        }
    ));
    assert_eq!(event.updates("HELLOTRADE.BTCUSDCP").unwrap().len(), 1);
    let correction = parse(&mut s, trade("-1"));
    assert!(matches!(correction.payload, Payload::Correction { .. }));
    assert!(
        correction
            .updates("HELLOTRADE.BTCUSDCP")
            .unwrap_err()
            .to_string()
            .contains("cancellation")
    );
    // A new session must suppress the recent-trades snapshot again.
    assert!(
        parse(&mut MarketState::default(), trade("1"))
            .updates("HELLOTRADE.BTCUSDCP")
            .unwrap()
            .is_empty()
    );
}
#[test]
fn book_levels_keep_the_venues_order_count() {
    let event = parse(
        &mut MarketState::default(),
        book(
            json!([
                {"price":"99","quantity":"2","numberOfOrders":"7"},
                // Wider than a level's count holds: unknown, not a failed book.
                {"price":"98","quantity":"1","numberOfOrders":"4294967296"},
            ]),
            json!([{"price":"101","quantity":"3"}]),
        ),
    );
    let updates = event.updates("HELLOTRADE.BTCUSDCP").unwrap();
    let snapshot = updates[0].as_book_snapshot().unwrap();
    assert_eq!(snapshot.bids[0].order_count, Some(7));
    assert_eq!(snapshot.bids[1].order_count, None);
    assert_eq!(snapshot.asks[0].order_count, None);
}
#[test]
fn empty_or_crossed_books_do_not_seed_a_false_side() {
    let mut s = MarketState::default();
    parse(&mut s, trade("0"));
    parse(&mut s, book(json!([]), json!([])));
    assert!(matches!(
        parse(&mut s, trade("1")).payload,
        Payload::Trade { side: None, .. }
    ));
    parse(
        &mut s,
        book(
            json!([{"price":"102","quantity":"1"}]),
            json!([{"price":"101","quantity":"1"}]),
        ),
    );
    assert!(matches!(
        parse(&mut s, trade("1")).payload,
        Payload::Trade { side: None, .. }
    ));
}
#[test]
fn malformed_numbers_and_ordering_are_rejected() {
    let mut s = MarketState::default();
    assert!(s.parse(&trade("NaN"), 1, 0, "test").is_err());
    let unsorted = book(
        json!([{"price":"99","quantity":"1"},{"price":"100","quantity":"1"}]),
        json!([]),
    );
    assert!(s.parse(&unsorted, 1, 0, "test").is_err());
}
#[test]
fn fixture_parses_without_losing_live_trade_multiplicity() {
    let rows = include_str!("../../../../tests/fixtures/hellotrade/messages.jsonl");
    let mut states: HashMap<String, MarketState> = HashMap::new();
    let mut books = 0;
    let mut live = 0;
    for row in rows.lines() {
        let row: Value = serde_json::from_str(row).unwrap();
        let message = &row["message"];
        if message["type"] != "marketData" {
            continue;
        }
        let Some(symbol) = message["data"]["symbol"].as_str() else {
            continue;
        };
        let event = states
            .entry(symbol.into())
            .or_default()
            .parse(
                message,
                row["received_ns"].as_str().unwrap().parse().unwrap(),
                0,
                "fixture",
            )
            .unwrap();
        if matches!(event.payload, Payload::Book { .. }) {
            books += 1;
        }
        if matches!(
            event.payload,
            Payload::Trade {
                snapshot: false,
                ..
            }
        ) {
            live += 1;
        }
    }
    assert!(books >= 200);
    assert!(live > 0);
    let mut state = MarketState::default();
    parse(&mut state, trade("0"));
    for _ in 0..2 {
        assert!(matches!(
            parse(&mut state, trade("1")).payload,
            Payload::Trade {
                snapshot: false,
                ..
            }
        ));
    }
}
#[test]
fn archive_rotation_has_book_checkpoint_and_replay_matches() {
    use crate::replay::hellotrade::HelloTradeHistoricalSource;
    use algo_mm_core::InstrumentId;
    let root = env::temp_dir().join(format!(
        "hellotrade-test-{}-{}",
        std::process::id(),
        now_ns()
    ));
    let config = Config::load(None).unwrap();
    let mut recording = Recording::new(&config, root.clone(), 1, true).unwrap();
    recording
        .on_message(
            book(
                json!([{"price":"99","quantity":"2"}]),
                json!([{"price":"101","quantity":"3"}]),
            ),
            1_100_000_000,
        )
        .unwrap();
    recording.on_message(trade("0"), 1_200_000_000).unwrap();
    recording.on_message(trade("1"), 2_100_000_000).unwrap();
    recording.close().unwrap();
    let source = HelloTradeHistoricalSource::new(None).unwrap();
    let packets = source
        .load_packets(
            &root,
            &InstrumentId::from("HELLOTRADE.BTCUSDCP"),
            2_000_000_000,
            2_200_000_000,
            false,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();
    assert_eq!(
        packets.len(),
        2,
        "book checkpoint must precede the live trade"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn typed_avro_round_trips_every_payload_without_json_fields() {
    use apache_avro::Writer;
    let schema =
        Schema::parse_str(include_str!("../../schemas/hellotrade_market_event.avsc")).unwrap();
    let mut state = MarketState::default();
    let fixture: Value = serde_json::from_str(
        include_str!("../../../../tests/fixtures/hellotrade/messages.jsonl")
            .lines()
            .find(|l| l.contains("activityStatus"))
            .unwrap(),
    )
    .unwrap();
    let messages = vec![
        book(
            json!([{"price":"99","quantity":"2","numberOfOrders":"7"}]),
            json!([{"price":"101","quantity":"3","numberOfOrders":"8"}]),
        ),
        trade("1"),
        trade("0"),
        trade("1"),
        trade("-1"),
        fixture["message"].clone(),
    ];
    let events = messages
        .into_iter()
        .map(|m| parse(&mut state, m))
        .collect::<Vec<_>>();
    let mut writer = Writer::new(&schema, Vec::new());
    for event in &events {
        let value = event.to_avro();
        if let apache_avro::types::Value::Record(fields) = &value {
            assert!(
                !fields
                    .iter()
                    .any(|(name, _)| name.to_lowercase().contains("json"))
            );
            assert!(matches!(
                fields.last().unwrap().1,
                apache_avro::types::Value::Union(..)
            ));
        }
        writer.append(value).unwrap();
    }
    let bytes = writer.into_inner().unwrap();
    let path =
        std::env::temp_dir().join(format!("hellotrade-roundtrip-{}.avro", std::process::id()));
    std::fs::write(&path, bytes).unwrap();
    let decoded = crate::avro_decode::read_all::<avro::ArchivedEvent>(&path)
        .unwrap()
        .into_iter()
        .map(|row| event::Event::try_from(row).unwrap())
        .collect::<Vec<_>>();
    std::fs::remove_file(&path).unwrap();
    assert_eq!(events, decoded);
    if let Payload::Book { bids, .. } = &decoded[0].payload {
        assert_eq!(bids[0].number_of_orders, Some(7));
    } else {
        panic!("book expected");
    }
}

#[test]
fn replay_cancellations_respect_interval_and_preserve_book_seed() {
    use crate::replay::hellotrade::HelloTradeHistoricalSource;
    use algo_mm_core::InstrumentId;
    let root = env::temp_dir().join(format!(
        "hellotrade-cancellations-{}-{}",
        std::process::id(),
        now_ns()
    ));
    let config = Config::load(None).unwrap();
    let mut recording = Recording::new(&config, root.clone(), 900, true).unwrap();
    recording.on_message(trade("-1"), 1_000_000_000).unwrap();
    recording
        .on_message(
            book(
                json!([{"price":"99","quantity":"2"}]),
                json!([{"price":"101","quantity":"3"}]),
            ),
            2_000_000_000,
        )
        .unwrap();
    recording.on_message(trade("0"), 2_100_000_000).unwrap();
    recording.on_message(trade("-1"), 3_000_000_000).unwrap();
    recording.on_message(trade("1"), 4_000_000_000).unwrap();
    // A correction in the same packet must not remove the positive print.
    recording.on_message(trade("-1"), 4_000_000_000).unwrap();
    recording.on_message(trade("-1"), 5_000_000_000).unwrap();
    recording.close().unwrap();
    let source = HelloTradeHistoricalSource::new(None).unwrap();
    for (start, end, timestamps) in [
        (1_000_000_000, 2_000_000_000, vec![]),
        (3_000_000_000, 4_000_000_000, vec![3_000_000_000]),
        (
            3_000_000_000,
            5_000_000_000,
            vec![3_000_000_000, 4_000_000_000],
        ),
        (5_000_000_000, 6_000_000_000, vec![5_000_000_000]),
    ] {
        let packets = source
            .load_packets(
                &root,
                &InstrumentId::from("HELLOTRADE.BTCUSDCP"),
                start,
                end,
                false,
                None,
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        assert_eq!(
            packets.iter().map(|p| p.timestamp()).collect::<Vec<_>>(),
            timestamps
        );
        assert!(packets.iter().all(|p| p.updates().len() == 1));
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn live_stream_subject_matches_the_strategy_subscription() {
    use crate::live_consume::market_data_subject_for_instrument;
    use crate::live_publish::market_data_subject;
    use algo_mm_core::InstrumentId;
    let config = Config::load(None).unwrap();
    let root = env::temp_dir().join(format!(
        "hellotrade-subject-test-{}-{}",
        std::process::id(),
        now_ns()
    ));
    let recording = Recording::new(&config, root.clone(), 900, true).unwrap();
    let meta = recording.markets["BTC"].live_meta("session", 1);
    assert_eq!(meta.instrument, "BTCUSDCP");
    let published = market_data_subject(&meta.exchange, &meta.instrument, &meta.channel);
    assert_eq!(published, "md.hellotrade.btcusdcp.default");
    assert_eq!(
        published,
        market_data_subject_for_instrument(&InstrumentId::from("HELLOTRADE.BTCUSDCP"), "default")
    );
    let _ = std::fs::remove_dir_all(root);
}
