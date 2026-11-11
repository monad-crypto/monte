use super::*;
use crate::level_events::Level;
use crate::test_env::with_env;
use algo_mm_core::InstrumentId;
use std::collections::BTreeMap;
use std::fs;

/// A recorded Kraken session: a USDC/USD book snapshot, 30 seconds of its
/// updates with their checksums, and its trades.
const MESSAGES: &str = include_str!("../../../../tests/fixtures/kraken/messages.jsonl");
const PAIR: &str = "USDC/USD";

fn temp_root(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "kraken-{name}-{}-{}",
        std::process::id(),
        now_timestamp_ns().unwrap()
    ));
    let _ = fs::remove_dir_all(&root);
    root
}

fn test_app(root: &std::path::Path) -> App {
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/kraken_market_event.avsc")).unwrap(),
    ));
    let config = Config {
        ws_url: "ws://127.0.0.1:1".to_string(),
        data_dir: root.join("kraken"),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: AvroCodecChoice::Null,
        book_depth: 1000,
        markets: vec![MarketConfig {
            pair: PAIR.to_string(),
            symbol: "USDCUSD".to_string(),
            precision: Precision::new(4, 8).unwrap(),
        }],
    };
    App::new(config, schema).unwrap()
}

/// No spool and no live stream, so the test writes only its own archive.
fn quiet_env(body: impl FnOnce()) {
    with_env(
        &[
            ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
            ("MARKET_DATA_NATS_URL", None),
            ("NATS_URL", None),
            ("NATS_ADDR", None),
        ],
        body,
    );
}

/// What replay builds from the archive is the book the recorder verified
/// against every one of Kraken's checksums, and the trades on the side of
/// their aggressor.
#[test]
fn the_archive_replays_to_the_book_the_recorder_verified() {
    let root = temp_root("archive");
    quiet_env(|| {
        let mut app = test_app(&root);
        for line in MESSAGES.lines() {
            app.handle_text(line).unwrap();
        }
        assert!(app.resubscribe.is_empty(), "every checksum matched");
        let market = &app.markets[PAIR];
        assert!(market.synced);
        let (bids, asks) = market.book.image();
        let events = market.sequence_number as usize;
        app.close_writers().unwrap();

        let now = now_timestamp_ns().unwrap();
        let packets = crate::replay::load_kraken_test_packets(
            &root,
            &InstrumentId::from("KRAKEN.USDCUSD"),
            (now - 3_600_000_000_000) as u64,
            (now + 60_000_000_000) as u64,
        )
        .unwrap();
        assert_eq!(packets.len(), events, "one packet per archived event");

        let mut replayed_bids = BTreeMap::new();
        let mut replayed_asks = BTreeMap::new();
        let mut trades = Vec::new();
        for update in packets.iter().flat_map(|packet| packet.updates()) {
            if let Some(snapshot) = update.as_book_snapshot() {
                replayed_bids.clear();
                replayed_asks.clear();
                for level in &snapshot.bids {
                    replayed_bids.insert(key(level.price), level.quantity());
                }
                for level in &snapshot.asks {
                    replayed_asks.insert(key(level.price), level.quantity());
                }
            } else if let Some(changes) = update.as_multi_level_book_update() {
                for change in &changes.updates {
                    let side = match change.side {
                        Side::Buy => &mut replayed_bids,
                        Side::Sell => &mut replayed_asks,
                    };
                    if change.qty_after == 0.0 {
                        side.remove(&key(change.price));
                    } else {
                        side.insert(key(change.price), change.qty_after);
                    }
                }
            } else if let Some(trade) = update.as_trade_update() {
                trades.push((trade.side, trade.price, trade.size));
            }
        }
        assert_eq!(levels(&replayed_bids, true), bids);
        assert_eq!(levels(&replayed_asks, false), asks);
        assert_eq!(trades.len(), MESSAGES.matches("\"trade_id\"").count());
        // `{"side":"sell","price":0.9996,"qty":1005.03449260,...}`: a seller
        // took the bid.
        assert_eq!(trades[0], (Side::Sell, 0.9996, 1005.0344926));
    });
    let _ = fs::remove_dir_all(&root);
}

/// Prices as integer ticks, to key a map.
fn key(price: f64) -> i64 {
    (price * 10_000.0).round() as i64
}

fn levels(side: &BTreeMap<i64, f64>, bids: bool) -> Vec<Level> {
    let level = |(price, size): (&i64, &f64)| Level {
        price: *price as f64 / 10_000.0,
        size: *size,
    };
    if bids {
        side.iter().rev().map(level).collect()
    } else {
        side.iter().map(level).collect()
    }
}

/// A message whose checksum does not match is not archived or published,
/// and neither is anything after it until the snapshot the resubscribe
/// brings.
#[test]
fn a_checksum_mismatch_drops_the_book_until_a_new_snapshot() {
    let root = temp_root("mismatch");
    quiet_env(|| {
        let mut app = test_app(&root);
        let mut lines = MESSAGES
            .lines()
            .filter(|line| line.contains("\"channel\":\"book\""));
        let snapshot = lines.next().unwrap();
        assert!(snapshot.contains("\"type\":\"snapshot\""));
        let corrupted = corrupt(lines.next().unwrap());

        app.handle_text(snapshot).unwrap();
        assert_eq!(app.markets[PAIR].sequence_number, 1);

        app.handle_text(&corrupted).unwrap();
        assert_eq!(app.markets[PAIR].sequence_number, 1, "not archived");
        assert!(!app.markets[PAIR].synced);
        assert_eq!(app.resubscribe, vec![PAIR.to_string()]);

        app.handle_text(lines.next().unwrap()).unwrap();
        assert_eq!(
            app.markets[PAIR].sequence_number, 1,
            "waiting for a snapshot"
        );
        app.write_due_images(i64::MAX).unwrap();
        assert_eq!(
            app.markets[PAIR].sequence_number, 1,
            "no image of a lost book"
        );

        app.handle_text(snapshot).unwrap();
        assert!(app.markets[PAIR].synced);
        assert_eq!(app.markets[PAIR].sequence_number, 2);

        // A second mismatch straight after the snapshot is still recovered
        // from; a third, with no verified update between, ends the recorder.
        app.handle_text(&corrupted).unwrap();
        app.handle_text(snapshot).unwrap();
        let error = app.handle_text(&corrupted).unwrap_err();
        assert!(error.to_string().contains("3 times"), "{error:#}");
        app.close_writers().unwrap();
    });
    let _ = fs::remove_dir_all(&root);
}

/// A verified update clears the count, so mismatches far apart never end
/// the recorder.
#[test]
fn a_verified_update_clears_the_mismatch_count() {
    let root = temp_root("mismatch-reset");
    quiet_env(|| {
        let mut app = test_app(&root);
        let book = MESSAGES
            .lines()
            .filter(|line| line.contains("\"channel\":\"book\""))
            .collect::<Vec<_>>();
        let corrupted = corrupt(book[1]);
        app.handle_text(book[0]).unwrap();
        for _ in 0..5 {
            app.handle_text(&corrupted).unwrap();
            app.handle_text(book[0]).unwrap();
            app.handle_text(book[1]).unwrap();
            assert_eq!(app.markets[PAIR].consecutive_mismatches, 0);
        }
        app.close_writers().unwrap();
    });
    let _ = fs::remove_dir_all(&root);
}

/// An update with its checksum changed.
fn corrupt(update: &str) -> String {
    let checksum = update
        .split("\"checksum\":")
        .nth(1)
        .unwrap()
        .split(',')
        .next()
        .unwrap();
    update.replace(
        &format!("\"checksum\":{checksum}"),
        &format!("\"checksum\":{}", checksum.parse::<u32>().unwrap() ^ 1),
    )
}

/// Kraken's recent-trades snapshot is not archived: the trades in it were
/// archived when they printed, and a reconnect would write them twice.
#[test]
fn a_trade_snapshot_is_not_archived() {
    let root = temp_root("trade-snapshot");
    quiet_env(|| {
        let mut app = test_app(&root);
        let trade = MESSAGES
            .lines()
            .find(|line| line.contains("\"channel\":\"trade\""))
            .unwrap();
        app.handle_text(&trade.replace("\"type\":\"update\"", "\"type\":\"snapshot\""))
            .unwrap();
        assert_eq!(app.markets[PAIR].sequence_number, 0);
        app.handle_text(trade).unwrap();
        assert_eq!(app.markets[PAIR].sequence_number, 1);
        app.close_writers().unwrap();
    });
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_failed_request_ends_the_recorder() {
    let root = temp_root("failed-request");
    quiet_env(|| {
        let mut app = test_app(&root);
        let error = app
            .handle_text(
                r#"{"method":"subscribe","success":false,"error":"Currency pair not supported"}"#,
            )
            .unwrap_err();
        assert!(error.to_string().contains("request failed"), "{error:#}");
        app.close_writers().unwrap();
    });
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn recorded_events_match_the_schema() {
    let schema = Schema::parse_str(include_str!("../../schemas/kraken_market_event.avsc")).unwrap();
    let level = |price, size| Level { price, size };
    let payloads = [
        KrakenPayload::Snapshot {
            bids: vec![level(0.9996, 1.0)],
            asks: vec![level(0.9997, 2.0)],
        },
        KrakenPayload::L2Update {
            changes: vec![crate::level_events::LevelChange {
                side: Side::Sell,
                price: 0.9997,
                size: 0.0,
            }],
        },
        KrakenPayload::Trade {
            side: Side::Buy,
            price: 0.9997,
            size: 3.0,
            trade_id: "1".to_string(),
            extra: KrakenTradeExtra {
                ord_type: Some("market".to_string()),
            },
        },
        KrakenPayload::Trade {
            side: Side::Sell,
            price: 0.9996,
            size: 3.0,
            trade_id: "2".to_string(),
            extra: KrakenTradeExtra { ord_type: None },
        },
    ];
    for (sequence_number, payload) in payloads.into_iter().enumerate() {
        let value = KrakenEvent {
            timestamp_ns: 1,
            received_timestamp_ns: 2,
            source_sequence: Some(3),
            pair: PAIR.to_string(),
            symbol: "USDCUSD".to_string(),
            payload,
        }
        .to_avro(sequence_number as i64);
        assert!(value.validate(&schema), "{value:?}");
    }
}

#[test]
fn images_fall_on_minute_boundaries() {
    assert_eq!(next_image_ns(0), IMAGE_INTERVAL_NS);
    assert_eq!(next_image_ns(IMAGE_INTERVAL_NS - 1), IMAGE_INTERVAL_NS);
    assert_eq!(next_image_ns(IMAGE_INTERVAL_NS), 2 * IMAGE_INTERVAL_NS);
}

const ONE_PAIR: &str = r#"{"markets": [
    {"pair": "USDC/USD", "symbol": "USDCUSD", "price_precision": 4, "qty_precision": 8}
]}"#;

fn run_against(name: &str, socket: &crate::test_env::VenueSocket) -> anyhow::Error {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (root, result) = crate::test_env::run_recorder(
        &runtime,
        name,
        "KRAKEN_MARKET_DATA_CONFIG",
        ONE_PAIR,
        &[
            ("KRAKEN_WS_URL", Some(&socket.url)),
            ("KRAKEN_BOOK_DEPTH", None),
        ],
        run_from_env,
    );
    let _ = fs::remove_dir_all(root);
    result.expect_err("the recorder ends with an error")
}

#[test]
fn a_close_frame_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // Closed after the book and trade subscribes.
    let socket = runtime.block_on(crate::test_env::venue_socket(1, 2));
    let error = run_against("kraken_close", &socket);
    assert!(
        error
            .to_string()
            .contains("Kraken websocket closed by the venue"),
        "{error:#}"
    );
}

/// A connection that stops sending, without closing, ends the recorder too:
/// Kraken's heartbeats mean silence is never a quiet market.
#[test]
fn a_silent_connection_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(crate::test_env::venue_socket(0, 0));
    let error = run_against("kraken_silent", &socket);
    assert!(error.to_string().contains("sent nothing"), "{error:#}");
}
