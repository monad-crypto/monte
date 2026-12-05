use super::*;
use crate::test_env::{
    replay_recent, scripted_socket, segment_definition, segment_files, segment_rows, serve_json,
};
use std::path::Path;

/// A REST API serving trimmed live `orderBooks`.
async fn fake_order_books() -> String {
    serve_json(|target, _| {
        let book = |symbol: &str, id: i64, kind: &str, multiplier: &str| {
            json!({
                "symbol": symbol, "market_id": id, "market_type": kind, "status": "active",
                "supported_size_decimals": 4, "supported_price_decimals": 2,
                "supported_quote_decimals": 6, "multiplier": multiplier
            })
        };
        if target != "/api/v1/orderBooks" {
            return (404, json!({"message": "NotFound"}));
        }
        (
            200,
            json!({
                "code": 200,
                "order_books": [
                    book("ETH", 0, "perp", "1.000000000000000000"),
                    book("MON", 91, "perp", "1.000000000000000000"),
                    book("weETH/USDC", 4510, "spot", "1.000000000000000000"),
                    book("rhSPY/USDC", 2057, "spot", "1.001717991187472003"),
                ]
            }),
        )
    })
    .await
}

/// Run `body` over a scratch root with the fake REST API and
/// `market_indexes` as the recorded instruments.
fn with_recorder_env(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    market_indexes: &[i64],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let rest_url = runtime.block_on(fake_order_books());
    let entries: Vec<JsonValue> = market_indexes
        .iter()
        .map(|index| json!({"market_index": index}))
        .collect();
    let mut all_vars = vec![
        ("LIGHTER_REST_URL", Some(rest_url.as_str())),
        ("LIGHTER_WS_URL", None),
    ];
    all_vars.extend_from_slice(vars);
    crate::test_env::with_recorder_env(name, &entries, &all_vars, body);
}

/// The host lists only the market index; the recorder names the market by
/// the checked-in rule and writes the definition it looked up into the
/// segment. A spot market no sidecar names replays by that name.
#[test]
fn a_recording_carries_the_definition_it_looked_up_and_replays_by_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let book = json!({
        "channel": "order_book:4510",
        "type": "subscribed/order_book",
        "timestamp": chrono::Utc::now().timestamp_millis(),
        "order_book": {
            "bids": [{"price": "4012.50", "size": "1.2500"}],
            "asks": [{"price": "4013.00", "size": "0.7500"}],
            "nonce": 1
        }
    });
    // Two subscribes: order_book and trade.
    let socket = runtime.block_on(scripted_socket(2, vec![book]));
    with_recorder_env(
        &runtime,
        "lighter_definition",
        &[4510],
        &[("LIGHTER_WS_URL", Some(socket.url.as_str()))],
        |root| {
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("the venue closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: MarketDefinition = segment_definition(&files[0]);
            let rows = segment_rows(&files[0]);
            assert_eq!(definition.instrument, "LIGHTER.WEETHUSDC");
            assert_eq!(definition.market_index, 4510);
            assert_eq!(definition.venue_symbol, "weETH/USDC");
            assert_eq!(rows, 1, "the one book");

            let packets = replay_recent(&root.join("market_data"), "LIGHTER.WEETHUSDC").unwrap();
            assert_eq!(packets.len(), 1, "the one book");
            let error = replay_recent(&root.join("market_data"), "LIGHTER.NOPEUSDCP").unwrap_err();
            assert!(
                format!("{error:#}").contains("no Lighter market recorded under"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_market_the_venue_does_not_list_is_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "lighter_unlisted", &[91, 7777], &[], |_| {
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(
            format!("{error:#}").contains("Lighter lists no market 7777"),
            "{error:#}"
        );
    });
    with_recorder_env(&runtime, "lighter_units", &[2057], &[], |_| {
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("not base units"), "{error:#}");
    });
}

#[test]
fn the_recorded_instruments_file_lists_markets_once() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "lighter_twice", &[91, 91], &[], |_| {
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
    });
    // An instrument ID is not a market entry.
    with_recorder_env(&runtime, "lighter_ids", &[91], &[], |root| {
        crate::test_env::write_recorded_instruments(root, &["LIGHTER.MONUSDCP"]);
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("invalid"), "{error:#}");
    });
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "lighter_reload", &[91, 0, 4510], &[], |_| {
        let config = runtime
            .block_on(Config::from_env())
            .expect("startup config");
        let markets: Vec<(&str, &str)> = config
            .markets
            .iter()
            .map(|market| (market.market_type.as_str(), market.symbol.as_str()))
            .collect();
        assert_eq!(
            markets,
            [("perp", "MON"), ("perp", "ETH"), ("spot", "WEETHUSDC")]
        );
        crate::archive_lock::claim(&config.data_dir).expect("startup claims the archive");
        runtime
            .block_on(Config::from_env())
            .expect("a config reload while this process holds the archive");
    });
}

/// An order book message replaces the book unless it is an update to a book
/// already seeded: the first one is a snapshot whatever its label.
#[test]
fn an_order_book_message_is_a_snapshot_unless_it_updates_a_seeded_book() {
    for (book_initialized, message_type, snapshot) in [
        (false, Some("update/order_book"), true),
        (true, Some("update/order_book"), false),
        (true, Some("subscribed/order_book"), true),
        (true, None, true),
    ] {
        assert_eq!(
            should_treat_order_book_as_snapshot(book_initialized, message_type),
            snapshot,
            "initialized {book_initialized}, type {message_type:?}"
        );
    }
}

fn sample_events() -> Vec<LighterEvent> {
    vec![
        LighterEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            market_type: LighterMarketType::Perp,
            symbol: "MON".to_string(),
            market_index: 9,
            source_sequence: Some(42),
            offset: Some(5),
            begin_nonce: None,
            payload: LighterPayload::Snapshot {
                bids: vec![
                    Level {
                        price: 100.0,
                        size: 2.0,
                    },
                    Level {
                        price: 99.5,
                        size: 0.25,
                    },
                ],
                asks: vec![
                    Level {
                        price: 100.0,
                        size: 2.0,
                    },
                    Level {
                        price: 99.5,
                        size: 0.25,
                    },
                ],
            },
        },
        LighterEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            market_type: LighterMarketType::Perp,
            symbol: "MON".to_string(),
            market_index: 9,
            source_sequence: Some(42),
            offset: Some(5),
            begin_nonce: None,
            payload: LighterPayload::L2Update {
                changes: vec![
                    LevelChange {
                        side: Side::Buy,
                        price: 100.0,
                        size: 0.0,
                    },
                    LevelChange {
                        side: Side::Sell,
                        price: 101.0,
                        size: 3.5,
                    },
                ],
            },
        },
        LighterEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            market_type: LighterMarketType::Perp,
            symbol: "MON".to_string(),
            market_index: 9,
            source_sequence: Some(42),
            offset: Some(5),
            begin_nonce: None,
            payload: LighterPayload::Trade {
                side: Side::Sell,
                price: 100.5,
                size: 1.5,
                trade_id: "t1".to_string(),
                extra: LighterTradeExtra {
                    trade_type: "trade".to_string(),
                    tx_hash: "0xabc".to_string(),
                    is_maker_ask: true,
                },
            },
        },
    ]
}

#[test]
fn recorded_events_match_the_schema() {
    let schema = Schema::parse_str(include_str!("../schemas/lighter_market_event.avsc")).unwrap();
    for (sequence_number, event) in sample_events().into_iter().enumerate() {
        let value = event.to_avro(sequence_number as i64);
        assert!(value.validate(&schema), "{value:?}");
    }
}

/// Book snapshots and updates older than `min_event_timestamp_ns` must not be
/// dropped: dropping the initial snapshot would leave `book_initialized` false
/// and promote the next `update/order_book` delta to a full `Snapshot`.
/// Trades older than the lookback are still filtered.
#[test]
fn book_messages_older_than_lookback_are_not_dropped_or_promoted() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let old_ms = chrono::Utc::now().timestamp_millis() - 3_600_000;
    let snapshot = json!({
        "channel": "order_book:4510",
        "type": "subscribed/order_book",
        "timestamp": old_ms,
        "order_book": {
            "bids": [{"price": "4012.50", "size": "1.2500"}],
            "asks": [{"price": "4013.00", "size": "0.7500"}],
            "nonce": 1
        }
    });
    let delta = json!({
        "channel": "order_book:4510",
        "type": "update/order_book",
        "timestamp": old_ms + 100,
        "order_book": {
            "bids": [{"price": "4012.50", "size": "2.0000"}],
            "asks": [],
            "nonce": 2,
            "begin_nonce": 1
        }
    });
    let stale_trade = json!({
        "channel": "trade:4510",
        "type": "update/trade",
        "trades": [{
            "trade_id": 1,
            "tx_hash": "0xabc",
            "type": "trade",
            "price": "4012.75",
            "size": "0.5000",
            "is_maker_ask": true,
            "timestamp": old_ms
        }]
    });
    let socket = runtime.block_on(scripted_socket(2, vec![snapshot, delta, stale_trade]));
    with_recorder_env(
        &runtime,
        "lighter_lookback",
        &[4510],
        &[("LIGHTER_WS_URL", Some(socket.url.as_str()))],
        |root| {
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("the venue closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
            assert_eq!(files.len(), 1, "{files:?}");
            let reader =
                apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
            let event_types: Vec<String> = reader
                .map(|row| match row.unwrap() {
                    apache_avro::types::Value::Record(fields) => fields
                        .into_iter()
                        .find(|(name, _)| name == "eventType")
                        .and_then(|(_, value)| match value {
                            apache_avro::types::Value::Enum(_, label) => Some(label),
                            _ => None,
                        })
                        .expect("eventType enum"),
                    other => panic!("expected record, got {other:?}"),
                })
                .collect();
            assert_eq!(
                event_types,
                vec!["Snapshot".to_string(), "L2Update".to_string()],
                "initial snapshot and delta must both be kept without promoting the delta, while the stale trade is dropped"
            );
        },
    );
}
