use super::*;
use crate::test_env::{
    replay_recent, scripted_socket, segment_definition, segment_files, segment_rows, serve_json,
};
use std::path::Path;

/// A products API serving trimmed live `/products`.
async fn fake_products() -> String {
    serve_json(|target, _| {
        let product = |id: &str, base: &str, price: &str, size: &str| {
            json!({
                "id": id, "base_currency": base, "quote_currency": "USD",
                "quote_increment": price, "base_increment": size,
                "display_name": id, "status": "online", "trading_disabled": false
            })
        };
        if target != "/products" {
            return (404, json!({"message": "NotFound"}));
        }
        (
            200,
            json!([
                product("MON-USD", "MON", "0.000001", "1"),
                product("BTC-USD", "BTC", "0.01", "0.00000001"),
                product("AAVE-USD", "AAVE", "0.01", "0.001"),
            ]),
        )
    })
    .await
}

/// A level2 snapshot of `product_id`, timestamped now.
fn snapshot(product_id: &str) -> JsonValue {
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    json!({
        "channel": "l2_data",
        "timestamp": now,
        "sequence_num": 1,
        "events": [{
            "type": "snapshot",
            "product_id": product_id,
            "updates": [
                {"side": "bid", "event_time": now, "price_level": "101.5", "new_quantity": "2.25"},
                {"side": "offer", "event_time": now, "price_level": "101.75", "new_quantity": "1.5"}
            ]
        }]
    })
}

/// Run `body` over a scratch root with the fake products API and
/// `product_ids` as the recorded instruments.
pub(super) fn with_recorder_env(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    product_ids: &[&str],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let rest_url = runtime.block_on(fake_products());
    let entries: Vec<JsonValue> = product_ids
        .iter()
        .map(|id| json!({"product_id": id}))
        .collect();
    let mut all_vars = vec![
        ("COINBASE_REST_URL", Some(rest_url.as_str())),
        ("COINBASE_WS_URL", None),
    ];
    all_vars.extend_from_slice(vars);
    crate::test_env::with_recorder_env(name, &entries, &all_vars, body);
}

/// Record `product_id` from a socket that sends one snapshot of it and
/// closes; returns the archive root's `market_data`.
fn record_one_snapshot(runtime: &tokio::runtime::Runtime, root: &Path) {
    let result = runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(20), run_from_env()).await });
    let error = result
        .expect("the recorder ends")
        .expect_err("the venue closed");
    assert!(
        error.to_string().contains("closed by the venue"),
        "{error:#}"
    );
    assert!(root.join("market_data").exists());
}

/// The host lists only the product ID; the recorder names the market by the
/// checked-in rule and writes the definition it looked up into the segment.
/// A product no sidecar names replays by that name.
#[test]
fn a_recording_carries_the_definition_it_looked_up_and_replays_by_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // Three subscribes: level2, market_trades, heartbeats.
    let socket = runtime.block_on(scripted_socket(3, vec![snapshot("AAVE-USD")]));
    with_recorder_env(
        &runtime,
        "coinbase_definition",
        &["AAVE-USD"],
        &[("COINBASE_WS_URL", Some(socket.url.as_str()))],
        |root| {
            record_one_snapshot(&runtime, root);
            let files = segment_files(&root.join("market_data/coinbase/events/AAVE-USD"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: MarketDefinition = segment_definition(&files[0]);
            let rows = segment_rows(&files[0]);
            assert_eq!(definition.instrument, "COINBASE.AAVEUSD");
            assert_eq!(definition.product_id, "AAVE-USD");
            assert_eq!(definition.base_increment, "0.001");
            assert_eq!(rows, 1, "the one snapshot");

            let packets = replay_recent(&root.join("market_data"), "COINBASE.AAVEUSD").unwrap();
            assert_eq!(packets.len(), 1, "the one snapshot");
            let error = replay_recent(&root.join("market_data"), "COINBASE.NOPEUSD").unwrap_err();
            assert!(
                format!("{error:#}").contains("no Coinbase market recorded under"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_product_the_venue_does_not_list_is_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "coinbase_unlisted",
        &["MON-USD", "NOPE-USD"],
        &[],
        |_| {
            let error = runtime.block_on(Config::from_env()).err().expect("refused");
            assert!(
                format!("{error:#}").contains("Coinbase lists no product NOPE-USD"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn the_recorded_instruments_file_lists_products_once() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "coinbase_twice",
        &["MON-USD", "MON-USD"],
        &[],
        |_| {
            let error = runtime.block_on(Config::from_env()).err().expect("refused");
            assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
        },
    );
    // An instrument ID is not a product entry.
    with_recorder_env(&runtime, "coinbase_ids", &["MON-USD"], &[], |root| {
        crate::test_env::write_recorded_instruments(root, &["COINBASE.MONUSD"]);
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("invalid"), "{error:#}");
    });
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "coinbase_reload",
        &["MON-USD", "BTC-USD"],
        &[],
        |_| {
            let config = runtime
                .block_on(Config::from_env())
                .expect("startup config");
            let symbols: Vec<&str> = config
                .markets
                .iter()
                .map(|market| market.symbol.as_str())
                .collect();
            assert_eq!(symbols, ["MONUSD", "BTCUSD"]);
            crate::archive_lock::claim(&config.data_dir).expect("startup claims the archive");
            runtime
                .block_on(Config::from_env())
                .expect("a config reload while this process holds the archive");
        },
    );
}

fn sample_events() -> Vec<CoinbaseEvent> {
    vec![
        CoinbaseEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            product_id: "MON-USD".to_string(),
            source_sequence: Some(42),
            payload: CoinbasePayload::Snapshot {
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
        CoinbaseEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            product_id: "MON-USD".to_string(),
            source_sequence: Some(42),
            payload: CoinbasePayload::L2Update {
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
        CoinbaseEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            product_id: "MON-USD".to_string(),
            source_sequence: Some(42),
            payload: CoinbasePayload::Trade {
                side: Side::Sell,
                price: 100.5,
                size: 1.5,
                trade_id: "t1".to_string(),
                extra: (),
            },
        },
    ]
}

#[test]
fn recorded_events_match_the_schema() {
    let schema = Schema::parse_str(include_str!("../schemas/coinbase_market_event.avsc")).unwrap();
    for (sequence_number, event) in sample_events().into_iter().enumerate() {
        let value = event.to_avro(sequence_number as i64);
        assert!(value.validate(&schema), "{value:?}");
    }
}

/// Book snapshots and updates older than `min_event_timestamp_ns` must not be
/// dropped, while stale trades older than the lookback are still filtered.
#[test]
fn book_messages_older_than_lookback_are_not_dropped() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let old_time = (chrono::Utc::now() - chrono::Duration::hours(1))
        .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let old_update_time = (chrono::Utc::now() - chrono::Duration::hours(1)
        + chrono::Duration::milliseconds(100))
    .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let old_snapshot = json!({
        "channel": "l2_data",
        "timestamp": old_time,
        "sequence_num": 1,
        "events": [{
            "type": "snapshot",
            "product_id": "AAVE-USD",
            "updates": [
                {"side": "bid", "event_time": old_time, "price_level": "101.5", "new_quantity": "2.25"},
                {"side": "offer", "event_time": old_time, "price_level": "101.75", "new_quantity": "1.5"}
            ]
        }]
    });
    let old_update = json!({
        "channel": "l2_data",
        "timestamp": old_update_time,
        "sequence_num": 2,
        "events": [{
            "type": "update",
            "product_id": "AAVE-USD",
            "updates": [
                {"side": "bid", "event_time": old_update_time, "price_level": "101.5", "new_quantity": "3.0"}
            ]
        }]
    });
    let stale_trade = json!({
        "channel": "market_trades",
        "timestamp": old_time,
        "sequence_num": 3,
        "events": [{
            "type": "update",
            "trades": [{
                "trade_id": "1",
                "product_id": "AAVE-USD",
                "price": "101.6",
                "size": "0.5",
                "side": "BUY",
                "time": old_time
            }]
        }]
    });
    let socket = runtime.block_on(scripted_socket(
        3,
        vec![old_snapshot, old_update, stale_trade],
    ));
    with_recorder_env(
        &runtime,
        "coinbase_lookback",
        &["AAVE-USD"],
        &[("COINBASE_WS_URL", Some(socket.url.as_str()))],
        |root| {
            record_one_snapshot(&runtime, root);
            let files = segment_files(&root.join("market_data/coinbase/events/AAVE-USD"));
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
                "book snapshot and update must be kept even when older than the lookback, while stale trade is dropped"
            );
        },
    );
}
