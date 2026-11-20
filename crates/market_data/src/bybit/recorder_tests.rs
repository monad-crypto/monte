//! The Bybit recorder end to end, against a fake `instruments-info` and
//! websockets.

use super::*;
use crate::test_env::{
    run_until_done, scripted_socket, segment_definition, segment_files, serve_json, silent_socket,
    with_recorder_env,
};
use std::sync::atomic::Ordering;

/// The documented `instruments-info` shapes, trimmed: `BTCUSDT` on spot and
/// linear, and `DOGEUSDT`, which no sidecar names, on linear. Bybit
/// refuses this machine, so these are not copied from live responses.
fn instruments_info(target: &str) -> (u16, JsonValue) {
    let Some(query) = target.strip_prefix("/v5/market/instruments-info?") else {
        return (404, json!({"retCode": 404}));
    };
    let (category, symbol) = query
        .split_once("&symbol=")
        .map(|(category, symbol)| (category.trim_start_matches("category="), symbol))
        .unwrap();
    let base = symbol.trim_end_matches("USDT");
    let listed = matches!(
        (category, symbol),
        ("spot", "BTCUSDT") | ("linear", "BTCUSDT") | ("linear", "DOGEUSDT")
    );
    let list = if listed {
        json!([{
            "symbol": symbol, "baseCoin": base, "quoteCoin": "USDT", "status": "Trading",
            "contractType": if category == "linear" { json!("LinearPerpetual") } else { json!(null) },
            "settleCoin": if category == "linear" { json!("USDT") } else { json!(null) },
            "priceFilter": {"tickSize": "0.00001"},
            "lotSizeFilter": {"basePrecision": "0.1", "qtyStep": "1"}
        }])
    } else {
        json!([])
    };
    (
        200,
        json!({"retCode": 0, "retMsg": "OK", "result": {"category": category, "list": list}}),
    )
}

fn entries(markets: &[(&str, &str)]) -> Vec<JsonValue> {
    markets
        .iter()
        .map(|(category, symbol)| json!({"category": category, "symbol": symbol}))
        .collect()
}

/// Run `body` with the fake `instruments-info`, `markets` recorded, the spot
/// and linear websockets at `spot_ws` and `linear_ws`, depth 1 only, and
/// `category` as `BYBIT_CATEGORY`.
fn with_bybit(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[(&str, &str)],
    (spot_ws, linear_ws): (&str, &str),
    category: Option<&str>,
    body: impl FnOnce(&std::path::Path),
) {
    let rest_url = runtime.block_on(serve_json(|target, _| instruments_info(target)));
    with_recorder_env(
        name,
        &entries(markets),
        &[
            ("BYBIT_REST_URL", Some(&rest_url)),
            ("BYBIT_SPOT_WS_URL", Some(spot_ws)),
            ("BYBIT_LINEAR_WS_URL", Some(linear_ws)),
            ("BYBIT_PERP_WS_URL", None),
            ("BYBIT_WS_URL", None),
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1")),
            ("BYBIT_CATEGORY", category),
        ],
        body,
    );
}

/// Spot's connection closing must end the process, not just spot's loop,
/// or linear keeps the process alive and spot goes unrecorded.
#[test]
fn a_close_frame_on_one_category_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, linear) =
        runtime.block_on(async { (scripted_socket(1, Vec::new()).await, silent_socket().await) });
    with_bybit(
        &runtime,
        "bybit_close",
        &[("spot", "BTCUSDT"), ("linear", "BTCUSDT")],
        (&spot.url, &linear.url),
        None,
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("closed");
            assert!(
                error
                    .to_string()
                    .contains("Bybit spot websocket closed by the venue"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_category_recorder_connects_and_claims_only_its_category() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, linear) =
        runtime.block_on(async { (scripted_socket(1, Vec::new()).await, silent_socket().await) });
    with_bybit(
        &runtime,
        "bybit_category",
        &[("spot", "BTCUSDT")],
        (&spot.url, &linear.url),
        Some("spot"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let connections = (
                spot.connections.load(Ordering::SeqCst),
                linear.connections.load(Ordering::SeqCst),
            );
            assert_eq!(connections, (1, 0), "linear is another unit's");
            let venue = root.join("market_data").join("bybit");
            assert!(venue.join("spot").join(".writer.lock").exists());
            assert!(!venue.join("linear").exists(), "nothing written for linear");
        },
    );
}

/// The host lists only category and symbol; the recorder names the market by
/// the checked-in rule and writes the definition it looked up into the
/// segment. A market with no sidecar then replays by that name.
#[test]
fn a_newly_listed_market_records_and_replays() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let book = json!({
        "topic": "orderbook.1.DOGEUSDT", "type": "snapshot", "ts": now_ms, "cts": now_ms,
        "data": {"s": "DOGEUSDT", "b": [["0.2", "5"]], "a": [["0.2001", "6"]], "u": 1, "seq": 1}
    });
    let linear = runtime.block_on(scripted_socket(1, vec![book]));
    with_bybit(
        &runtime,
        "bybit_definition",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", &linear.url),
        Some("perp"),
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("bybit/linear/events/DOGEUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: bybit::MarketDefinition = segment_definition(&files[0]);
            assert_eq!(definition.instrument, "BYBIT.DOGEUSDTP");
            assert_eq!(definition.category, bybit::Category::Linear);
            assert_eq!(definition.qty_step, "1");

            let reader = crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let packets = reader
                .load_packets(
                    &algo_mm_core::InstrumentId::from("BYBIT.DOGEUSDTP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap();
            assert_eq!(packets.len(), 1, "the one book");
        },
    );
}

#[test]
fn unlisted_repeated_and_other_category_entries_are_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (markets, category, error) in [
        (
            &[("spot", "DOGEUSDT")][..],
            None,
            "Bybit lists no spot symbol DOGEUSDT",
        ),
        (
            &[("linear", "BTCUSDT"), ("linear", "BTCUSDT")],
            None,
            "listed twice",
        ),
        (
            &[("linear", "BTCUSDT"), ("spot", "BTCUSDT")],
            Some("perp"),
            "BYBIT_CATEGORY=linear records no spot market BTCUSDT",
        ),
    ] {
        with_bybit(
            &runtime,
            "bybit_refused",
            markets,
            ("ws://unused", "ws://unused"),
            category,
            |_| {
                let refused = runtime.block_on(Config::from_env()).err().expect("refused");
                assert!(format!("{refused:#}").contains(error), "{refused:#}");
            },
        );
    }
    // Binance's perp category is not Bybit's.
    with_bybit(
        &runtime,
        "bybit_perp",
        &[("perp", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        None,
        |_| assert!(runtime.block_on(Config::from_env()).is_err()),
    );
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_bybit(
        &runtime,
        "bybit_reload",
        &[("spot", "BTCUSDT"), ("linear", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        None,
        |_| {
            let config = runtime.block_on(Config::from_env()).expect("startup");
            let names: Vec<&str> = config
                .markets
                .iter()
                .map(|market| market.instrument_symbol.as_str())
                .collect();
            assert_eq!(names, ["BTCUSDT", "BTCUSDTP"]);
            crate::archive_lock::claim(&config.data_dir).expect("startup claims the archive");
            runtime
                .block_on(Config::from_env())
                .expect("a config reload while this process holds the archive");
        },
    );
}
