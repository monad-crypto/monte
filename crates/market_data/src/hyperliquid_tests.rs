use super::*;
use crate::test_env::{scripted_socket, segment_files, serve_json, write_recorded_instruments};
use std::path::Path;

/// An info API serving trimmed live `spotMeta`, `meta`, and `meta` for `xyz`.
/// Returns its URL.
async fn fake_info() -> String {
    let url = serve_json(|_, request| (200, info_response(request))).await;
    format!("{url}/info")
}

fn info_response(request: &JsonValue) -> JsonValue {
    match (request["type"].as_str(), request["dex"].as_str()) {
        (Some("spotMeta"), _) => json!({
            "universe": [{"name": "@107", "tokens": [150, 0], "index": 107}],
            "tokens": [
                {"name": "USDC", "szDecimals": 8, "index": 0},
                {"name": "HYPE", "szDecimals": 2, "index": 150}
            ]
        }),
        (Some("meta"), None) => json!({
            "universe": [{"szDecimals": 0, "name": "MON"}],
            "collateralToken": 0
        }),
        (Some("meta"), Some("xyz")) => json!({
            "universe": [
                {"szDecimals": 2, "name": "xyz:ANT"},
                {"szDecimals": 3, "name": "xyz:TSLA"}
            ],
            "collateralToken": 0
        }),
        _ => json!(null),
    }
}

/// A websocket that reads `subscriptions` messages, sends one `l2Book` for
/// `coin` timestamped now, and closes.
async fn one_book_socket(coin: &str, subscriptions: usize) -> String {
    let book = json!({
        "channel": "l2Book",
        "data": {
            "coin": coin,
            "time": chrono::Utc::now().timestamp_millis(),
            "levels": [
                [{"px": "101.5", "sz": "2.25", "n": 3}],
                [{"px": "101.75", "sz": "1.5", "n": 1}]
            ]
        }
    });
    scripted_socket(subscriptions, vec![book]).await.url
}

/// Run `body` over a scratch root with the fake info API and `coins` as the
/// recorded instruments.
fn with_recorder_env(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    coins: &[&str],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let info_url = runtime.block_on(fake_info());
    let entries: Vec<JsonValue> = coins.iter().map(|coin| json!({"coin": coin})).collect();
    let mut all_vars = vec![
        ("HYPERLIQUID_INFO_URL", Some(info_url.as_str())),
        ("HYPERLIQUID_WS_URL", None),
    ];
    all_vars.extend_from_slice(vars);
    crate::test_env::with_recorder_env(name, &entries, &all_vars, body);
}

/// The host lists only the coin; the recorder names the market by the
/// checked-in rule and writes the definition it looked up into the segment.
#[test]
fn a_recording_carries_the_definition_it_looked_up() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ws_url = runtime.block_on(one_book_socket("xyz:ANT", 3));
    with_recorder_env(
        &runtime,
        "hyperliquid_definition",
        &["xyz:ANT"],
        &[("HYPERLIQUID_WS_URL", Some(ws_url.as_str()))],
        |root| {
            let result = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
            });
            let error = result
                .expect("the recorder ends")
                .expect_err("the venue closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );

            let files = segment_files(&root.join("market_data/hyperliquid/events/xyz:ANT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let reader = apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
            let metadata = reader.user_metadata();
            let definition: MarketDefinition =
                serde_json::from_slice(&metadata["market_definition"]).unwrap();
            assert_eq!(definition.instrument, "HYPERLIQUID.XYZ.ANTUSDCP");
            assert_eq!(definition.coin, "xyz:ANT");
            assert_eq!(definition.dex.as_deref(), Some("xyz"));
            assert_eq!(definition.sz_decimals, 2);
            assert_eq!(metadata["market_symbol"], b"XYZ.ANTUSDCP");
            assert_eq!(reader.count(), 1, "the one book");
        },
    );
}

#[test]
fn a_coin_the_venue_does_not_list_is_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "hyperliquid_unlisted",
        &["MON", "xyz:NOPE"],
        &[],
        |_| {
            let error = runtime.block_on(Config::from_env()).err().expect("refused");
            assert!(
                format!("{error:#}").contains("Hyperliquid lists no perp xyz:NOPE"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn the_recorded_instruments_file_lists_coins_once() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "hyperliquid_twice", &["MON", "MON"], &[], |_| {
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
    });
    // An instrument ID is not a coin.
    with_recorder_env(&runtime, "hyperliquid_ids", &["MON"], &[], |root| {
        // Overwrite the file the variable names with instrument IDs.
        write_recorded_instruments(root, &["HYPERLIQUID.MONUSDCP"]);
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
        "hyperliquid_reload",
        &["MON", "@107"],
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
            assert_eq!(symbols, ["MONUSDCP", "HYPEUSDC"]);
            crate::archive_lock::claim(&config.data_dir).expect("startup claims the archive");
            runtime
                .block_on(Config::from_env())
                .expect("a config reload while this process holds the archive");
        },
    );
}

/// A market no sidecar names replays by the instrument ID its
/// segments' definition gives it.
#[test]
fn a_newly_listed_market_replays_from_its_segments() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ws_url = runtime.block_on(one_book_socket("xyz:TSLA", 3));
    with_recorder_env(
        &runtime,
        "hyperliquid_replay",
        &["xyz:TSLA"],
        &[("HYPERLIQUID_WS_URL", Some(ws_url.as_str()))],
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            let result = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
            });
            result
                .expect("the recorder ends")
                .expect_err("the venue closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let packets = reader
                .load_packets(
                    &algo_mm_core::InstrumentId::from("HYPERLIQUID.XYZ.TSLAUSDCP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap();
            assert_eq!(packets.len(), 1, "the one book");
            let error = reader
                .load_packets(
                    &algo_mm_core::InstrumentId::from("HYPERLIQUID.NVDAUSDCPXYZ"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap_err();
            assert!(
                format!("{error:#}").contains("no Hyperliquid market recorded under"),
                "{error:#}"
            );
        },
    );
}
