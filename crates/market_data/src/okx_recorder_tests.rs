//! The OKX recorder end to end, against a fake instruments API and websocket.

use super::*;
use crate::test_env::{
    run_until_done, scripted_socket, segment_definition, segment_files, serve_json,
    with_recorder_env,
};
use std::sync::atomic::Ordering;

/// Rows trimmed from the live listings: two markets recorded before
/// definitions, one recorded since (`DOGE-USDT`), a made-up swap
/// `NOTLISTED-USDT-SWAP` that `instrument-metadata.json` has no entry for
/// (it lists every real one), and `ETH-USDT-SWAP` at a contract value
/// `instrument-metadata.json` does not hold.
fn instruments_response(target: &str) -> (u16, JsonValue) {
    let swap = |inst_id: &str, ccy: &str, ct_val: &str| {
        json!({
            "instType": "SWAP", "instId": inst_id, "baseCcy": "", "quoteCcy": "",
            "ctType": "linear", "ctVal": ct_val, "ctMult": "1", "ctValCcy": ccy,
            "settleCcy": "USDT", "tickSz": "0.00001", "lotSz": "1", "state": "live"
        })
    };
    let data = if target == "/api/v5/public/instruments?instType=SWAP" {
        json!([
            swap("BTC-USDT-SWAP", "BTC", "0.01"),
            swap("NOTLISTED-USDT-SWAP", "NOTLISTED", "1000"),
            swap("ETH-USDT-SWAP", "ETH", "1")
        ])
    } else if target == "/api/v5/public/instruments?instType=SPOT" {
        let spot = |inst_id: &str, base: &str| {
            json!({
                "instType": "SPOT", "instId": inst_id, "baseCcy": base, "quoteCcy": "USDT",
                "ctType": "", "ctVal": "", "ctMult": "", "ctValCcy": "", "settleCcy": "",
                "tickSz": "0.1", "lotSz": "0.00000001", "state": "live"
            })
        };
        json!([spot("BTC-USDT", "BTC"), spot("DOGE-USDT", "DOGE")])
    } else {
        return (404, json!({"code": "404", "msg": target}));
    };
    (200, json!({"code": "0", "msg": "", "data": data}))
}

fn entries(inst_ids: &[&str]) -> Vec<JsonValue> {
    inst_ids
        .iter()
        .map(|inst_id| json!({ "inst_id": inst_id }))
        .collect()
}

/// A `books` snapshot for `inst_id`, timestamped now.
fn book(inst_id: &str) -> JsonValue {
    json!({
        "arg": {"channel": "books", "instId": inst_id},
        "action": "snapshot",
        "data": [{
            "asks": [["0.2001", "3", "0", "1"]],
            "bids": [["0.2", "2", "0", "1"]],
            "ts": chrono::Utc::now().timestamp_millis().to_string(),
            "seqId": 7
        }]
    })
}

/// Run `body` with the fake instruments API, `inst_ids` recorded, the
/// websocket at `ws_url`, and `category` as `OKX_CATEGORY`.
fn with_okx(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    inst_ids: &[&str],
    ws_url: &str,
    category: Option<&str>,
    body: impl FnOnce(&std::path::Path),
) {
    with_okx_vars(runtime, name, inst_ids, ws_url, category, &[], body);
}

/// [`with_okx`], then `vars` set over its own.
pub(super) fn with_okx_vars(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    inst_ids: &[&str],
    ws_url: &str,
    category: Option<&str>,
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&std::path::Path),
) {
    let rest_url = runtime.block_on(serve_json(|target, _| instruments_response(target)));
    with_recorder_env(
        name,
        &entries(inst_ids),
        &[
            ("OKX_REST_URL", Some(rest_url.as_str())),
            ("OKX_WS_URL", Some(ws_url)),
            ("OKX_BOOK_CHANNEL", None),
            ("BOOK_CHANNEL", None),
            ("OKX_CATEGORY", category),
        ]
        .into_iter()
        .chain(vars.iter().copied())
        .collect::<Vec<_>>(),
        body,
    );
}

/// One category's connection closing must end the process, not just that
/// category's loop, or the other keeps the process alive.
#[test]
fn a_close_frame_on_one_category_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(scripted_socket(1, Vec::new()));
    with_okx(
        &runtime,
        "okx_close",
        &["BTC-USDT", "BTC-USDT-SWAP"],
        &socket.url,
        None,
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("closed");
            assert!(
                error.to_string().contains("websocket closed by the venue"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_category_recorder_connects_and_claims_only_its_category() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(scripted_socket(1, Vec::new()));
    with_okx(
        &runtime,
        "okx_category",
        &["BTC-USDT-SWAP"],
        &socket.url,
        Some("perp"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            assert_eq!(
                socket.connections.load(Ordering::SeqCst),
                1,
                "spot is another unit's"
            );
            let venue = root.join("market_data").join("okx");
            assert!(venue.join("swap").join(".writer.lock").exists());
            assert!(!venue.join("spot").exists(), "nothing written for spot");
        },
    );
}

/// The host lists only the instrument ID; the recorder names the market by
/// the checked-in rule and writes the definition it looked up into the
/// segment. The market then replays by that name with no sidecar, its sizes
/// scaled by its `instrument-metadata.json` entry: none for spot, which sizes
/// in the base, and the contract value for a swap.
#[test]
fn a_recorded_market_replays_by_its_name_in_base_units() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (inst_id, category, dir, instrument, sizes) in [
        ("DOGE-USDT", "spot", "spot", "OKX.DOGEUSDT", ("2.0", "3.0")),
        (
            "BTC-USDT-SWAP",
            "perp",
            "swap",
            "OKX.BTCUSDTP",
            ("0.02", "0.03"),
        ),
    ] {
        let socket = runtime.block_on(scripted_socket(1, vec![book(inst_id)]));
        with_okx(
            &runtime,
            "okx_definition",
            &[inst_id],
            &socket.url,
            Some(category),
            |root| {
                let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
                run_until_done(&runtime, run_from_env).expect_err("closed");
                let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

                let market_data = root.join("market_data");
                let files = segment_files(
                    &market_data
                        .join("okx")
                        .join(dir)
                        .join("events")
                        .join(inst_id),
                );
                assert_eq!(files.len(), 1, "{files:?}");
                let definition: okx::MarketDefinition = segment_definition(&files[0]);
                assert_eq!(definition.instrument, instrument);
                let reader = apache_avro::Reader::new(fs_file(&files[0])).unwrap();
                assert_eq!(reader.user_metadata()["instrument"], instrument.as_bytes());

                let reader =
                    crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
                let packets = reader
                    .load_packets(
                        &algo_mm_core::InstrumentId::from(instrument),
                        before_ns as u64,
                        after_ns as u64,
                    )
                    .unwrap();
                assert_eq!(packets.len(), 1, "the one book");
                let debug = format!("{:?}", packets[0]);
                // 2 and 3 of the base, or of contracts of 0.01 BTC.
                assert!(
                    debug.contains(sizes.0) && debug.contains(sizes.1),
                    "{instrument}: {debug}"
                );
            },
        );
    }
}

fn fs_file(path: &std::path::Path) -> std::fs::File {
    std::fs::File::open(path).unwrap()
}

#[test]
fn unlisted_repeated_and_other_category_entries_are_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (inst_ids, category, error) in [
        (
            &["BTC-USDT", "NOPE-USDT"][..],
            None,
            "OKX lists no SPOT instrument NOPE-USDT",
        ),
        (&["BTC-USDT", "BTC-USDT"], None, "listed twice"),
        // Replay and live consumers could not scale these swaps' sizes.
        (
            &["NOTLISTED-USDT-SWAP"],
            None,
            r#"add "OKX.NOTLISTEDUSDTP": {"quantity_multiplier": 1000}"#,
        ),
        (
            &["ETH-USDT-SWAP"],
            None,
            "contracts of 1 base units but instrument-metadata.json says 0.1",
        ),
        (
            &["BTC-USDT-SWAP", "BTC-USDT"],
            Some("perp"),
            "OKX_CATEGORY=swap records no spot",
        ),
    ] {
        with_okx(
            &runtime,
            "okx_refused",
            inst_ids,
            "ws://unused",
            category,
            |_| {
                let refused = runtime.block_on(Config::from_env()).err().expect("refused");
                assert!(format!("{refused:#}").contains(error), "{refused:#}");
            },
        );
    }
    // An instrument ID of ours is not an OKX instrument ID.
    with_okx(
        &runtime,
        "okx_ids",
        &["BTC-USDT"],
        "ws://unused",
        None,
        |root| {
            crate::test_env::write_recorded_instruments(root, &["OKX.BTCUSDT"]);
            assert!(runtime.block_on(Config::from_env()).is_err());
        },
    );
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_okx(
        &runtime,
        "okx_reload",
        &["BTC-USDT", "BTC-USDT-SWAP"],
        "ws://unused",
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

/// Book snapshots and updates older than `min_event_timestamp_ns` must not be
/// dropped, while stale trades older than the lookback are still filtered.
#[test]
fn book_messages_older_than_lookback_are_not_dropped() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let old_ms = (chrono::Utc::now().timestamp_millis() - 3_600_000).to_string();
    let old_update_ms = (chrono::Utc::now().timestamp_millis() - 3_599_900).to_string();
    let snapshot = json!({
        "arg": {"channel": "books", "instId": "BTC-USDT-SWAP"},
        "action": "snapshot",
        "data": [{
            "asks": [["50001", "3", "0", "1"]],
            "bids": [["50000", "2", "0", "1"]],
            "ts": old_ms,
            "seqId": 7
        }]
    });
    let update = json!({
        "arg": {"channel": "books", "instId": "BTC-USDT-SWAP"},
        "action": "update",
        "data": [{
            "asks": [],
            "bids": [["50000", "4", "0", "1"]],
            "ts": old_update_ms,
            "seqId": 8
        }]
    });
    let stale_trade = json!({
        "arg": {"channel": "trades", "instId": "BTC-USDT-SWAP"},
        "data": [{
            "instId": "BTC-USDT-SWAP",
            "tradeId": "1",
            "px": "50000.5",
            "sz": "1",
            "side": "buy",
            "ts": old_ms
        }]
    });
    let socket = runtime.block_on(scripted_socket(1, vec![snapshot, update, stale_trade]));
    with_okx(
        &runtime,
        "okx_lookback",
        &["BTC-USDT-SWAP"],
        &socket.url,
        Some("perp"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let files = segment_files(&root.join("market_data/okx/swap/events/BTC-USDT-SWAP"));
            assert_eq!(files.len(), 1, "{files:?}");
            let reader = apache_avro::Reader::new(fs_file(&files[0])).unwrap();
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
