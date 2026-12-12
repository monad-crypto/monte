//! The Binance recorder end to end, against a fake `exchangeInfo` and
//! websockets.

use super::*;
use crate::test_env::{
    batched_socket, run_until_done, scripted_socket, segment_definition, segment_files, serve_json,
    silent_socket, with_recorder_env,
};
use std::sync::atomic::Ordering;

/// The documented `exchangeInfo` shapes, trimmed: `BTCUSDT` on spot and
/// USD-M, and `DOGEUSDT`, which no sidecar names, on USD-M.
/// Binance refuses this machine, so these are not copied from live responses.
fn exchange_info(target: &str) -> (u16, JsonValue) {
    let symbol = |symbol: &str, base: &str| {
        json!({
            "symbol": symbol, "status": "TRADING", "baseAsset": base, "quoteAsset": "USDT",
            "contractType": "PERPETUAL", "marginAsset": "USDT",
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.00001"},
                {"filterType": "LOT_SIZE", "stepSize": "1"}
            ]
        })
    };
    if let Some(query) = target.strip_prefix("/api/v3/exchangeInfo?symbols=") {
        if query.contains("NOPE") {
            return (400, json!({"code": -1121, "msg": "Invalid symbol."}));
        }
        return (200, json!({"symbols": [symbol("BTCUSDT", "BTC")]}));
    }
    if target == "/fapi/v1/exchangeInfo" {
        return (
            200,
            json!({"symbols": [symbol("BTCUSDT", "BTC"), symbol("DOGEUSDT", "DOGE")]}),
        );
    }
    (404, json!({"msg": target}))
}

fn entries(markets: &[(&str, &str)]) -> Vec<JsonValue> {
    markets
        .iter()
        .map(|(category, symbol)| json!({"category": category, "symbol": symbol}))
        .collect()
}

/// Run `body` with the fake `exchangeInfo`, `markets` recorded, the spot and
/// USD-M websockets at `spot_ws` and `usdm_ws`, the partial book stream (no
/// REST depth snapshots), and `category` as `BINANCE_CATEGORY`.
fn with_binance(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[(&str, &str)],
    sockets: (&str, &str),
    category: Option<&str>,
    body: impl FnOnce(&std::path::Path),
) {
    with_binance_vars(runtime, name, markets, sockets, category, None, &[], body);
}

/// [`with_binance`], with REST also serving `depth` as every depth snapshot,
/// and then `vars` set over its own.
#[allow(clippy::too_many_arguments)]
pub(super) fn with_binance_vars(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[(&str, &str)],
    (spot_ws, usdm_ws): (&str, &str),
    category: Option<&str>,
    depth: Option<JsonValue>,
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&std::path::Path),
) {
    let rest_url = runtime.block_on(serve_json(move |target, _| match &depth {
        Some(depth) if target.contains("/depth?") => (200, depth.clone()),
        _ => exchange_info(target),
    }));
    with_recorder_env(
        name,
        &entries(markets),
        &[
            ("BINANCE_SPOT_REST_URL", Some(rest_url.as_str())),
            ("BINANCE_USDM_REST_URL", Some(rest_url.as_str())),
            ("BINANCE_SPOT_WS_URL", Some(spot_ws)),
            ("BINANCE_USDM_WS_URL", Some(usdm_ws)),
            ("BINANCE_PERP_WS_URL", None),
            ("BINANCE_WS_URL", None),
            ("BINANCE_BOOK_STREAM", Some("partial")),
            ("BINANCE_DEPTH_LEVELS", None),
            ("BINANCE_DEPTH_INTERVAL", None),
            ("BINANCE_RECORD_BOOK_TICKER", None),
            ("BINANCE_CATEGORY", category),
        ]
        .into_iter()
        .chain(vars.iter().copied())
        .collect::<Vec<_>>(),
        body,
    );
}

/// Spot's connection closing must end the process, not just spot's loop:
/// otherwise USD-M keeps the process alive, systemd never restarts it, and
/// spot is not recorded until someone notices.
#[test]
fn a_close_frame_on_one_category_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, usdm) =
        runtime.block_on(async { (scripted_socket(0, Vec::new()).await, silent_socket().await) });
    with_binance(
        &runtime,
        "binance_close",
        &[("spot", "BTCUSDT"), ("perp", "BTCUSDT")],
        (&spot.url, &usdm.url),
        None,
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("closed");
            assert!(
                error
                    .to_string()
                    .contains("Binance spot websocket closed by the venue"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_category_recorder_connects_and_claims_only_its_category() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, usdm) =
        runtime.block_on(async { (scripted_socket(0, Vec::new()).await, silent_socket().await) });
    with_binance(
        &runtime,
        "binance_category",
        &[("spot", "BTCUSDT")],
        (&spot.url, &usdm.url),
        Some("spot"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            assert_eq!(spot.connections.load(Ordering::SeqCst), 1);
            assert_eq!(
                usdm.connections.load(Ordering::SeqCst),
                0,
                "perp is another unit's"
            );
            let venue = root.join("market_data").join("binance");
            assert!(venue.join("spot").join(".writer.lock").exists());
            assert!(!venue.join("usdm").exists(), "nothing written for perp");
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
    let depth = json!({
        "stream": "dogeusdt@depth20@100ms",
        "data": {
            "e": "depthUpdate", "E": now_ms, "T": now_ms, "s": "DOGEUSDT",
            "U": 10, "u": 11, "pu": 9,
            "b": [["0.2", "5"]], "a": [["0.2001", "6"]]
        }
    });
    let usdm = runtime.block_on(scripted_socket(0, vec![depth]));
    with_binance(
        &runtime,
        "binance_definition",
        &[("perp", "DOGEUSDT")],
        ("ws://unused", &usdm.url),
        Some("perp"),
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("binance/usdm/events/DOGEUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: binance::MarketDefinition = segment_definition(&files[0]);
            assert_eq!(definition.instrument, "BINANCE.DOGEUSDTP");
            assert_eq!(definition.category, binance::Category::Perp);
            assert_eq!(definition.tick_size, "0.00001");

            let reader = crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let packets = reader
                .load_packets(
                    &monte_core::InstrumentId::from("BINANCE.DOGEUSDTP"),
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
        (&[("spot", "NOPEUSDT")][..], None, "Invalid symbol"),
        (
            &[("perp", "NOPEUSDT")],
            None,
            "Binance lists no perp symbol NOPEUSDT",
        ),
        (
            &[("perp", "BTCUSDT"), ("perp", "BTCUSDT")],
            None,
            "listed twice",
        ),
        (
            &[("spot", "BTCUSDT"), ("perp", "BTCUSDT")],
            Some("spot"),
            "BINANCE_CATEGORY=spot records no perp market BTCUSDT",
        ),
    ] {
        with_binance(
            &runtime,
            "binance_refused",
            markets,
            ("ws://unused", "ws://unused"),
            category,
            |_| {
                let refused = runtime.block_on(Config::from_env()).err().expect("refused");
                assert!(format!("{refused:#}").contains(error), "{refused:#}");
            },
        );
    }
    // An instrument ID is not a Binance market.
    with_binance(
        &runtime,
        "binance_ids",
        &[("spot", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        None,
        |root| {
            crate::test_env::write_recorded_instruments(root, &["BINANCE.BTCUSDT"]);
            assert!(runtime.block_on(Config::from_env()).is_err());
        },
    );
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_binance(
        &runtime,
        "binance_reload",
        &[("spot", "BTCUSDT"), ("perp", "BTCUSDT")],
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

/// Partial-depth book snapshots older than `min_event_timestamp_ns` must not
/// be dropped, while stale trades older than the lookback are still filtered.
#[test]
fn partial_depth_older_than_lookback_is_not_dropped() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let old_ms = chrono::Utc::now().timestamp_millis() - 3_600_000;
    let stale_depth = json!({
        "stream": "dogeusdt@depth20@100ms",
        "data": {
            "e": "depthUpdate",
            "E": old_ms,
            "T": old_ms,
            "s": "DOGEUSDT",
            "U": 10,
            "u": 11,
            "pu": 9,
            "b": [["0.2", "5"]],
            "a": [["0.2001", "6"]]
        }
    });
    let stale_trade = json!({
        "stream": "dogeusdt@trade",
        "data": {
            "e": "trade",
            "E": old_ms,
            "T": old_ms,
            "s": "DOGEUSDT",
            "t": 1,
            "p": "0.20005",
            "q": "10",
            "m": false,
            "X": "MARKET"
        }
    });
    let usdm = runtime.block_on(scripted_socket(0, vec![stale_depth, stale_trade]));
    with_binance(
        &runtime,
        "binance_lookback",
        &[("perp", "DOGEUSDT")],
        ("ws://unused", &usdm.url),
        Some("perp"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let files = segment_files(&root.join("market_data/binance/usdm/events/DOGEUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let reader = apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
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
                vec!["Snapshot".to_string()],
                "partial-depth snapshot must be kept even when older than the lookback, while stale trade is dropped"
            );
        },
    );
}

/// A connection that stops sending frames (including pongs to our pings),
/// without closing, ends the recorder within `SILENCE_LIMIT`.
#[test]
fn a_silent_connection_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let usdm = runtime.block_on(silent_socket());
    with_binance(
        &runtime,
        "binance_silent",
        &[("perp", "BTCUSDT")],
        ("ws://unused", &usdm.url),
        Some("perp"),
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("silent");
            assert!(
                error
                    .to_string()
                    .contains("Binance usdm websocket silent for"),
                "{error:#}"
            );
        },
    );
}

/// Captures `(subject, payload)` for every NATS `PUB` frame sent by a recorder.
fn capturing_nats_subjects() -> (String, std::sync::Arc<std::sync::Mutex<Vec<(String, Vec<u8>)>>>) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("nats://{}", listener.local_addr().unwrap());
    let messages = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = messages.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let kept = kept.clone();
            std::thread::spawn(move || {
                let Ok(mut writer) = stream.try_clone() else {
                    return;
                };
                if writer.write_all(b"INFO {}\r\n").is_err() || writer.flush().is_err() {
                    return;
                }
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                loop {
                    line.clear();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    if line.starts_with("PING")
                        && (writer.write_all(b"PONG\r\n").is_err() || writer.flush().is_err())
                    {
                        return;
                    }
                    let Some(rest) = line.strip_prefix("PUB ") else {
                        continue;
                    };
                    let parts: Vec<&str> = rest.split_whitespace().collect();
                    let Some(subject) = parts.first().map(|s| (*s).to_owned()) else {
                        continue;
                    };
                    let Ok(length) = parts.last().unwrap_or(&"").parse::<usize>() else {
                        return;
                    };
                    let mut payload = vec![0; length + 2];
                    if reader.read_exact(&mut payload).is_err() {
                        return;
                    }
                    payload.truncate(length);
                    kept.lock().unwrap().push((subject, payload));
                }
            });
        }
    });
    (url, messages)
}

#[test]
fn book_ticker_flag_controls_ws_url_and_rejects_invalid_values() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let symbols = vec!["BTCUSDT".to_owned()];

    // Default (unset) and explicit false keep the exact original stream list.
    for value in [None, Some("false"), Some("0")] {
        with_binance_vars(
            &runtime,
            "binance_bbo_off",
            &[("spot", "BTCUSDT")],
            ("ws://spot.local", "ws://usdm.local"),
            Some("spot"),
            None,
            &[
                ("BINANCE_BOOK_STREAM", Some("diff")),
                ("BINANCE_RECORD_BOOK_TICKER", value),
            ],
            |_| {
                let config = runtime.block_on(Config::from_env()).unwrap();
                assert!(!config.record_book_ticker);
                assert_eq!(
                    config.ws_url_for(BinanceCategory::Spot, &symbols).unwrap(),
                    "ws://spot.local/stream?streams=btcusdt@depth@100ms/btcusdt@trade"
                );
            },
        );
    }

    // Opt-in `true` / `1` adds `<symbol>@bookTicker`.
    for value in ["true", "1"] {
        with_binance_vars(
            &runtime,
            "binance_bbo_on",
            &[("perp", "BTCUSDT")],
            ("ws://spot.local", "ws://usdm.local"),
            Some("perp"),
            None,
            &[
                ("BINANCE_BOOK_STREAM", Some("diff")),
                ("BINANCE_RECORD_BOOK_TICKER", Some(value)),
            ],
            |_| {
                let config = runtime.block_on(Config::from_env()).unwrap();
                assert!(config.record_book_ticker);
                assert_eq!(
                    config.ws_url_for(BinanceCategory::Usdm, &symbols).unwrap(),
                    "ws://usdm.local/stream?streams=btcusdt@depth@100ms/btcusdt@trade/btcusdt@bookTicker"
                );
            },
        );
    }

    // Invalid flag values are rejected cleanly.
    with_binance_vars(
        &runtime,
        "binance_bbo_invalid",
        &[("spot", "BTCUSDT")],
        ("ws://spot.local", "ws://usdm.local"),
        Some("spot"),
        None,
        &[("BINANCE_RECORD_BOOK_TICKER", Some("maybe"))],
        |_| {
            let error = runtime.block_on(Config::from_env()).err().expect("rejected");
            assert!(
                error.to_string().contains("BINANCE_RECORD_BOOK_TICKER"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn book_ticker_publishes_bbo_channel_without_touching_default_or_archive() {
    use crate::live_consume::parse_market_data_envelope;
    use monte_core::InstrumentId;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();

    let spot_messages = vec![
        json!({
            "stream": "btcusdt@depth20@100ms",
            "data": {
                "lastUpdateId": 100,
                "bids": [["65000.0", "1.5"]],
                "asks": [["65001.0", "2.0"]]
            }
        }),
        // Valid Spot bookTicker (no e/E/T)
        json!({
            "stream": "btcusdt@bookTicker",
            "data": {
                "u": 101,
                "s": "BTCUSDT",
                "b": "65000.5",
                "B": "3.0",
                "a": "65000.8",
                "A": "4.0"
            }
        }),
        // Crossed tick must be rejected without poisoning default or closing ws
        json!({
            "stream": "btcusdt@bookTicker",
            "data": {
                "u": 102,
                "s": "BTCUSDT",
                "b": "65002.0",
                "B": "1.0",
                "a": "65001.0",
                "A": "1.0"
            }
        }),
        // Zero quantity tick must be rejected
        json!({
            "stream": "btcusdt@bookTicker",
            "data": {
                "u": 103,
                "s": "BTCUSDT",
                "b": "65000.5",
                "B": "0",
                "a": "65000.8",
                "A": "1.0"
            }
        }),
    ];

    let usdm_messages = vec![
        json!({
            "stream": "btcusdt@depth20@100ms",
            "data": {
                "e": "depthUpdate",
                "E": now_ms,
                "T": now_ms,
                "s": "BTCUSDT",
                "U": 10,
                "u": 11,
                "pu": 9,
                "b": [["64999.0", "5.0"]],
                "a": [["65000.0", "6.0"]]
            }
        }),
        // Valid USD-M bookTicker (with e, ps, T, E, st)
        json!({
            "stream": "btcusdt@bookTicker",
            "data": {
                "e": "bookTicker",
                "u": 202,
                "s": "BTCUSDT",
                "ps": "BTCUSDT",
                "b": "64999.5",
                "B": "7.0",
                "a": "64999.9",
                "A": "8.0",
                "T": now_ms,
                "E": now_ms,
                "st": 1
            }
        }),
    ];

    // Verify Spot `.bbo` emission & archive isolation.
    let (nats_url, captured) = capturing_nats_subjects();
    let spot_url = runtime.block_on(batched_socket(0, vec![spot_messages.clone()]));
    with_binance_vars(
        &runtime,
        "binance_spot_bbo",
        &[("spot", "BTCUSDT")],
        (&spot_url, "ws://unused"),
        Some("spot"),
        None,
        &[
            ("BINANCE_RECORD_BOOK_TICKER", Some("true")),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        ],
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            // Wait briefly for the async NATS publisher thread to flush.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while std::time::Instant::now() < deadline {
                let count = captured
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(s, _)| s == "md.binance.btcusdt.bbo" || s == "md.binance.btcusdt.default")
                    .count();
                if count >= 2 {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            let msgs = captured.lock().unwrap().clone();
            let bbo: Vec<_> = msgs
                .iter()
                .filter(|(s, _)| s == "md.binance.btcusdt.bbo")
                .collect();
            let default_msgs: Vec<_> = msgs
                .iter()
                .filter(|(s, _)| s == "md.binance.btcusdt.default")
                .collect();
            assert_eq!(bbo.len(), 1, "only the valid bookTicker tick should publish: {msgs:?}");
            assert_eq!(default_msgs.len(), 1, "default channel should have only the depth snapshot");

            let raw_bbo: JsonValue = serde_json::from_slice(&bbo[0].1).unwrap();
            assert_eq!(raw_bbo["source"]["source_sequence"], json!(101));
            let parsed_bbo = parse_market_data_envelope(&bbo[0].1).unwrap().unwrap();
            assert_eq!(parsed_bbo.meta.instrument, InstrumentId::from("BINANCE.BTCUSDT"));
            assert_eq!(parsed_bbo.meta.channel, "bbo");
            assert_eq!(parsed_bbo.meta.publisher_sequence, Some(0));
            let snap = parsed_bbo.packet.unwrap().updates()[0]
                .as_book_snapshot()
                .unwrap()
                .clone();
            assert_eq!(snap.bids.len(), 1);
            assert_eq!(snap.asks.len(), 1);
            assert_eq!(snap.bids[0].price, 65_000.5);
            assert_eq!(snap.bids[0].quantity(), 3.0);
            assert_eq!(snap.asks[0].price, 65_000.8);
            assert_eq!(snap.asks[0].quantity(), 4.0);

            // Avro archive contains only the 1 depth snapshot row (no bookTicker rows).
            let files = segment_files(&root.join("market_data/binance/spot/events/BTCUSDT"));
            assert_eq!(files.len(), 1);
            let rows: Vec<_> = apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap())
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(rows.len(), 1, "bookTicker must not write to the default Avro archive");
        },
    );

    // Verify USD-M `.bbo` emission (`md.binance.btcusdtp.bbo`).
    let (nats_url, captured) = capturing_nats_subjects();
    let usdm_url = runtime.block_on(batched_socket(0, vec![usdm_messages]));
    with_binance_vars(
        &runtime,
        "binance_usdm_bbo",
        &[("perp", "BTCUSDT")],
        ("ws://unused", &usdm_url),
        Some("perp"),
        None,
        &[
            ("BINANCE_RECORD_BOOK_TICKER", Some("1")),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        ],
        |_| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while std::time::Instant::now() < deadline {
                let count = captured
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(s, _)| s == "md.binance.btcusdtp.bbo" || s == "md.binance.btcusdtp.default")
                    .count();
                if count >= 2 {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            let msgs = captured.lock().unwrap().clone();
            let bbo: Vec<_> = msgs
                .iter()
                .filter(|(s, _)| s == "md.binance.btcusdtp.bbo")
                .collect();
            assert_eq!(bbo.len(), 1, "{msgs:?}");
            let parsed = parse_market_data_envelope(&bbo[0].1).unwrap().unwrap();
            assert_eq!(parsed.meta.instrument, InstrumentId::from("BINANCE.BTCUSDTP"));
            assert_eq!(parsed.meta.channel, "bbo");
            let snap = parsed.packet.unwrap().updates()[0]
                .as_book_snapshot()
                .unwrap()
                .clone();
            assert_eq!(snap.bids[0].price, 64_999.5);
            assert_eq!(snap.asks[0].price, 64_999.9);
        },
    );

    // Verify default (`BINANCE_RECORD_BOOK_TICKER` unset/false) emits zero `.bbo`
    // envelopes and leaves the `default` channel untouched.
    let (nats_url, captured) = capturing_nats_subjects();
    let spot_off_url = runtime.block_on(batched_socket(0, vec![spot_messages]));
    with_binance_vars(
        &runtime,
        "binance_spot_bbo_disabled",
        &[("spot", "BTCUSDT")],
        (&spot_off_url, "ws://unused"),
        Some("spot"),
        None,
        &[
            ("BINANCE_RECORD_BOOK_TICKER", None),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        ],
        |_| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while std::time::Instant::now() < deadline {
                let count = captured
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(s, _)| s == "md.binance.btcusdt.default")
                    .count();
                if count >= 1 {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
            let msgs = captured.lock().unwrap().clone();
            assert!(
                msgs.iter().all(|(s, _)| s != "md.binance.btcusdt.bbo"),
                "disabled flag must not publish on .bbo: {msgs:?}"
            );
            assert_eq!(
                msgs.iter()
                    .filter(|(s, _)| s == "md.binance.btcusdt.default")
                    .count(),
                1
            );
        },
    );
}

#[test]
fn refresh_config_is_add_only_and_toggles_book_ticker_with_fresh_session() {
    use futures_util::sink;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_binance_vars(
        &runtime,
        "binance_refresh_bbo",
        &[("perp", "BTCUSDT")],
        ("ws://unused", "ws://usdm.local"),
        Some("perp"),
        None,
        &[("BINANCE_RECORD_BOOK_TICKER", Some("false"))],
        |root| {
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc")).unwrap(),
            ));
            let initial_config = runtime.block_on(Config::from_env()).unwrap();
            assert!(!initial_config.record_book_ticker);
            let mut apps = CategoryApp::from_config(initial_config.clone(), schema).unwrap();
            assert_eq!(apps.len(), 1);
            let mut app = apps.pop().unwrap();
            assert!(app.markets["BTCUSDT"].bbo_live.is_none());
            let initial_bbo_session = app.bbo_publisher_session_id.clone();

            let sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::<JsonValue>::new()));
            let sent_sink = sent.clone();
            let mut ws_sink = Box::pin(sink::unfold((), move |(), msg: Message| {
                let sent_sink = sent_sink.clone();
                async move {
                    if let Message::Text(text) = msg {
                        sent_sink
                            .lock()
                            .unwrap()
                            .push(serde_json::from_str(&text).unwrap());
                    }
                    Ok::<(), WsError>(())
                }
            }));

            // 1. Enable bookTicker and hot-add DOGEUSDT.
            std::thread::sleep(std::time::Duration::from_millis(2));
            crate::test_env::write_recorded_instruments(
                root,
                &entries(&[("perp", "BTCUSDT"), ("perp", "DOGEUSDT")]),
            );
            let mut enabled_config = runtime.block_on(Config::from_env()).unwrap();
            enabled_config.record_book_ticker = true;
            runtime
                .block_on(app.refresh_config(&mut ws_sink, enabled_config))
                .unwrap();

            assert!(app.record_book_ticker);
            assert_ne!(
                app.bbo_publisher_session_id, initial_bbo_session,
                "enabling bookTicker must rotate bbo_publisher_session_id"
            );
            let first_bbo_session = app.bbo_publisher_session_id.clone();
            assert_eq!(
                app.markets["BTCUSDT"].bbo_live.as_ref().unwrap().subject(),
                "md.binance.btcusdtp.bbo"
            );
            assert_eq!(
                app.markets["DOGEUSDT"].bbo_live.as_ref().unwrap().subject(),
                "md.binance.dogeusdtp.bbo"
            );
            {
                let frames = sent.lock().unwrap();
                assert_eq!(frames.len(), 2, "{frames:?}");
                assert_eq!(frames[0]["method"], "SUBSCRIBE");
                assert_eq!(frames[0]["params"], json!(["btcusdt@bookTicker"]));
                assert_eq!(frames[1]["method"], "SUBSCRIBE");
                assert_eq!(
                    frames[1]["params"],
                    json!([
                        "dogeusdt@depth20@100ms",
                        "dogeusdt@trade",
                        "dogeusdt@bookTicker"
                    ])
                );
            }
            sent.lock().unwrap().clear();

            // Advance DOGEUSDT's default-channel publisher sequence so we can verify
            // hot-reload never removes the market or resets its sequence.
            let now_ms = chrono::Utc::now().timestamp_millis();
            let doge_depth = json!({
                "stream": "dogeusdt@depth20@100ms",
                "data": {
                    "e": "depthUpdate",
                    "E": now_ms,
                    "T": now_ms,
                    "s": "DOGEUSDT",
                    "U": 10,
                    "u": 11,
                    "pu": 9,
                    "b": [["0.2", "5"]],
                    "a": [["0.2001", "6"]]
                }
            })
            .to_string();
            app.handle_text(&doge_depth, now_ms * 1_000_000).unwrap();
            app.flush_live().unwrap();
            assert_eq!(app.markets["DOGEUSDT"].live.sequences_taken(), 1);

            // 2. Omit DOGEUSDT from refreshed config and disable bookTicker:
            // market hot-reload is add-only, so DOGEUSDT keeps running and keeps
            // its sequence while `@bookTicker` unsubscribes cleanly.
            crate::test_env::write_recorded_instruments(root, &entries(&[("perp", "BTCUSDT")]));
            let mut disabled_config = runtime.block_on(Config::from_env()).unwrap();
            disabled_config.record_book_ticker = false;
            runtime
                .block_on(app.refresh_config(&mut ws_sink, disabled_config))
                .unwrap();

            assert!(!app.record_book_ticker);
            assert!(
                app.markets.contains_key("DOGEUSDT"),
                "omitting a symbol on refresh must not hot-remove an existing market"
            );
            assert_eq!(
                app.markets["DOGEUSDT"].live.sequences_taken(),
                1,
                "existing market sequence must not reset on refresh"
            );
            assert!(app.markets["BTCUSDT"].bbo_live.is_none());
            assert!(app.markets["DOGEUSDT"].bbo_live.is_none());
            {
                let frames = sent.lock().unwrap();
                assert_eq!(frames.len(), 1, "{frames:?}");
                assert_eq!(frames[0]["method"], "UNSUBSCRIBE");
                assert_eq!(
                    frames[0]["params"],
                    json!(["btcusdt@bookTicker", "dogeusdt@bookTicker"])
                );
            }
            sent.lock().unwrap().clear();

            // 3. Re-list DOGEUSDT and re-enable bookTicker: DOGEUSDT keeps its
            // existing default sequence (no duplicate subscribe or sequence reset),
            // and `@bookTicker` re-subscribes under a fresh bbo_publisher_session_id.
            std::thread::sleep(std::time::Duration::from_millis(2));
            crate::test_env::write_recorded_instruments(
                root,
                &entries(&[("perp", "BTCUSDT"), ("perp", "DOGEUSDT")]),
            );
            let mut reenabled_config = runtime.block_on(Config::from_env()).unwrap();
            reenabled_config.record_book_ticker = true;
            runtime
                .block_on(app.refresh_config(&mut ws_sink, reenabled_config))
                .unwrap();

            assert!(app.record_book_ticker);
            assert_ne!(
                app.bbo_publisher_session_id, first_bbo_session,
                "re-enabling bookTicker must mint a fresh bbo_publisher_session_id"
            );
            assert_eq!(app.markets["DOGEUSDT"].live.sequences_taken(), 1);
            assert_eq!(
                app.markets["BTCUSDT"].bbo_live.as_ref().unwrap().subject(),
                "md.binance.btcusdtp.bbo"
            );
            assert_eq!(
                app.markets["DOGEUSDT"].bbo_live.as_ref().unwrap().subject(),
                "md.binance.dogeusdtp.bbo"
            );
            {
                let frames = sent.lock().unwrap();
                assert_eq!(frames.len(), 1, "{frames:?}");
                assert_eq!(frames[0]["method"], "SUBSCRIBE");
                assert_eq!(
                    frames[0]["params"],
                    json!(["btcusdt@bookTicker", "dogeusdt@bookTicker"])
                );
            }

            // Control ack from Binance after SUBSCRIBE/UNSUBSCRIBE is ignored cleanly.
            app.handle_text(r#"{"result":null,"id":1}"#, 1_000).unwrap();
            app.close_writers().unwrap();
        },
    );
}

#[test]
fn book_ticker_audits_unknown_fields_once_per_session() {
    use futures_util::sink;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_binance_vars(
        &runtime,
        "binance_bbo_unknown_fields_once",
        &[("perp", "BTCUSDT")],
        ("ws://unused", "ws://usdm.local"),
        Some("perp"),
        None,
        &[("BINANCE_RECORD_BOOK_TICKER", Some("true"))],
        |_| {
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc")).unwrap(),
            ));
            let config = runtime.block_on(Config::from_env()).unwrap();
            let mut app = CategoryApp::from_config(config.clone(), schema)
                .unwrap()
                .pop()
                .unwrap();
            assert!(!app.checked_book_ticker_fields);

            let now_ms = chrono::Utc::now().timestamp_millis();
            let first_tick = json!({
                "stream": "btcusdt@bookTicker",
                "data": {
                    "e": "bookTicker",
                    "u": 1,
                    "s": "BTCUSDT",
                    "b": "65000.0",
                    "B": "1.0",
                    "a": "65001.0",
                    "A": "2.0",
                    "T": now_ms,
                    "E": now_ms,
                    "first_extra": 42
                }
            })
            .to_string();
            app.handle_text(&first_tick, now_ms * 1_000_000).unwrap();
            app.flush_live().unwrap();

            assert!(app.checked_book_ticker_fields);
            assert!(
                app.reported_unknown_fields
                    .contains("usdm/bookTicker/first_extra"),
                "{:?}",
                app.reported_unknown_fields
            );
            assert_eq!(
                app.markets["BTCUSDT"]
                    .bbo_live
                    .as_ref()
                    .unwrap()
                    .sequences_taken(),
                1
            );

            // Subsequent ticks skip the second JSON pass while continuing to publish.
            let second_tick = json!({
                "stream": "btcusdt@bookTicker",
                "data": {
                    "e": "bookTicker",
                    "u": 2,
                    "s": "BTCUSDT",
                    "b": "65000.5",
                    "B": "1.5",
                    "a": "65001.5",
                    "A": "2.5",
                    "T": now_ms + 1,
                    "E": now_ms + 1,
                    "second_extra": 99
                }
            })
            .to_string();
            app.handle_text(&second_tick, (now_ms + 1) * 1_000_000)
                .unwrap();
            app.flush_live().unwrap();

            assert!(
                !app.reported_unknown_fields
                    .contains("usdm/bookTicker/second_extra"),
                "subsequent bookTicker ticks should not re-scan unknown fields: {:?}",
                app.reported_unknown_fields
            );
            assert_eq!(
                app.markets["BTCUSDT"]
                    .bbo_live
                    .as_ref()
                    .unwrap()
                    .sequences_taken(),
                2
            );

            // Re-enabling bookTicker starts a fresh session and re-arms the check.
            let mut ws_sink = Box::pin(sink::drain::<Message>().sink_map_err(|never| match never {}));
            let mut disabled = config.clone();
            disabled.record_book_ticker = false;
            runtime
                .block_on(app.refresh_config(&mut ws_sink, disabled))
                .unwrap();
            runtime
                .block_on(app.refresh_config(&mut ws_sink, config))
                .unwrap();
            assert!(!app.checked_book_ticker_fields);

            app.handle_text(&second_tick, (now_ms + 2) * 1_000_000)
                .unwrap();
            app.flush_live().unwrap();
            assert!(app.checked_book_ticker_fields);
            assert!(
                app.reported_unknown_fields
                    .contains("usdm/bookTicker/second_extra"),
                "{:?}",
                app.reported_unknown_fields
            );

            app.close_writers().unwrap();
        },
    );
}


