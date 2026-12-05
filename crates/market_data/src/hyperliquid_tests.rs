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

/// The live stream carries exactly the updates replay builds from the
/// recording, `bbo` corrections included: a live book moves on every `bbo`
/// that moves a replayed one, not only on the ~5 s `l2Book` images.
#[test]
fn live_updates_are_what_replay_builds_from_the_recording() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "hyperliquid_live_bbo", &["MON"], &[], |root| {
        let config = runtime.block_on(Config::from_env()).unwrap();
        let market = config.markets[0].clone();
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../schemas/hyperliquid_market_event.avsc")).unwrap(),
        ));
        let mut recorder = MarketRuntime {
            instrument: market.instrument(),
            book: HyperliquidBookState::default(),
            live: LiveBatcher::new(
                BestEffortNatsPublisher::disabled(),
                LiveEnvelopeHeader::for_market("HYPERLIQUID", &market.symbol, None, "test"),
            ),
            writer: new_background(
                schema,
                Codec::Null,
                config.data_dir.clone(),
                &market,
                0,
                None,
            )
            .unwrap(),
            config: market.clone(),
        };

        let level = |price: f64, size: f64| HyperliquidLevel {
            price,
            size,
            num_orders: 1,
        };
        let start_ns = now_timestamp_ns().unwrap();
        let event = |offset_ms: i64, payload| HyperliquidEvent {
            timestamp_ns: start_ns,
            received_timestamp_ns: start_ns + offset_ms * 1_000_000,
            payload,
        };
        let events = [
            event(
                0,
                HyperliquidPayload::L2Book {
                    bids: vec![level(0.0094, 5000.0), level(0.009399, 7000.0)],
                    asks: vec![level(0.009402, 4000.0), level(0.009403, 9000.0)],
                },
            ),
            // The market moves up between images: the top bid and ask both
            // change, and the old asks below the new top ask leave the book.
            event(
                130,
                HyperliquidPayload::Bbo {
                    bid: Some(level(0.009403, 2000.0)),
                    ask: Some(level(0.009405, 3000.0)),
                },
            ),
            // Repeats the top: no change, so no update, but still an envelope.
            event(
                260,
                HyperliquidPayload::Bbo {
                    bid: Some(level(0.009403, 2000.0)),
                    ask: Some(level(0.009405, 3000.0)),
                },
            ),
            event(
                300,
                HyperliquidPayload::Trade {
                    side: Side::Buy,
                    price: 0.009405,
                    size: 1000.0,
                    hash: "0x1".to_owned(),
                    trade_id: "7".to_owned(),
                    users: Vec::new(),
                },
            ),
        ];

        let mut live = Vec::new();
        for event in events {
            let updates = recorder.live_updates(&event);
            live.push(
                updates
                    .into_iter()
                    .map(|update| match update {
                        LiveMarketDataUpdate::Update(update) => *update,
                        other => panic!("not a normalized update: {other:?}"),
                    })
                    .collect::<Vec<_>>(),
            );
            let sequence_number = recorder.live.sequence_for(event.received_timestamp_ns);
            recorder
                .writer
                .hold_with(event.received_timestamp_ns, move || {
                    event.to_avro(sequence_number)
                });
        }
        recorder.writer.close().unwrap();

        // The moving bbo reaches the live book; the repeat publishes nothing.
        assert_eq!(live.iter().map(Vec::len).collect::<Vec<_>>(), [1, 1, 0, 1]);
        let moved = live[1][0].as_book_snapshot().expect("a book snapshot");
        let prices = |levels: &[algo_mm_feed::FeedBookLevel]| {
            levels.iter().map(|level| level.price).collect::<Vec<_>>()
        };
        assert_eq!(prices(&moved.bids), [0.009403, 0.0094, 0.009399]);
        // Both old asks are better than the new top ask, so both leave.
        assert_eq!(prices(&moved.asks), [0.009405]);

        let reader =
            crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
        let replayed: Vec<_> = reader
            .load_packets(
                &market.instrument(),
                (start_ns - 1_000_000_000) as u64,
                (start_ns + 1_000_000_000) as u64,
            )
            .unwrap()
            .into_iter()
            .flat_map(|packet| packet.into_updates())
            .collect();
        assert_eq!(live.concat(), replayed);
    });
}

/// `l2Book` and `bbo` messages older than `min_event_timestamp_ns` must not be
/// dropped, while stale trades older than the lookback are still filtered.
#[test]
fn book_and_bbo_older_than_lookback_are_not_dropped() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let old_ms = chrono::Utc::now().timestamp_millis() - 3_600_000;
    let book = json!({
        "channel": "l2Book",
        "data": {
            "coin": "xyz:ANT",
            "time": old_ms,
            "levels": [
                [{"px": "101.5", "sz": "2.25", "n": 3}],
                [{"px": "101.75", "sz": "1.5", "n": 1}]
            ]
        }
    });
    let bbo = json!({
        "channel": "bbo",
        "data": {
            "coin": "xyz:ANT",
            "time": old_ms + 100,
            "bbo": [
                {"px": "101.55", "sz": "2.0", "n": 2},
                {"px": "101.75", "sz": "1.5", "n": 1}
            ]
        }
    });
    let stale_trade = json!({
        "channel": "trades",
        "data": [{
            "coin": "xyz:ANT",
            "side": "B",
            "px": "101.75",
            "sz": "0.5",
            "time": old_ms,
            "hash": "0xabc",
            "tid": 1,
            "users": ["0x1", "0x2"]
        }]
    });
    let socket = runtime.block_on(scripted_socket(3, vec![book, bbo, stale_trade]));
    with_recorder_env(
        &runtime,
        "hyperliquid_lookback",
        &["xyz:ANT"],
        &[("HYPERLIQUID_WS_URL", Some(socket.url.as_str()))],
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
            let files = segment_files(&root.join("market_data/hyperliquid/events/xyz:ANT"));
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
                vec!["L2Book".to_string(), "Bbo".to_string()],
                "l2Book and bbo must be kept even when older than the lookback, while stale trade is dropped"
            );
        },
    );
}
