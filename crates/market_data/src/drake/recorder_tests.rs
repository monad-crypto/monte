//! The Drake recorder end to end against a fake chain: the host lists market
//! IDs, and the recorder names each market and writes its definition into
//! every segment.
use super::*;
use crate::onchain::test_chain::{FakeChain, address, token, words};
use crate::test_env::{segment_definition, segment_files, write_recorded_instruments};
use algo_mm_core::InstrumentId;
use algo_mm_venues::evm::abi::uint_word;
use serde_json::{Value as JsonValue, json};

const FIRST_BLOCK: u64 = 1_000;
/// Minute-aligned, so the run closes whole one-minute windows.
const FIRST_TIMESTAMP_S: u64 = 1_786_633_560;
const LAST_BLOCK: u64 = FIRST_BLOCK + 130;
const WMON: &str = "0x3bd359c1119da7da1d913d1c4d2b7c461115433a";
const CBBTC: &str = "0xd18b7ec58cdf4876f6afebd3ed1730e4ce10414b";
const HYPE: &str = "0x4444000000000000000000000000000000000005";

fn instrument(base_token: &str) -> String {
    let mut words_hex = words(&[20, 1, 1, 1, 100, 1_000_000_000_000]);
    words_hex.push_str(address(base_token).trim_start_matches("0x"));
    words_hex.push_str(words(&[8; 9]).trim_start_matches("0x"));
    words_hex
}

fn fake_chain() -> String {
    let mut chain = FakeChain::new(FIRST_BLOCK, FIRST_TIMESTAMP_S, LAST_BLOCK + 10);
    for (id, base) in [(1u128, CBBTC), (4, WMON), (5, HYPE)] {
        chain.view(
            DEFAULT_PLATFORM_MANAGER_ADDRESS,
            "instrument(uint16)",
            &[uint_word(id)],
            instrument(base),
        );
        chain.view(
            DEFAULT_COMMON_HELPER_ADDRESS,
            "getOrderBookByInstId(uint256)",
            &[uint_word(id)],
            address(&format!("0x{:040x}", 0x0b0000 + id)),
        );
    }
    token(&mut chain, CBBTC, "cbBTC", 8);
    token(&mut chain, WMON, "WMON", 18);
    token(&mut chain, HYPE, "HYPE", 18);
    chain.serve()
}

fn with_recorder_env(name: &str, ids: &[JsonValue], body: impl FnOnce(&std::path::Path)) {
    let url = fake_chain();
    let start = FIRST_BLOCK.to_string();
    let end = LAST_BLOCK.to_string();
    crate::test_env::with_recorder_env(
        name,
        ids,
        &[
            ("DRAKE_PLATFORM_MANAGER_ADDRESS", None),
            ("PLATFORM_MANAGER_ADDRESS", None),
            ("DRAKE_COMMON_HELPER_ADDRESS", None),
            ("COMMON_HELPER_ADDRESS", None),
            ("RPC_URL", Some(&url)),
            ("HTTP_RPC_URL", None),
            ("RPC_WEBSOCKET_URL", Some("ws://127.0.0.1:1")),
            ("START_BLOCK", Some(&start)),
            ("END_BLOCK", Some(&end)),
            ("FOLLOW", None),
            ("SEGMENT_SECONDS", Some("60")),
            ("BATCH_BLOCKS", None),
            ("CLICKHOUSE_URL", None),
            ("WRITE_START_NS", None),
            ("WRITE_END_NS", None),
            ("DRAKE_SNAPSHOT_DEPTH", Some("0")),
            ("ALLOW_EMPTY_BOOK_START", None),
        ],
        body,
    );
}

/// The host lists only market IDs; every segment of every stream carries the
/// definition the recorder resolved.
#[test]
fn a_recording_carries_its_definitions() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ids = [json!({"market_id": 1}), json!({"market_id": 4})];
    with_recorder_env("drake_definition", &ids, |root| {
        runtime.block_on(run_from_env()).expect("the backfill runs");
        let market_data = root.join("market_data");
        for (id, instrument, token) in [(1, "DRAKE.BTCAUSDP", CBBTC), (4, "DRAKE.MONAUSDP", WMON)] {
            for stream in ["order_events", "orderbook_snapshots"] {
                let dir = market_data
                    .join(DRAKE_DATA_DIR_NAME)
                    .join(stream)
                    .join(id.to_string());
                let files = segment_files(&dir);
                assert!(!files.is_empty(), "{instrument} {stream}");
                for file in files {
                    let definition = segment_definition::<JsonValue>(&file);
                    assert_eq!(definition["instrument"], instrument);
                    assert_eq!(definition["market_id"], id);
                    assert_eq!(definition["base_token"], token);
                    assert_eq!(definition["size_scale"], "10000");
                }
            }
        }
        let reader = crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
        let start_ns = FIRST_TIMESTAMP_S * 1_000_000_000;
        reader
            .load_packets(
                &InstrumentId::from("DRAKE.MONAUSDP"),
                start_ns + 1_000_000_000,
                start_ns + 59_000_000_000,
            )
            .expect("the recorded market replays");
    });
}

/// A market ID the platform does not list, one whose asset this build cannot
/// name, and one listed twice are each refused.
#[test]
fn unlisted_unnamed_and_repeated_market_ids_are_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (name, ids, expected) in [
        (
            "drake_unlisted",
            vec![json!({"market_id": 1}), json!({"market_id": 6})],
            "Drake lists no market 6",
        ),
        (
            "drake_unnamed",
            vec![json!({"market_id": 5})],
            "add it to ASSETS",
        ),
        (
            "drake_twice",
            vec![json!({"market_id": 4}), json!({"market_id": 4})],
            "listed twice",
        ),
        ("drake_ids", vec![json!("DRAKE.MONAUSDP")], "invalid"),
    ] {
        with_recorder_env(name, &ids, |_| {
            let error = runtime.block_on(run_from_env()).unwrap_err();
            assert!(format!("{error:#}").contains(expected), "{error:#}");
        });
    }
}

/// The config watcher re-runs `Config::from_env` when the recorded
/// instruments file changes, so an added market ID is resolved and recorded.
#[test]
fn editing_the_recorded_instruments_file_resolves_the_new_market() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env("drake_reload", &[json!({"market_id": 1})], |root| {
        let symbols = || -> Vec<String> {
            runtime
                .block_on(Config::from_env())
                .unwrap()
                .markets
                .into_iter()
                .map(|market| market.symbol)
                .collect()
        };
        assert_eq!(symbols(), ["BTCAUSDP"]);
        write_recorded_instruments(root, &[json!({"market_id": 1}), json!({"market_id": 4})]);
        assert_eq!(symbols(), ["BTCAUSDP", "MONAUSDP"]);
    });
}
