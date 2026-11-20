//! The Perpl recorder end to end against a fake chain: the host lists market
//! IDs, and the recorder names each perpetual and writes its definition into
//! every segment.
use super::*;
use crate::onchain::test_chain::{FakeChain, token, words};
use crate::test_env::{segment_definition, segment_files};
use algo_mm_core::InstrumentId;
use algo_mm_venues::evm::abi::uint_word;
use serde_json::{Value as JsonValue, json};

const AUSD: &str = "0x00000000efe302beaa2b3e6e1b18d08d69a9012a";
const FIRST_BLOCK: u64 = 1_000;
/// Minute-aligned, so the run closes whole one-minute windows.
const FIRST_TIMESTAMP_S: u64 = 1_786_633_560;
const LAST_BLOCK: u64 = FIRST_BLOCK + 130;

/// `getPerpetualInfo`'s return: the tuple's offset, its 30-word head (name
/// and symbol offsets, price and lot decimals, ..., the status at field 22),
/// then the two strings.
fn perpetual_info(symbol: &str, price_decimals: u128, lot_decimals: u128, status: u128) -> String {
    let string = |text: &str| {
        let mut padded = hex::encode(text);
        while padded.len() % 64 != 0 || padded.is_empty() {
            padded.push('0');
        }
        format!("{:064x}{padded}", text.len())
    };
    let name = string(&format!("{symbol} Perp"));
    let mut head = vec![0u128; 30];
    head[0] = 30 * 32;
    head[1] = 30 * 32 + name.len() as u128 / 2;
    head[2] = price_decimals;
    head[3] = lot_decimals;
    head[22] = status;
    let head: String = head.iter().map(|word| format!("{word:064x}")).collect();
    format!("0x{:064x}{head}{name}{}", 32, string(symbol))
}

fn fake_chain() -> String {
    let mut chain = FakeChain::new(FIRST_BLOCK, FIRST_TIMESTAMP_S, LAST_BLOCK + 10);
    let exchange = DEFAULT_INSTANCE_ADDRESS;
    chain.view(
        exchange,
        "getExchangeInfo()",
        &[],
        format!(
            "{}{:0>64}{:064x}",
            words(&[1, 1, 0, 6]),
            AUSD.trim_start_matches("0x"),
            0
        ),
    );
    token(&mut chain, AUSD, "AUSD", 6);
    // Market 32 is a paused listing of SOL, and market 33 a second live one.
    for (id, symbol, price, lot, status) in [
        (10, "MON", 6, 0, 4),
        (31, "SOL_v2", 3, 3, 4),
        (32, "SOL", 2, 3, 0),
        (33, "SOL_v3", 3, 3, 4),
        (120, "ARB", 5, 1, 4),
    ] {
        chain.view(
            exchange,
            "getPerpetualInfo(uint256)",
            &[uint_word(id)],
            perpetual_info(symbol, price, lot, status),
        );
    }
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
            ("PERPL_INSTANCE_ADDRESS", None),
            ("INSTANCE_ADDRESS", None),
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
            ("PERPL_SEED_FROM_CHAIN", Some("false")),
            ("ALLOW_EMPTY_BOOK_START", None),
        ],
        body,
    );
}

/// The host lists only market IDs; every segment of every stream carries the
/// definition, and a market no sidecar names replays by the
/// instrument ID that definition gives it.
#[test]
fn a_recording_carries_its_definitions_and_replays_by_them() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ids = [json!({"market_id": 31}), json!({"market_id": 120})];
    with_recorder_env("perpl_definition", &ids, |root| {
        runtime.block_on(run_from_env()).expect("the backfill runs");
        let market_data = root.join("market_data");
        for (id, instrument) in [(31, "PERPL.SOLAUSDP"), (120, "PERPL.ARBAUSDP")] {
            for stream in ["order_events", "orderbook_snapshots"] {
                let files = segment_files(&market_data_partition_root(&market_data, stream, id));
                assert!(!files.is_empty(), "{instrument} {stream}");
                for file in files {
                    let definition = segment_definition::<JsonValue>(&file);
                    assert_eq!(definition["instrument"], instrument);
                    assert_eq!(definition["market_id"], id);
                }
            }
        }
        let reader = crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
        let start_ns = FIRST_TIMESTAMP_S * 1_000_000_000;
        reader
            .load_packets(
                &InstrumentId::from("PERPL.ARBAUSDP"),
                start_ns + 1_000_000_000,
                start_ns + 59_000_000_000,
            )
            .expect("a recorded market replays from its segments alone");
        let error = reader
            .load_packets(
                &InstrumentId::from("PERPL.DOGEAUSDP"),
                start_ns,
                start_ns + 59_000_000_000,
            )
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("no Perpl market recorded under"),
            "{error:#}"
        );
    });
}

#[test]
fn unlisted_and_repeated_markets_are_refused_and_paused_ones_skipped() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        "perpl_unlisted",
        &[json!({"market_id": 10}), json!({"market_id": 999})],
        |_| {
            let error = runtime.block_on(run_from_env()).unwrap_err();
            assert!(
                format!("{error:#}").contains("Perpl lists no market 999"),
                "{error:#}"
            );
        },
    );
    with_recorder_env(
        "perpl_twice",
        &[json!({"market_id": 10}), json!({"market_id": 10})],
        |_| {
            let error = runtime.block_on(run_from_env()).unwrap_err();
            assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
        },
    );
    // A paused market is skipped, not fatal: the others still record.
    with_recorder_env(
        "perpl_paused",
        &[json!({"market_id": 31}), json!({"market_id": 32})],
        |_| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let ids: Vec<u64> = config.markets.iter().map(|market| market.id).collect();
            assert_eq!(ids, [31]);
        },
    );
    with_recorder_env("perpl_all_paused", &[json!({"market_id": 32})], |_| {
        let error = runtime.block_on(run_from_env()).unwrap_err();
        assert!(format!("{error:#}").contains("is paused"), "{error:#}");
    });
    with_recorder_env(
        "perpl_one_name",
        &[json!({"market_id": 31}), json!({"market_id": 33})],
        |_| {
            let error = runtime.block_on(run_from_env()).unwrap_err();
            assert!(
                format!("{error:#}").contains("markets 31 and 33 would both be PERPL.SOLAUSDP"),
                "{error:#}"
            );
        },
    );
    with_recorder_env("perpl_ids", &[json!("PERPL.MONAUSDP")], |_| {
        let error = runtime.block_on(run_from_env()).unwrap_err();
        assert!(format!("{error:#}").contains("invalid"), "{error:#}");
    });
}
