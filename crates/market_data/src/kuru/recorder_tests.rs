//! The KURU recorder end to end against a fake chain: the host lists market
//! addresses, and the recorder names each market and writes its definition
//! into every segment.
use super::*;
use crate::onchain::test_chain::{FakeChain, address, token, words};
use crate::test_env::{segment_definition, segment_files};
use algo_mm_core::InstrumentId;
use serde_json::{Value as JsonValue, json};
use std::path::Path;

const MON_USDC: &str = "0x065c9d28e428a0db40191a54d33d5b7c71a9c394";
/// A market no checked-in config lists.
const FOO_USDC: &str = "0x1111111111111111111111111111111111111111";
/// A second market whose tokens give it the same name.
const FOO_USDC_AGAIN: &str = "0x3333333333333333333333333333333333333333";
const FOO: &str = "0x2222222222222222222222222222222222222222";
const USDC: &str = "0x754704bc059f8c67012fed69bc8a327a5aafb603";
const FIRST_BLOCK: u64 = 1_000;
/// Minute-aligned, so the run closes whole one-minute windows.
const FIRST_TIMESTAMP_S: u64 = 1_786_633_560;
const LAST_BLOCK: u64 = FIRST_BLOCK + 130;

/// `getMarketParams()` for a market of `base`, quoted in USDC.
fn market(chain: &mut FakeChain, market: &str, base: &str, base_decimals: u128) {
    let mut result = words(&[100_000_000, 10_000_000_000]);
    result.push_str(address(base).trim_start_matches("0x"));
    result.push_str(words(&[base_decimals]).trim_start_matches("0x"));
    result.push_str(address(USDC).trim_start_matches("0x"));
    result.push_str(words(&[6, 100, 1, 1 << 90, 0, 0]).trim_start_matches("0x"));
    chain.view(market, "getMarketParams()", &[], result);
}

fn fake_chain() -> String {
    let mut chain = FakeChain::new(FIRST_BLOCK, FIRST_TIMESTAMP_S, LAST_BLOCK + 10);
    market(&mut chain, MON_USDC, &"0".repeat(40), 18);
    market(&mut chain, FOO_USDC, FOO, 18);
    market(&mut chain, FOO_USDC_AGAIN, FOO, 18);
    token(&mut chain, USDC, "USDC", 6);
    token(&mut chain, FOO, "FOO", 18);
    chain.serve()
}

/// Run `body` over a scratch root with the fake chain and `entries` as the
/// recorded instruments, set up for a bounded backfill.
fn with_recorder_env(name: &str, entries: &[JsonValue], body: impl FnOnce(&Path)) {
    let url = fake_chain();
    let start = FIRST_BLOCK.to_string();
    let end = LAST_BLOCK.to_string();
    crate::test_env::with_recorder_env(
        name,
        entries,
        &[
            ("RPC_URL", Some(&url)),
            ("HTTP_RPC_URL", None),
            ("RPC_WEBSOCKET_URL", Some("ws://127.0.0.1:1")),
            ("WS_RPC_URL", None),
            ("START_BLOCK", Some(&start)),
            ("END_BLOCK", Some(&end)),
            ("FOLLOW", None),
            ("WRITE_START_NS", None),
            ("WRITE_END_NS", None),
            ("SEGMENT_SECONDS", Some("60")),
            ("BATCH_BLOCKS", None),
            ("CLICKHOUSE_URL", Some("")),
        ],
        body,
    );
}

fn entry(market_address: &str) -> JsonValue {
    json!({ "market_address": market_address })
}

/// The host lists only addresses; every segment of every stream carries the
/// definition the recorder resolved, and a market with no sidecar
/// replays by the instrument ID that definition gives it.
#[test]
fn a_recording_carries_its_definitions_and_replays_without_a_sidecar() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        "kuru_definition",
        &[entry(MON_USDC), entry(FOO_USDC)],
        |root| {
            runtime.block_on(run_from_env()).expect("the backfill runs");
            let market_data = root.join("market_data");
            for (address, instrument) in [(MON_USDC, "KURU.MONUSDC"), (FOO_USDC, "KURU.FOOUSDC")] {
                for stream in ["incremental", "snapshot"] {
                    let files = segment_files(&market_data.join("kuru").join(stream).join(address));
                    assert!(!files.is_empty(), "{instrument} {stream}");
                    for file in files {
                        let definition = segment_definition::<JsonValue>(&file);
                        assert_eq!(definition["instrument"], instrument);
                        assert_eq!(definition["market_address"], address);
                        assert_eq!(definition["size_precision"], "10000000000");
                    }
                }
            }

            let reader = crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let start_ns = FIRST_TIMESTAMP_S * 1_000_000_000;
            reader
                .load_packets(
                    &InstrumentId::from("KURU.FOOUSDC"),
                    start_ns + 1_000_000_000,
                    start_ns + 59_000_000_000,
                )
                .expect("a recorded market replays without a sidecar");
            let error = reader
                .load_packets(
                    &InstrumentId::from("KURU.BARUSDC"),
                    start_ns,
                    start_ns + 59_000_000_000,
                )
                .unwrap_err();
            assert!(
                format!("{error:#}").contains("no Kuru market recorded"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn an_address_with_no_market_is_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let nowhere = format!("0x{}", "44".repeat(20));
    with_recorder_env("kuru_unlisted", &[entry(MON_USDC), entry(&nowhere)], |_| {
        let error = runtime.block_on(run_from_env()).unwrap_err();
        assert!(
            format!("{error:#}").contains("no KURU OrderBook"),
            "{error:#}"
        );
    });
}

#[test]
fn a_market_listed_twice_or_two_markets_with_one_name_are_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // The address is compared without its checksum case.
    let shouted = MON_USDC.to_ascii_uppercase().replace("0X", "0x");
    with_recorder_env("kuru_twice", &[entry(MON_USDC), entry(&shouted)], |_| {
        let error = runtime.block_on(run_from_env()).unwrap_err();
        assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
    });
    with_recorder_env(
        "kuru_one_name",
        &[entry(FOO_USDC), entry(FOO_USDC_AGAIN)],
        |_| {
            let error = runtime.block_on(run_from_env()).unwrap_err();
            assert!(
                format!("{error:#}").contains("would both be KURU.FOOUSDC"),
                "{error:#}"
            );
        },
    );
    // An instrument ID is not an entry.
    with_recorder_env("kuru_ids", &[json!("KURU.MONUSDC")], |_| {
        let error = runtime.block_on(run_from_env()).unwrap_err();
        assert!(format!("{error:#}").contains("invalid"), "{error:#}");
    });
}
