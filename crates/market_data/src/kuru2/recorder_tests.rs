//! The KURU2 recorder end to end against a fake chain: the host lists market
//! addresses, and the recorder names each market and writes its definition
//! into every segment.
use super::*;
use crate::onchain::test_chain::{FakeChain, address, token, words};
use crate::test_env::{segment_definition, segment_files};
use algo_mm_core::InstrumentId;
use serde_json::{Value as JsonValue, json};
use std::path::Path;

const MON_USDC: &str = "0xc9de998e272d59a19cea3783c8dd44f87a86405d";
/// A market no sidecar names.
const FOO_USDC: &str = "0x1111111111111111111111111111111111111111";
/// A second market whose tokens give it the same name.
const FOO_USDC_AGAIN: &str = "0x3333333333333333333333333333333333333333";
const FOO: &str = "0x2222222222222222222222222222222222222222";
const USDC: &str = "0x754704bc059f8c67012fed69bc8a327a5aafb603";
const FIRST_BLOCK: u64 = 1_000;
/// Minute-aligned, so the run closes whole one-minute windows.
const FIRST_TIMESTAMP_S: u64 = 1_786_633_560;
const LAST_BLOCK: u64 = FIRST_BLOCK + 130;

fn market(chain: &mut FakeChain, market: &str, base: &str) {
    chain.view(
        market,
        "getMarketParams()",
        &[],
        words(&[100_000_000, 10_000_000_000, 100, 10_000_000]),
    );
    chain.view(market, "baseSizeMultiplier()", &[], words(&[100_000_000]));
    chain.view(market, "passiveSpreadTicks()", &[], words(&[10]));
    chain.view(market, "baseToken()", &[], address(base));
    chain.view(market, "quoteToken()", &[], address(USDC));
    chain.view(market, "quoteTokenDecimals()", &[], words(&[6]));
}

fn fake_chain() -> String {
    let mut chain = FakeChain::new(FIRST_BLOCK, FIRST_TIMESTAMP_S, LAST_BLOCK + 10);
    market(&mut chain, MON_USDC, &"0".repeat(40));
    market(&mut chain, FOO_USDC, FOO);
    market(&mut chain, FOO_USDC_AGAIN, FOO);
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
            ("KURU2_RPC_HTTP_URL", Some(&url)),
            ("RPC_URL", None),
            ("KURU2_RPC_WS_URL", None),
            ("RPC_WEBSOCKET_URL", None),
            ("START_BLOCK", Some(&start)),
            ("END_BLOCK", Some(&end)),
            ("FOLLOW", None),
            ("SEGMENT_SECONDS", Some("60")),
            ("BATCH_BLOCKS", None),
            ("CLICKHOUSE_URL", Some("")),
            ("ALLOW_EMPTY_BOOK_START", None),
        ],
        body,
    );
}

fn entry(market_address: &str) -> JsonValue {
    json!({ "market_address": market_address })
}

/// The host lists only addresses; every segment of every stream carries the
/// definition the recorder resolved, and a market no sidecar names
/// replays by the instrument ID that definition gives it.
#[test]
fn a_recording_carries_its_definitions_and_replays_by_them() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        "kuru2_definition",
        &[entry(MON_USDC), entry(FOO_USDC)],
        |root| {
            runtime.block_on(run_from_env()).expect("the backfill runs");
            let market_data = root.join("market_data");
            for (address, instrument) in [(MON_USDC, "KURU2.MONUSDC"), (FOO_USDC, "KURU2.FOOUSDC")]
            {
                for stream in ["incremental", "snapshot"] {
                    let files =
                        segment_files(&market_data.join("kuru2").join(stream).join(address));
                    assert!(!files.is_empty(), "{instrument} {stream}");
                    for file in files {
                        let definition = segment_definition::<JsonValue>(&file);
                        assert_eq!(definition["instrument"], instrument);
                        assert_eq!(definition["market_address"], address);
                        assert_eq!(definition["passive_spread_ticks"], 10);
                    }
                }
            }

            let reader = crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let start_ns = FIRST_TIMESTAMP_S * 1_000_000_000;
            reader
                .load_packets(
                    &InstrumentId::from("KURU2.FOOUSDC"),
                    start_ns + 1_000_000_000,
                    start_ns + 59_000_000_000,
                )
                .expect("a recorded market replays from its segments alone");
            let error = reader
                .load_packets(
                    &InstrumentId::from("KURU2.BARUSDC"),
                    start_ns,
                    start_ns + 59_000_000_000,
                )
                .unwrap_err();
            assert!(
                format!("{error:#}").contains("no KURU2 market recorded under"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn an_address_with_no_market_is_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let nowhere = format!("0x{}", "44".repeat(20));
    with_recorder_env(
        "kuru2_unlisted",
        &[entry(MON_USDC), entry(&nowhere)],
        |_| {
            let error = runtime.block_on(run_from_env()).unwrap_err();
            assert!(
                format!("{error:#}").contains("no KURU2 OrderBook"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_market_listed_twice_or_two_markets_with_one_name_are_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // The address is compared without its checksum case.
    let shouted = MON_USDC.to_ascii_uppercase().replace("0X", "0x");
    with_recorder_env("kuru2_twice", &[entry(MON_USDC), entry(&shouted)], |_| {
        let error = runtime.block_on(run_from_env()).unwrap_err();
        assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
    });
    with_recorder_env(
        "kuru2_one_name",
        &[entry(FOO_USDC), entry(FOO_USDC_AGAIN)],
        |_| {
            let error = runtime.block_on(run_from_env()).unwrap_err();
            assert!(
                format!("{error:#}").contains("would both be KURU2.FOOUSDC"),
                "{error:#}"
            );
        },
    );
    // An instrument ID is not an entry.
    with_recorder_env("kuru2_ids", &[json!("KURU2.MONUSDC")], |_| {
        let error = runtime.block_on(run_from_env()).unwrap_err();
        assert!(format!("{error:#}").contains("invalid"), "{error:#}");
    });
}
