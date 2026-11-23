//! The one-pass envelope parse gives exactly what the two-pass parse gives.
use super::wire::{OnePassUpdate, WireEnvelope};
use super::{parse_venue_envelope, parse_venue_envelope_in_two_passes};
use crate::live_publish::{
    LiveEnvelopeMeta, encode_envelope, live_updates_from_market_data_updates,
};
use algo_mm_core::Side;
use algo_mm_engine::MarketDataUpdate;
use algo_mm_feed::{BookUpdate, MultiLevelBookUpdate};

fn assert_same_parse(payload: &[u8]) {
    let one_pass = parse_venue_envelope(payload);
    let two_passes = parse_venue_envelope_in_two_passes(payload);
    let text = String::from_utf8_lossy(payload);
    match (one_pass, two_passes) {
        (Ok(one_pass), Ok(two_passes)) => {
            assert_eq!(format!("{one_pass:?}"), format!("{two_passes:?}"), "{text}")
        }
        (Err(one_pass), Err(two_passes)) => {
            assert_eq!(format!("{one_pass:#}"), format!("{two_passes:#}"), "{text}")
        }
        (one_pass, two_passes) => {
            panic!("{text}: one pass gave {one_pass:?}, two passes {two_passes:?}")
        }
    }
}

fn parses_in_one_pass(payload: &[u8]) -> bool {
    serde_json::from_slice::<WireEnvelope<Vec<OnePassUpdate>>>(payload).is_ok()
}

fn envelope(updates: &str) -> Vec<u8> {
    format!(
        r#"{{"schema_version":1,"exchange":"BINANCE","instrument":"BTCUSDTP","channel":"default","publisher_sequence":7,"publisher_session_id":"s","packet_type":"Data","received_ts_ns":11,"published_ts_ns":12,"updates":[{updates}]}}"#
    )
    .into_bytes()
}

/// Every flat shape, every spelling only the field-by-field parser reads,
/// and every update it rejects, alone and next to a flat update. The first
/// nine take the one pass; the rest need the second.
#[test]
fn one_pass_parse_matches_the_two_pass_parse() {
    let updates = [
        r#"{"price":60338.51,"qty_after":0.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"type":"BookDelta","side":"Ask","price":1,"qty_after":2,"qty_before":3,"level":4}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"sell","trade_id":"9","type":"Trade"}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"sell","trade_id":{"a":[1]},"type":"Trade"}"#,
        r#"{"asks":[{"price":1.0,"quantity":2.0,"order_count":1}],"bids":[],"recorder":true,"type":"BookSnapshot"}"#,
        r#"{"asks":[{"price":2.0,"quantity":1}],"bids":[{"price":1,"quantity":3.5}],"type":"BookSnapshot"}"#,
        r#"{"asks":[],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"price":1.0,"price":3.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":"1.0","price":3.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qtyAfter":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":"1.0","qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"qty_before":null,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"level":1.5,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"level":-1,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":"book_delta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"middle","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":7,"type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","venue":"x","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","quantity":1.0,"type":"BookDelta"}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"buy","level":1,"type":"Trade"}"#,
        r#"{"price":1.0,"side":"buy","type":"Trade"}"#,
        r#"{"asks":[{"px":1.0,"quantity":2.0}],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"asks":[{"price":1.0,"quantity":2.0,"order_count":4294967296}],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"asks":[],"bids":[],"recorder":"yes","type":"BookSnapshot"}"#,
        r#"{"asks":[],"type":"BookSnapshot"}"#,
        r#"{"asks":{},"bids":[],"type":"BookSnapshot"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":7}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy"}"#,
        r#"{"type":"Status"}"#,
        r#"{}"#,
        r#"[]"#,
        r#"7"#,
    ];
    for update in &updates[..9] {
        assert!(parses_in_one_pass(&envelope(update)), "{update}");
    }
    for update in &updates[9..] {
        assert!(!parses_in_one_pass(&envelope(update)), "{update}");
    }
    let flat = updates[0];
    for update in updates {
        assert_same_parse(&envelope(update));
        assert_same_parse(&envelope(&format!("{flat},{update}")));
        assert_same_parse(&envelope(&format!("{update},{flat}")));
    }
    assert_same_parse(&envelope(""));
}

#[test]
fn one_pass_parse_matches_for_headers_heartbeats_and_bad_json() {
    for payload in [
        r#"{"packet_type":"Heartbeat"}"#,
        r#"{"exchange":"BINANCE","updates":[]}"#,
        r#"{"exchange":"BINANCE","instrument":"BTCUSDTP"}"#,
        r#"{"exchange":"BINANCE","instrument":"BTCUSDTP","publisher_sequence":"8","updates":[]}"#,
        r#"{"exchange":"BINANCE","instrument":"BTCUSDTP","publisher_sequence":null,"updates":[]}"#,
        r#"{"exchange":"BINANCE","instrument":"BTCUSDTP","updates":[{"price":1.0"#,
        r#"not json"#,
    ] {
        assert_same_parse(payload.as_bytes());
    }
}

#[test]
fn one_pass_parse_matches_for_whole_market_data_updates() {
    let delta = MarketDataUpdate::multi_level_book_update(
        "HYPERLIQUID.BTC",
        MultiLevelBookUpdate::new(
            11,
            vec![
                BookUpdate::new(11, Side::Buy, 100.0, 1.0, 2.0).with_level(0),
                BookUpdate::new(11, Side::Sell, 101.0, 0.0, 3.0),
            ],
        ),
    );
    let payload = encode_envelope(
        LiveEnvelopeMeta::new("hyperliquid", "BTC", 7, "session-1", 11, 12),
        live_updates_from_market_data_updates(vec![delta]),
    );
    assert_same_parse(&payload);
}

/// Every envelope of a recorded live stream, one JSON envelope a line, named
/// by `CAPTURE`. Run with `CAPTURE=<file> cargo test -p algo-mm-market-data
/// --release one_pass_parse_matches_on_a_capture -- --ignored`.
#[test]
#[ignore]
fn one_pass_parse_matches_on_a_capture() {
    let path = std::env::var("CAPTURE").expect("CAPTURE names a capture file");
    let text = std::fs::read_to_string(path).unwrap();
    let (mut envelopes, mut two_passes) = (0, 0);
    for line in text.lines() {
        assert_same_parse(line.as_bytes());
        envelopes += 1;
        if !parses_in_one_pass(line.as_bytes()) {
            two_passes += 1;
        }
    }
    eprintln!("{envelopes} envelopes parse the same; {two_passes} needed the second pass");
}
