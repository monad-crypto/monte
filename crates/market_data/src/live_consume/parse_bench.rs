//! Cost of parsing a live envelope, the consumer's work per message. Run with
//! `cargo test -p algo-mm-market-data --release envelope_parse_cost -- --ignored --nocapture`.
use super::parse_market_data_envelope;
use crate::live_publish::{
    LiveEnvelopeMeta, encode_envelope, live_updates_from_market_data_updates,
};
use algo_mm_core::Side;
use algo_mm_engine::MarketDataUpdate;
use algo_mm_feed::{BookUpdate, MultiLevelBookUpdate};
use serde_json::Value as JsonValue;
use std::hint::black_box;
use std::time::Instant;

const ITERATIONS: u32 = 200_000;

fn book_delta(levels: usize) -> Vec<u8> {
    let updates = (0..levels)
        .map(|n| {
            let side = if n % 2 == 0 { Side::Buy } else { Side::Sell };
            BookUpdate::new(11, side, 100.0 + n as f64, 1.0, 2.0).with_level(n / 2)
        })
        .collect();
    let update = MarketDataUpdate::multi_level_book_update(
        "HYPERLIQUID.BTC",
        MultiLevelBookUpdate::new(11, updates),
    );
    encode_envelope(
        LiveEnvelopeMeta::new("hyperliquid", "BTC", 7, "session-1", 11, 12),
        live_updates_from_market_data_updates(vec![update]),
    )
}

/// A Binance diff-depth recorder's minute image: a whole book of tens of
/// thousands of levels, in the flat shape exchange recorders publish.
fn book_snapshot(levels_per_side: usize) -> Vec<u8> {
    let side = |sign: f64| {
        (0..levels_per_side)
            .map(|n| {
                format!(
                    r#"{{"price":{:.1},"quantity":{:.3}}}"#,
                    60_000.0 + sign * (0.1 + n as f64 * 0.1),
                    0.001 + (n % 97) as f64 * 0.037
                )
            })
            .collect::<Vec<_>>()
            .join(",")
    };
    format!(
        r#"{{"schema_version":1,"exchange":"BINANCE","instrument":"BTCUSDTP","channel":"default","publisher_sequence":7,"publisher_session_id":"session-1","packet_type":"Data","received_ts_ns":11,"published_ts_ns":12,"updates":[{{"asks":[{}],"bids":[{}],"type":"BookSnapshot"}}]}}"#,
        side(1.0),
        side(-1.0)
    )
    .into_bytes()
}

fn nanos_per(iterations: u32, mut run: impl FnMut()) -> f64 {
    for _ in 0..(iterations / 100).max(1) {
        run();
    }
    let start = Instant::now();
    for _ in 0..iterations {
        run();
    }
    start.elapsed().as_nanos() as f64 / f64::from(iterations)
}

/// Reports the parse against building a bare `serde_json::Value` tree of the
/// same bytes, the floor the earlier parser paid before reading any field.
#[test]
#[ignore]
fn envelope_parse_cost() {
    for (name, payload, iterations) in [
        ("1-level book delta", book_delta(1), ITERATIONS),
        ("10-level book delta", book_delta(10), ITERATIONS),
        ("25,000-level book snapshot", book_snapshot(12_500), 200),
    ] {
        let parse = nanos_per(iterations, || {
            black_box(parse_market_data_envelope(black_box(&payload)).unwrap());
        });
        let value_tree = nanos_per(iterations, || {
            black_box(serde_json::from_slice::<JsonValue>(black_box(&payload)).unwrap());
        });
        eprintln!(
            "{name} ({} bytes): parse {parse:.0} ns, Value tree alone {value_tree:.0} ns",
            payload.len()
        );
    }
}

/// The parse of captured envelopes, one file each, named by
/// `LIVE_ENVELOPE_FILES` (comma-separated). Run with
/// `LIVE_ENVELOPE_FILES=<a.json,b.json> cargo test -p algo-mm-market-data --release captured_envelope_parse_cost -- --ignored --nocapture`.
#[test]
#[ignore]
fn captured_envelope_parse_cost() {
    let Ok(files) = std::env::var("LIVE_ENVELOPE_FILES") else {
        eprintln!("LIVE_ENVELOPE_FILES is not set");
        return;
    };
    for path in files.split(',') {
        let payload = std::fs::read(path).unwrap();
        let iterations = (50_000_000 / payload.len()).clamp(20, 200_000) as u32;
        let parse = fastest_nanos(iterations, || {
            black_box(parse_market_data_envelope(black_box(&payload)).unwrap());
        });
        let skip = fastest_nanos(iterations, || {
            black_box(
                serde_json::from_slice::<serde::de::IgnoredAny>(black_box(&payload)).unwrap(),
            );
        });
        eprintln!(
            "{path} ({} bytes), fastest of {iterations}: parse {:.1} us, IgnoredAny scan {:.1} us",
            payload.len(),
            parse / 1e3,
            skip / 1e3
        );
    }
}

/// The fastest of `iterations` runs, which leaves out what the host's other
/// work cost: a captured envelope is long enough to time one run at a time.
fn fastest_nanos(iterations: u32, mut run: impl FnMut()) -> f64 {
    (0..iterations)
        .map(|_| {
            let start = Instant::now();
            run();
            start.elapsed().as_nanos() as f64
        })
        .fold(f64::INFINITY, f64::min)
}
