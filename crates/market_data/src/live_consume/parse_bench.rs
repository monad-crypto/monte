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

fn nanos_per(mut run: impl FnMut()) -> f64 {
    for _ in 0..ITERATIONS / 100 {
        run();
    }
    let start = Instant::now();
    for _ in 0..ITERATIONS {
        run();
    }
    start.elapsed().as_nanos() as f64 / f64::from(ITERATIONS)
}

/// Reports the parse against building a bare `serde_json::Value` tree of the
/// same bytes, the floor the earlier parser paid before reading any field.
#[test]
#[ignore]
fn envelope_parse_cost() {
    for (name, payload) in [
        ("1-level book delta", book_delta(1)),
        ("10-level book delta", book_delta(10)),
    ] {
        let parse = nanos_per(|| {
            black_box(parse_market_data_envelope(black_box(&payload)).unwrap());
        });
        let value_tree = nanos_per(|| {
            black_box(serde_json::from_slice::<JsonValue>(black_box(&payload)).unwrap());
        });
        eprintln!(
            "{name} ({} bytes): parse {parse:.0} ns, Value tree alone {value_tree:.0} ns",
            payload.len()
        );
    }
}
