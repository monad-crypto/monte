//! Binance recorder latency, receive to publish, the way the live stream
//! reports it: `published_ts_ns - received_ts_ns` of every envelope, over a
//! synthetic BTCUSDT spot diff-depth and trade stream seeded by a REST
//! snapshot, as prod records, one diff per millisecond. Run with
//! `cargo test -p algo-mm-market-data --release binance_recorder_latency -- --ignored --nocapture`.
use super::recorder_tests::with_binance_vars;
use super::*;
use crate::latency_bench::{
    STEPS, TrueBook, bench_vars, fake_nats, paced_socket, price, report, size,
};
use crate::test_env::run_until_done;
use rand::{Rng, SeedableRng, rngs::StdRng};

fn levels(levels: impl IntoIterator<Item = (i64, f64)>) -> Vec<[String; 2]> {
    levels
        .into_iter()
        .map(|(tick, quantity)| [price(tick), size(quantity)])
        .collect()
}

/// The REST snapshot that seeds the book, and the stream after it.
fn stream(seed: u64) -> (JsonValue, Vec<Vec<JsonValue>>) {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut book = TrueBook::new(&mut rng);
    let (bids, asks) = book.window(1000);
    let snapshot = json!({"lastUpdateId": 0, "bids": levels(bids), "asks": levels(asks)});
    let mut steps = Vec::new();
    for step in 0..STEPS {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let update_id = step as i64 + 1;
        let changes = book.step(&mut rng);
        let side = |bid: bool| {
            levels(
                changes
                    .iter()
                    .filter(|change| change.bid == bid)
                    .map(|change| (change.tick, change.size)),
            )
        };
        let mut messages = vec![json!({
            "stream": "btcusdt@depth@100ms",
            "data": {
                "e": "depthUpdate", "E": now_ms, "s": "BTCUSDT",
                "U": update_id, "u": update_id, "b": side(true), "a": side(false),
            }
        })];
        if rng.random_bool(0.2) {
            let (bid, ask) = book.touch();
            let buyer_is_maker = rng.random_bool(0.5);
            messages.push(json!({
                "stream": "btcusdt@trade",
                "data": {
                    "e": "trade", "E": now_ms, "s": "BTCUSDT", "t": update_id,
                    "p": price(if buyer_is_maker { bid } else { ask }),
                    "q": size(rng.random_range(0.001..1.0)),
                    "T": now_ms, "m": buyer_is_maker, "M": true,
                }
            }));
        }
        steps.push(messages);
    }
    (snapshot, steps)
}

#[test]
#[ignore = "benchmark"]
fn binance_recorder_latency() {
    let (snapshot, steps) = stream(7);
    let sent: usize = steps.iter().map(Vec::len).sum();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (nats_url, latencies) = fake_nats();
    // Streams are named in the URL, so nothing is subscribed.
    let spot = runtime.block_on(paced_socket(0, steps));
    with_binance_vars(
        &runtime,
        "binance_latency_bench",
        &[("spot", "BTCUSDT")],
        (&spot, "ws://127.0.0.1:1"),
        Some("spot"),
        Some(snapshot),
        &[("BINANCE_BOOK_STREAM", Some("diff"))]
            .into_iter()
            .chain(bench_vars(&nats_url))
            .collect::<Vec<_>>(),
        |_| {
            // The socket closes once the stream is sent, which ends the
            // recorder with an error.
            let _ = run_until_done(&runtime, run_from_env);
        },
    );
    report(sent, &latencies);
}
