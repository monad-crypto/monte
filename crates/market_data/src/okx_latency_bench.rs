//! OKX recorder latency, receive to publish, the way the live stream reports
//! it: `published_ts_ns - received_ts_ns` of every envelope, over a synthetic
//! BTC-USDT book and trades stream, one book message per millisecond. Run with
//! `cargo test -p algo-mm-market-data --release okx_recorder_latency -- --ignored --nocapture`.
use super::recorder_tests::with_okx_vars;
use super::*;
use crate::latency_bench::{
    STEPS, TrueBook, bench_vars, fake_nats, paced_socket, price, report, size,
};
use crate::test_env::run_until_done;
use rand::{Rng, SeedableRng, rngs::StdRng};

fn level(tick: i64, quantity: f64) -> JsonValue {
    json!([price(tick), size(quantity), "0", "1"])
}

fn book_message(
    action: &str,
    sequence: i64,
    bids: Vec<JsonValue>,
    asks: Vec<JsonValue>,
) -> JsonValue {
    json!({
        "arg": {"channel": DEFAULT_BOOK_CHANNEL, "instId": "BTC-USDT"},
        "action": action,
        "data": [{
            "asks": asks,
            "bids": bids,
            "ts": chrono::Utc::now().timestamp_millis().to_string(),
            "seqId": sequence,
            "prevSeqId": sequence - 1,
        }]
    })
}

fn stream(seed: u64) -> Vec<Vec<JsonValue>> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut book = TrueBook::new(&mut rng);
    let (bids, asks) = book.window(400);
    let mut steps = vec![vec![book_message(
        "snapshot",
        1,
        bids.iter()
            .map(|(tick, quantity)| level(*tick, *quantity))
            .collect(),
        asks.iter()
            .map(|(tick, quantity)| level(*tick, *quantity))
            .collect(),
    )]];
    for step in 0..STEPS {
        let changes = book.step(&mut rng);
        let side = |bid: bool| {
            changes
                .iter()
                .filter(|change| change.bid == bid)
                .map(|change| level(change.tick, change.size))
                .collect()
        };
        let mut messages = vec![book_message(
            "update",
            step as i64 + 2,
            side(true),
            side(false),
        )];
        if rng.random_bool(0.2) {
            let (bid, ask) = book.touch();
            let buy = rng.random_bool(0.5);
            messages.push(json!({
                "arg": {"channel": "trades", "instId": "BTC-USDT"},
                "data": [{
                    "instId": "BTC-USDT",
                    "tradeId": step.to_string(),
                    "px": price(if buy { ask } else { bid }),
                    "sz": size(rng.random_range(0.001..1.0)),
                    "side": if buy { "buy" } else { "sell" },
                    "ts": chrono::Utc::now().timestamp_millis().to_string(),
                    "count": "1",
                }]
            }));
        }
        steps.push(messages);
    }
    steps
}

#[test]
#[ignore = "benchmark"]
fn okx_recorder_latency() {
    let steps = stream(7);
    let sent: usize = steps.iter().map(Vec::len).sum();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (nats_url, latencies) = fake_nats();
    let socket = runtime.block_on(paced_socket(1, steps));
    with_okx_vars(
        &runtime,
        "okx_latency_bench",
        &["BTC-USDT"],
        &socket,
        Some("spot"),
        &bench_vars(&nats_url),
        |_| {
            // The socket closes once the stream is sent, which ends the
            // recorder with an error.
            let _ = run_until_done(&runtime, run_from_env);
        },
    );
    report(sent, &latencies);
}
