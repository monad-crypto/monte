//! Bybit recorder latency, receive to publish, the way the live stream
//! reports it: `published_ts_ns - received_ts_ns` of every envelope, over a
//! synthetic BTCUSDT perp stream at every depth Bybit serves, paced at ten
//! times Bybit's cadence. Run with
//! `cargo test -p algo-mm-market-data --release bybit_recorder_latency -- --ignored --nocapture`.
use super::recorder_tests::with_bybit_vars;
use super::*;
use crate::latency_bench::{
    STEPS, TrueBook, Window, bench_vars, fake_nats, paced_socket, price, report, size,
};
use crate::test_env::run_until_done;
use rand::{SeedableRng, rngs::StdRng};
use std::collections::BTreeMap;

/// Each 10 ms step, depth 1 publishes, 50 every 2nd step, 200 every 10th and
/// 1000 every 20th, as Bybit documents.
const CADENCE: [(u16, usize); 4] = [(1, 1), (50, 2), (200, 10), (1000, 20)];

fn levels_json(levels: impl IntoIterator<Item = (i64, f64)>) -> Vec<[String; 2]> {
    levels
        .into_iter()
        .map(|(tick, quantity)| [price(tick), size(quantity)])
        .collect()
}

/// The levels that turn `old` into `new`, zero for a removed one.
fn delta(old: &BTreeMap<i64, f64>, new: &BTreeMap<i64, f64>) -> Vec<(i64, f64)> {
    let mut changes: Vec<_> = old
        .keys()
        .filter(|tick| !new.contains_key(tick))
        .map(|tick| (*tick, 0.0))
        .collect();
    changes.extend(
        new.iter()
            .filter(|(tick, size)| old.get(tick) != Some(size))
            .map(|(tick, size)| (*tick, *size)),
    );
    changes
}

fn stream(seed: u64) -> Vec<Vec<JsonValue>> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut book = TrueBook::new(&mut rng);
    let mut sent: Vec<Option<Window>> = vec![None; 4];
    let mut update_ids = [0_i64; 4];
    let mut messages = Vec::new();
    let ts0 = chrono::Utc::now().timestamp_millis();
    for step in 0..STEPS {
        let _ = book.step(&mut rng);
        messages.push(Vec::new());
        let seq = step as i64 + 1;
        for (index, (depth, every)) in CADENCE.into_iter().enumerate() {
            if step % every != 0 {
                continue;
            }
            let (bids, asks) = book.window(depth);
            update_ids[index] += 1;
            // Depth 1 sends only snapshots; the others a snapshot first.
            let (message_type, b, a) = match &sent[index] {
                Some((old_bids, old_asks)) if depth > 1 => {
                    ("delta", delta(old_bids, &bids), delta(old_asks, &asks))
                }
                _ => (
                    "snapshot",
                    bids.clone().into_iter().collect(),
                    asks.clone().into_iter().collect(),
                ),
            };
            sent[index] = Some((bids, asks));
            messages.last_mut().unwrap().push(json!({
                "topic": format!("orderbook.{depth}.BTCUSDT"),
                "type": message_type,
                "ts": ts0 + step as i64 * 10,
                "cts": ts0 + step as i64 * 10,
                "data": {
                    "s": "BTCUSDT",
                    "b": levels_json(b),
                    "a": levels_json(a),
                    "u": update_ids[index],
                    "seq": seq,
                },
            }));
        }
    }
    messages
}

#[test]
#[ignore = "benchmark"]
fn bybit_recorder_latency() {
    let steps = stream(7);
    let sent: usize = steps.iter().map(Vec::len).sum();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (nats_url, latencies) = fake_nats();
    let linear = runtime.block_on(paced_socket(1, steps));
    with_bybit_vars(
        &runtime,
        "bybit_latency_bench",
        &[("linear", "BTCUSDT")],
        ("ws://127.0.0.1:1", &linear),
        Some("linear"),
        &[("BYBIT_ORDERBOOK_DEPTHS", Some("1,50,200,1000"))]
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
