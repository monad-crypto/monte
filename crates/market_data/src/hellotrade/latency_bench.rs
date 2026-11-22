//! HelloTrade recorder latency, receive to publish, the way the live stream
//! reports it: `published_ts_ns - received_ts_ns` of every envelope. The
//! recorded session fixture's market data, repeated, goes through the real
//! recording one message per millisecond, with zstd-19 archives and the live
//! loop's five-second tick. A message held up behind archive work on the
//! recorder thread counts as received when it was due, so it counts the
//! wait, as a frame left in the socket would. Run with
//! `cargo test -p algo-mm-market-data --release hellotrade_recorder_latency -- --ignored --nocapture`.
use super::tests::fixture_markets;
use super::*;
use crate::latency_bench::{bench_vars, fake_nats, report};
use crate::test_env::with_env;

/// Twelve seconds of messages: two of the live loop's flushes.
const MESSAGES: usize = 12_000;
const FLUSH_EVERY: usize = 5_000;

#[test]
#[ignore = "benchmark"]
fn hellotrade_recorder_latency() {
    let messages: Vec<Value> = include_str!("../../../../tests/fixtures/hellotrade/messages.jsonl")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["message"].clone())
        .filter(|message| message["type"] == "marketData" && message["channel"] != "instruments")
        .collect();
    let (nats_url, latencies) = fake_nats();
    let root = env::temp_dir().join(format!("hellotrade-latency-bench-{}", std::process::id()));
    with_env(&bench_vars(&nats_url), || {
        let mut recording =
            Recording::new(&fixture_markets(), root.clone(), 900, false, now_ns()).unwrap();
        let (start, start_ns) = (std::time::Instant::now(), now_ns());
        for (index, message) in messages.iter().cycle().take(MESSAGES).enumerate() {
            let due = std::time::Duration::from_millis(index as u64 + 1);
            // On time, the message arrives when the loop wakes for it;
            // overdue, it has waited since it was due. Stamping on-time
            // messages at their due time would count the sleep's overshoot.
            let received_ns = match due.checked_sub(start.elapsed()) {
                Some(wait) => {
                    std::thread::sleep(wait);
                    now_ns()
                }
                None => start_ns + due.as_nanos() as i64,
            };
            recording.on_message(message.clone(), received_ns).unwrap();
            if (index + 1) % FLUSH_EVERY == 0 {
                recording.close_expired(now_ns()).unwrap();
            }
        }
        recording.close().unwrap();
    });
    let _ = std::fs::remove_dir_all(&root);
    report(MESSAGES, &latencies);
}
