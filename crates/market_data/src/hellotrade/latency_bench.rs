//! HelloTrade recorder latency, receive to publish, the way the live stream
//! reports it: `published_ts_ns - received_ts_ns` of every envelope. The
//! recorded session fixture's market data, repeated, goes through the real
//! recording one message per millisecond, stamped as received when handed
//! over. Run with
//! `cargo test -p algo-mm-market-data --release hellotrade_recorder_latency -- --ignored --nocapture`.
use super::tests::fixture_markets;
use super::*;
use crate::latency_bench::{bench_vars, fake_nats, report};
use crate::test_env::with_env;

const PASSES: usize = 20;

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
    let mut sent = 0;
    with_env(&bench_vars(&nats_url), || {
        let mut recording = Recording::new(&fixture_markets(), root.clone(), 900, false).unwrap();
        for _ in 0..PASSES {
            for message in &messages {
                std::thread::sleep(std::time::Duration::from_millis(1));
                recording.on_message(message.clone(), now_ns()).unwrap();
                sent += 1;
            }
        }
        recording.close().unwrap();
    });
    let _ = std::fs::remove_dir_all(&root);
    report(sent, &latencies);
}
