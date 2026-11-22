//! What every recorder latency benchmark shares: a synthetic book, a paced
//! fake websocket, a fake NATS server that measures what it is sent, and the
//! report. Each recorder's own benchmark formats the book's changes as its
//! venue sends them and runs the real recorder.
use rand::{Rng, rngs::StdRng};
use serde_json::Value as JsonValue;
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    sync::{Arc, Mutex},
    thread,
};

pub(crate) const TICK: f64 = 0.1;
const MID_TICKS: i64 = 1_000_000;
/// Price levels resting on each side, more than the deepest depth.
const SIDE_LEVELS: i64 = 1_500;
/// Paced steps per run: six seconds of them.
pub(crate) const STEPS: usize = 6_000;

/// One side's best levels, by tick.
pub(crate) type Window = (BTreeMap<i64, f64>, BTreeMap<i64, f64>);

/// One level a step changed: its new size, zero when removed.
pub(crate) struct Change {
    pub(crate) bid: bool,
    pub(crate) tick: i64,
    pub(crate) size: f64,
}

/// A book on integer ticks, both sides in one map: negative sizes are bids.
pub(crate) struct TrueBook {
    levels: BTreeMap<i64, f64>,
    mid: i64,
}

impl TrueBook {
    pub(crate) fn new(rng: &mut StdRng) -> Self {
        let mut levels = BTreeMap::new();
        for offset in 1..=SIDE_LEVELS {
            levels.insert(MID_TICKS - offset, -rng.random_range(0.001..5.0));
            levels.insert(MID_TICKS + offset, rng.random_range(0.001..5.0));
        }
        Self {
            levels,
            mid: MID_TICKS,
        }
    }

    /// Change a handful of levels, mostly near the touch, and now and then
    /// move the mid a tick. Returns the levels changed, zero for a removed
    /// one, as a venue's incremental feed would send them.
    pub(crate) fn step(&mut self, rng: &mut StdRng) -> Vec<Change> {
        let mut changes = Vec::new();
        if rng.random_bool(0.05) {
            self.mid += if rng.random_bool(0.5) { 1 } else { -1 };
            let (lo, hi) = (self.mid - SIDE_LEVELS, self.mid + SIDE_LEVELS);
            self.levels.retain(|tick, _| (lo..=hi).contains(tick));
        }
        for _ in 0..rng.random_range(1..6) {
            let distance = if rng.random_bool(0.8) {
                rng.random_range(1..20)
            } else {
                rng.random_range(1..SIDE_LEVELS)
            };
            let bid = rng.random_bool(0.5);
            let tick = if bid {
                self.mid - distance
            } else {
                self.mid + distance
            };
            let size = if rng.random_bool(0.1) {
                0.0
            } else {
                rng.random_range(0.001..5.0)
            };
            if size == 0.0 {
                self.levels.remove(&tick);
            } else {
                self.levels.insert(tick, if bid { -size } else { size });
            }
            changes.push(Change { bid, tick, size });
        }
        changes
    }

    /// The best bid and ask, as ticks.
    pub(crate) fn touch(&self) -> (i64, i64) {
        let (bids, asks) = self.window(1);
        (
            bids.keys().next().copied().unwrap_or(self.mid - 1),
            asks.keys().next().copied().unwrap_or(self.mid + 1),
        )
    }

    /// The best `depth` levels of each side, as Bybit serves that depth.
    pub(crate) fn window(&self, depth: u16) -> Window {
        let depth = usize::from(depth);
        let bids = self
            .levels
            .range(..self.mid)
            .rev()
            .filter(|(_, size)| **size < 0.0)
            .take(depth)
            .map(|(tick, size)| (*tick, -size))
            .collect();
        let asks = self
            .levels
            .range(self.mid..)
            .filter(|(_, size)| **size > 0.0)
            .take(depth)
            .map(|(tick, size)| (*tick, *size))
            .collect();
        (bids, asks)
    }
}

/// A tick's price as a venue writes it.
pub(crate) fn price(tick: i64) -> String {
    format!("{:.1}", tick as f64 * TICK)
}

pub(crate) fn size(size: f64) -> String {
    format!("{size:.3}")
}

/// The variables a run sets: publish to `nats_url`, and archive as prod
/// does, since the Avro writer shares the machine.
pub(crate) fn bench_vars(nats_url: &str) -> [(&str, Option<&str>); 3] {
    [
        ("MARKET_DATA_NATS_URL", Some(nats_url)),
        ("AVRO_CODEC", Some("zstandard")),
        ("AVRO_ZSTD_LEVEL", Some("19")),
    ]
}

/// A websocket that reads `reads` client messages (the subscribes), then
/// sends each step's messages a millisecond apart, then a Close frame. A flood
/// instead runs the recorder far ahead of its Avro writer, which on a small
/// machine measures the scheduler rather than the recorder.
pub(crate) async fn paced_socket(reads: usize, steps: Vec<Vec<JsonValue>>) -> String {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        for _ in 0..reads {
            socket.next().await;
        }
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(1));
        for step in steps {
            tick.tick().await;
            for message in step {
                socket
                    .send(Message::Text(message.to_string().into()))
                    .await
                    .unwrap();
            }
        }
        let _ = socket.send(Message::Close(None)).await;
        while socket.next().await.is_some() {}
    });
    url
}

/// Each envelope's `published_ts_ns - received_ts_ns`, and how long after
/// `received_ts_ns` it reached the server, which also counts serializing,
/// the hand-off to the publishing thread and the socket.
pub(crate) type Latencies = Arc<Mutex<(Vec<i64>, Vec<i64>)>>;

/// A NATS server that keeps each published payload's latencies.
pub(crate) fn fake_nats() -> (String, Latencies) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("nats://{}", listener.local_addr().unwrap());
    let latencies = Latencies::default();
    let kept = latencies.clone();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut writer = stream.try_clone().unwrap();
        writer.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        loop {
            line.clear();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                return;
            }
            if line.starts_with("PING") {
                let _ = writer.write_all(b"PONG\r\n");
            }
            let Some(rest) = line.strip_prefix("PUB ") else {
                continue;
            };
            let length: usize = rest.split_whitespace().last().unwrap().parse().unwrap();
            let mut payload = vec![0; length + 2];
            if reader.read_exact(&mut payload).is_err() {
                return;
            }
            let read_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap();
            let envelope: JsonValue = serde_json::from_slice(&payload[..length]).unwrap();
            let field = |name: &str| envelope[name].as_i64().unwrap();
            let mut kept = kept.lock().unwrap();
            kept.0
                .push(field("published_ts_ns") - field("received_ts_ns"));
            kept.1.push(read_ns - field("received_ts_ns"));
        }
    });
    (url, latencies)
}

fn percentile(sorted: &[i64], q: f64) -> f64 {
    sorted[((sorted.len() as f64 * q) as usize).min(sorted.len() - 1)] as f64 / 1_000.0
}


/// Print each latency's distribution, once the publisher thread has drained.
pub(crate) fn report(sent: usize, latencies: &Latencies) {
    thread::sleep(std::time::Duration::from_millis(500));
    let (mut published, mut read) = latencies.lock().unwrap().clone();
    eprintln!("sent {sent} messages, {} envelopes", published.len());
    for (name, latencies) in [("published", &mut published), ("at NATS", &mut read)] {
        latencies.sort_unstable();
        eprintln!(
            "{name:>9}: p50 {:.1} us, p90 {:.1} us, p99 {:.1} us, max {:.1} us",
            percentile(latencies, 0.5),
            percentile(latencies, 0.9),
            percentile(latencies, 0.99),
            percentile(latencies, 1.0),
        );
    }
}
