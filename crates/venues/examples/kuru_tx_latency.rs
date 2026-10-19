//! Measure Kuru on-chain action latency through `KuruAsyncExecutionClient`.
//!
//! Sends cancels for order ids the account does not own. They revert on
//! chain, so they cost gas but never touch the book, and still take the full
//! send -> receipt -> `CancelRejected` path a live Quoter uses.
//!
//! ```sh
//! KURU_RPC_URL=... STRATEGY_PRIVATE_KEY=0x... \
//!   cargo run --release -p algo-mm-venues --example kuru_tx_latency -- \
//!   --rounds 60 --burst 2 --interval-ms 1000
//! ```
//!
//! Each round sends `--burst` actions back to back (a requote is a cancel plus
//! a submit), then waits `--interval-ms`. Reported latency is from the
//! `cancel_order` call to the event reaching the caller.

use std::collections::BTreeMap;
use std::env;
use std::thread;
use std::time::{Duration, Instant};

use algo_mm_core::{ClientOrderId, InstrumentId, Side, VenueOrderId, wall_timestamp_ns};
use algo_mm_venues::kuru::{
    KuruAsyncExecutionClient, KuruCancelOrderRequest, KuruExecutionClient, KuruRpcTransactionClient,
};

const DEFAULT_MARKET: &str = "0x851145eaefdc37956b08da829fa31722199f3f07"; // KURU.XAUT0USDC
const EVENT_TIMEOUT: Duration = Duration::from_secs(30);

struct Args {
    rounds: usize,
    burst: usize,
    interval: Duration,
    market: String,
}

fn parse_args() -> Args {
    let mut args = Args {
        rounds: 30,
        burst: 2,
        interval: Duration::from_millis(1000),
        market: DEFAULT_MARKET.to_owned(),
    };
    let mut iter = env::args().skip(1);
    while let Some(flag) = iter.next() {
        let value = iter
            .next()
            .unwrap_or_else(|| panic!("{flag} needs a value"));
        match flag.as_str() {
            "--rounds" => args.rounds = value.parse().expect("--rounds"),
            "--burst" => args.burst = value.parse().expect("--burst"),
            "--interval-ms" => {
                args.interval = Duration::from_millis(value.parse().expect("--interval-ms"))
            }
            "--market" => args.market = value,
            _ => panic!("unknown flag {flag}"),
        }
    }
    args
}

#[derive(Default)]
struct Sample {
    sent_at: Option<Instant>,
    enqueue_ts: u64,
    event_ms: Option<f64>,
    event_kind: Option<String>,
    rpc_start_ts: Option<u64>,
    rpc_done_ts: Option<u64>,
    receipt_poll_start_ts: Option<u64>,
    receipt_observed_ts: Option<u64>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args();
    let tx_client = KuruRpcTransactionClient::from_env()?;
    let params = tx_client.fetch_orderbook_params(&args.market)?;
    println!("account={} market={}", tx_client.address_hex(), args.market);
    let mut client = KuruAsyncExecutionClient::new(tx_client, params);

    let mut samples: BTreeMap<String, Sample> = BTreeMap::new();
    let total = args.rounds * args.burst;
    let mut next_round = Instant::now();
    let mut sent = 0;
    let deadline_after_send = |last: Instant| last + EVENT_TIMEOUT;
    let mut last_send = Instant::now();

    loop {
        if sent < total && Instant::now() >= next_round {
            for _ in 0..args.burst {
                let id = format!("latency-bench|{sent}");
                // Owned by no one: order ids near the u40 limit are never issued.
                let venue_order_id = (1u64 << 40) - 1 - sent as u64;
                let enqueue_ts = wall_timestamp_ns();
                client.cancel_order(KuruCancelOrderRequest {
                    timestamp: enqueue_ts,
                    client_order_id: ClientOrderId::from(id.clone()),
                    venue_order_id: VenueOrderId::from(venue_order_id.to_string()),
                    instrument: InstrumentId::from("KURU.XAUT0USDC"),
                    market_address: args.market.clone(),
                    side: Side::Buy,
                    is_buy: true,
                })?;
                samples.insert(
                    id,
                    Sample {
                        sent_at: Some(Instant::now()),
                        enqueue_ts,
                        ..Sample::default()
                    },
                );
                sent += 1;
            }
            last_send = Instant::now();
            next_round += args.interval;
        }

        client.check_health()?;
        for timed in client.poll_events_with_timing() {
            let id = event_client_order_id(&timed.event);
            if let Some(sample) = id.and_then(|id| samples.get_mut(id)) {
                sample.event_ms = sample.sent_at.map(|at| at.elapsed().as_secs_f64() * 1000.0);
                sample.receipt_observed_ts = timed.timing.receipt_observed_ts;
                sample.event_kind = Some(event_kind(&timed.event));
            }
        }
        for action in client.poll_action_lifecycle_timestamps() {
            if let Some(sample) = samples.get_mut(action.client_order_id.as_str()) {
                sample.rpc_start_ts = action.timing.rpc_submit_start_ts;
                sample.rpc_done_ts = action.timing.rpc_submit_done_ts;
                sample.receipt_poll_start_ts = action.timing.receipt_poll_start_ts;
            }
        }

        let done = samples.values().filter(|s| s.event_ms.is_some()).count();
        if sent == total && (done == total || Instant::now() > deadline_after_send(last_send)) {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }

    report(&samples);
    Ok(())
}

fn event_client_order_id(event: &algo_mm_venues::kuru::KuruOrderEvent) -> Option<&str> {
    use algo_mm_venues::kuru::KuruOrderEvent::*;
    match event {
        Accepted {
            client_order_id, ..
        }
        | Rejected {
            client_order_id, ..
        }
        | CancelAccepted {
            client_order_id, ..
        }
        | CancelRejected {
            client_order_id, ..
        }
        | ModifyAccepted {
            client_order_id, ..
        } => Some(client_order_id.as_str()),
        _ => None,
    }
}

fn event_kind(event: &algo_mm_venues::kuru::KuruOrderEvent) -> String {
    use algo_mm_venues::kuru::KuruOrderEvent::*;
    match event {
        CancelRejected { reason, .. } => format!("CancelRejected({reason})"),
        CancelAccepted { .. } => "CancelAccepted".to_owned(),
        other => format!("unexpected {other:?}"),
    }
}

fn ms_between(start: Option<u64>, end: Option<u64>) -> Option<f64> {
    Some(end?.checked_sub(start?)? as f64 / 1e6)
}

type Metric = fn(&Sample) -> Option<f64>;

fn report(samples: &BTreeMap<String, Sample>) {
    let missing = samples.values().filter(|s| s.event_ms.is_none()).count();
    println!("actions={} missing_events={missing}", samples.len());
    let mut kinds: BTreeMap<&str, usize> = BTreeMap::new();
    for kind in samples.values().filter_map(|s| s.event_kind.as_deref()) {
        *kinds.entry(kind).or_default() += 1;
    }
    println!("events={kinds:?}");
    let rows: [(&str, Metric); 5] = [
        ("end_to_end", |s| s.event_ms),
        ("queue_wait", |s| {
            ms_between(Some(s.enqueue_ts), s.rpc_start_ts)
        }),
        ("send_rpc", |s| ms_between(s.rpc_start_ts, s.rpc_done_ts)),
        ("sent_to_first_poll", |s| {
            ms_between(s.rpc_done_ts, s.receipt_poll_start_ts)
        }),
        ("sent_to_receipt", |s| {
            ms_between(s.rpc_done_ts, s.receipt_observed_ts)
        }),
    ];
    for (label, value) in rows {
        let mut values: Vec<f64> = samples.values().filter_map(value).collect();
        if values.is_empty() {
            continue;
        }
        values.sort_by(f64::total_cmp);
        let pct = |p: f64| values[((values.len() - 1) as f64 * p).round() as usize];
        println!(
            "{label:>20}: n={:4} p10={:7.1}ms p50={:7.1}ms p90={:7.1}ms max={:7.1}ms",
            values.len(),
            pct(0.10),
            pct(0.50),
            pct(0.90),
            values[values.len() - 1],
        );
    }
}
