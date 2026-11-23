use crate::apply::apply_envelope;
use crate::config::ViewerConfig;
use crate::state::{SharedState, ViewerStrategy};
use crate::strategy_log::StrategyLogBatch;
use algo_mm_core::InstrumentId;
use algo_mm_engine::MarketDataEngine;
use algo_mm_market_data::live_consume::{
    NatsClient, envelope_instrument, parse_market_data_envelope,
};
use algo_mm_signals::{SignalGraph, SignalRegistry};
use anyhow::Result;
use std::collections::BTreeSet;
use std::thread;
use std::time::{Duration, Instant};

/// The viewer commonly reads a production NATS through an SSH tunnel, where
/// a payload can arrive well after its `MSG` line. It has no other work to do
/// between messages, so waiting is free here.
const TUNNELED_PAYLOAD_READ_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) fn nats_worker(config: ViewerConfig, shared: SharedState) {
    loop {
        shared.set_connection(
            "connecting",
            format!("connecting to NATS at {}", config.nats_label),
        );
        if let Err(error) = run_nats_once(&config, &shared) {
            eprintln!("LiveViewer NATS loop failed: {error:#}");
            shared.set_connection("disconnected", format!("{error:#}"));
        }
        // A new connection must seed every book again.
        shared.clear_books_except(&Default::default());
        shared.set_subjects(Vec::new());
        thread::sleep(Duration::from_secs(2));
    }
}

/// How long each discovery pass reads the live stream. Every message on the
/// configured subjects crosses the link while it does, so it is brief.
pub(crate) const DISCOVERY_WINDOW: Duration = Duration::from_secs(5);

/// How often discovery looks again.
const DISCOVERY_INTERVAL: Duration = Duration::from_secs(60);

/// List the instruments live on the configured subjects: every
/// [`DISCOVERY_INTERVAL`], read them for [`DISCOVERY_WINDOW`] on a connection
/// of its own and note every instrument an envelope names. The ladder
/// connection subscribes only to open ladders, so it cannot see the rest.
pub(crate) fn discovery_nats_worker(config: ViewerConfig, shared: SharedState) {
    if config.subjects.is_empty() {
        return;
    }
    loop {
        match discover_live_instruments(&config, DISCOVERY_WINDOW) {
            Ok(seen) => shared.note_live_instruments(seen),
            Err(error) => eprintln!("LiveViewer instrument discovery failed: {error:#}"),
        }
        thread::sleep(DISCOVERY_INTERVAL);
    }
}

/// The instruments the envelopes on the configured subjects name within
/// `window`.
pub(crate) fn discover_live_instruments(
    config: &ViewerConfig,
    window: Duration,
) -> Result<BTreeSet<String>> {
    let mut client = NatsClient::connect(
        &config.nats_addr,
        "algo-mm-live-viewer-discovery",
        &config.subjects,
    )?;
    client.set_payload_read_timeout(TUNNELED_PAYLOAD_READ_TIMEOUT);
    let deadline = Instant::now() + window;
    let mut seen = BTreeSet::new();
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(seen);
        }
        let Some(message) = client.next_message_timeout(remaining)? else {
            return Ok(seen);
        };
        // A heartbeat names nothing, and an envelope without an instrument is
        // reported by the ladder that opens it.
        if let Ok(Some(instrument)) = envelope_instrument(&message.payload) {
            seen.insert(instrument.to_string());
        }
    }
}

/// The subject an open ladder reads: its instrument's on one channel, within
/// what the configured subjects allow, or none if they allow none.
///
/// A ladder holds one book, so it reads one channel: `default` (finalized
/// blocks, for an on-chain venue) whenever the configuration allows it, else
/// the channel the configuration names. Subscribing to `md.<venue>.<symbol>.*`
/// would apply each update twice for an on-chain venue, once from `default`
/// and once from `proposed`, and interleave two publisher sessions.
pub(crate) fn ladder_subjects(instrument: &str, allowed: &[String]) -> Vec<String> {
    let subject = algo_mm_market_data::live_consume::market_data_subject_for_instrument(
        &InstrumentId::from(instrument),
        "default",
    );
    let prefix: Vec<_> = subject.split('.').take(3).collect();
    let mut channels = std::collections::BTreeSet::new();
    for pattern in allowed {
        let tokens: Vec<_> = pattern.split('.').collect();
        let mut matches = true;
        let mut tail = false;
        for (index, token) in prefix.iter().enumerate() {
            match tokens.get(index).copied() {
                Some(">") if index + 1 == tokens.len() => {
                    tail = true;
                    break;
                }
                Some("*") => {}
                Some(value) if value == *token => {}
                _ => {
                    matches = false;
                    break;
                }
            }
        }
        if !matches {
            continue;
        }
        let channel = match (tail, tokens.get(3).copied()) {
            (true, _) | (false, Some("*" | ">")) => DEFAULT_CHANNEL,
            (false, Some(channel)) if tokens.len() == 4 => channel,
            _ => continue,
        };
        channels.insert(channel);
    }
    let channel = match channels.contains(DEFAULT_CHANNEL) {
        true => Some(DEFAULT_CHANNEL),
        false => channels.into_iter().next(),
    };
    channel
        .map(|channel| vec![format!("{}.{channel}", prefix.join("."))])
        .unwrap_or_default()
}

/// The live stream channel every recorder publishes on; on-chain recorders
/// also publish `proposed`.
const DEFAULT_CHANNEL: &str = "default";

pub(crate) fn run_nats_once(config: &ViewerConfig, shared: &SharedState) -> Result<()> {
    let mut client = NatsClient::connect(&config.nats_addr, "algo-mm-live-viewer", &[])?;
    client.set_payload_read_timeout(TUNNELED_PAYLOAD_READ_TIMEOUT);
    let mut engines = std::collections::BTreeMap::<String, MarketDataEngine>::new();
    let mut subscriptions = std::collections::BTreeMap::<String, u64>::new();
    let mut disallowed = std::collections::BTreeSet::<String>::new();
    let mut next_sid = 1;
    let mut last_parse_error: Option<std::time::Instant> = None;
    let mut last_check = std::time::Instant::now() - Duration::from_secs(1);
    shared.set_subjects(Vec::new());
    shared.set_connection("connected", "waiting for open ladders");
    loop {
        if last_check.elapsed() >= Duration::from_millis(100) {
            last_check = std::time::Instant::now();
            let requested = shared.requested_instruments();
            let ladders: std::collections::BTreeMap<_, _> = requested
                .iter()
                .map(|instrument| {
                    (
                        instrument.clone(),
                        ladder_subjects(instrument, &config.subjects),
                    )
                })
                .collect();
            let desired: std::collections::BTreeSet<_> =
                ladders.values().flatten().cloned().collect();
            let removed: Vec<_> = subscriptions
                .keys()
                .filter(|subject| !desired.contains(*subject))
                .cloned()
                .collect();
            let changed = !removed.is_empty()
                || desired
                    .iter()
                    .any(|subject| !subscriptions.contains_key(subject))
                || ladders.len() != engines.len() + disallowed.len();
            for subject in removed {
                client.unsubscribe(subscriptions.remove(&subject).unwrap())?;
            }
            // A ladder the configured subjects exclude never receives data;
            // report it rather than keep an engine for it.
            disallowed = ladders
                .iter()
                .filter(|(_, subjects)| subjects.is_empty())
                .map(|(instrument, _)| instrument.clone())
                .collect();
            engines.retain(|instrument, _| {
                ladders.contains_key(instrument) && !disallowed.contains(instrument)
            });
            for instrument in ladders.keys().filter(|i| !disallowed.contains(*i)) {
                engines.entry(instrument.clone()).or_insert_with(|| {
                    let registry = SignalRegistry::with_builtins();
                    let graph =
                        SignalGraph::from_configs(&[], &registry).expect("empty signal graph");
                    MarketDataEngine::new(graph, Vec::<InstrumentId>::new())
                });
            }
            for subject in desired {
                if !subscriptions.contains_key(&subject) {
                    client.subscribe(&subject, next_sid)?;
                    subscriptions.insert(subject, next_sid);
                    next_sid += 1;
                }
            }
            if changed {
                shared.clear_books_except(&requested);
                shared.set_subjects(subscriptions.keys().cloned().collect());
                shared.set_connection("connected", subscription_message(&ladders, &disallowed));
            }
        }
        let Some(message) = client.next_message_timeout(Duration::from_millis(100))? else {
            continue;
        };
        // The socket can still contain messages queued before UNSUB. Do not
        // seed a reopened ladder from its previous subscription.
        if !subscriptions
            .values()
            .any(|sid| *sid == message.subscription_id)
        {
            continue;
        }
        match parse_market_data_envelope(&message.payload) {
            Ok(Some(envelope)) => {
                if let Some(engine) = engines.get_mut(envelope.meta.instrument.as_str()) {
                    if let Some(applied) = apply_envelope(envelope, engine, config.book_depth)? {
                        shared.apply_books(applied);
                    }
                }
            }
            Ok(None) => {}
            Err(error) => {
                eprintln!(
                    "failed to parse market data envelope on {}: {error:#}",
                    message.subject
                );
                // Show it too, or a feed that never parses looks like a quiet
                // one. Once a second is enough to notice without flooding.
                if last_parse_error.is_none_or(|at| at.elapsed() >= Duration::from_secs(1)) {
                    last_parse_error = Some(std::time::Instant::now());
                    shared.set_connection(
                        "connected",
                        format!("bad envelope on {}: {error:#}", message.subject),
                    );
                }
            }
        }
    }
}

pub(crate) fn subscription_message(
    ladders: &std::collections::BTreeMap<String, Vec<String>>,
    disallowed: &std::collections::BTreeSet<String>,
) -> String {
    let mut message = if ladders.is_empty() {
        "waiting for open ladders".to_owned()
    } else {
        format!(
            "waiting for data on {} ladders",
            ladders.len() - disallowed.len()
        )
    };
    if !disallowed.is_empty() {
        message.push_str(&format!(
            "; not allowed by --subject: {}",
            disallowed.iter().cloned().collect::<Vec<_>>().join(", ")
        ));
    }
    message
}

pub(crate) fn strategy_nats_worker(config: ViewerConfig, shared: SharedState) {
    if config.strategy_subjects.is_empty() {
        return;
    }
    loop {
        match run_strategy_nats_once(&config, &shared) {
            Ok(()) => {
                eprintln!("LiveViewer strategy status connection closed");
            }
            Err(error) => {
                eprintln!("LiveViewer strategy status loop failed: {error:#}");
            }
        }
        thread::sleep(Duration::from_secs(2));
    }
}

fn run_strategy_nats_once(config: &ViewerConfig, shared: &SharedState) -> Result<()> {
    let mut subjects = config.strategy_subjects.clone();
    subjects.sort();
    subjects.dedup();
    let mut client =
        NatsClient::connect(&config.nats_addr, "algo-mm-live-viewer-strategy", &subjects)?;

    loop {
        let message = client.next_message()?;
        match parse_strategy_message(&message.payload) {
            Ok(Some(StrategyMessage::Status(strategy))) => shared.apply_strategy(*strategy),
            Ok(Some(StrategyMessage::Log(batch))) => shared.apply_strategy_log(batch),
            Ok(None) => {}
            Err(error) => {
                eprintln!(
                    "failed to parse strategy message on {}: {error:#}",
                    message.subject
                );
            }
        }
    }
}

enum StrategyMessage {
    Status(Box<ViewerStrategy>),
    Log(StrategyLogBatch),
}

fn parse_strategy_message(payload: &[u8]) -> Result<Option<StrategyMessage>> {
    let value: serde_json::Value = serde_json::from_slice(payload)?;
    match value
        .get("message_type")
        .and_then(serde_json::Value::as_str)
    {
        Some("strategy_status") => Ok(Some(StrategyMessage::Status(Box::new(
            serde_json::from_value(value)?,
        )))),
        Some("strategy_log") => Ok(Some(StrategyMessage::Log(serde_json::from_value(value)?))),
        _ => Ok(None),
    }
}
