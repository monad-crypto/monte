use crate::apply::apply_envelope;
use crate::config::ViewerConfig;
use crate::state::{SharedState, ViewerStrategy};
use crate::strategy_log::StrategyLogBatch;
use algo_mm_core::InstrumentId;
use algo_mm_engine::MarketDataEngine;
use algo_mm_market_data::live_consume::{NatsClient, parse_market_data_envelope};
use algo_mm_valuation::{SignalRegistry, ValuationRuntime};
use anyhow::Result;
use std::thread;
use std::time::Duration;

pub(crate) fn nats_worker(config: ViewerConfig, shared: SharedState) {
    let registry = SignalRegistry::with_builtins();
    let valuation =
        ValuationRuntime::from_configs(&[], &registry).expect("empty valuation runtime must build");
    let mut engine = MarketDataEngine::new(valuation, Vec::<InstrumentId>::new());

    loop {
        shared.set_connection(
            "connecting",
            format!("connecting to NATS at {}", config.nats_label),
        );
        match run_nats_once(&config, &shared, &mut engine) {
            Ok(()) => {
                shared.set_connection("disconnected", "NATS connection closed");
            }
            Err(error) => {
                eprintln!("market data viewer NATS loop failed: {error:#}");
                shared.set_connection("disconnected", format!("{error:#}"));
            }
        }
        thread::sleep(Duration::from_secs(2));
    }
}

fn run_nats_once(
    config: &ViewerConfig,
    shared: &SharedState,
    engine: &mut MarketDataEngine,
) -> Result<()> {
    let mut subjects = config.subjects.clone();
    subjects.sort();
    subjects.dedup();
    let mut client =
        NatsClient::connect(&config.nats_addr, "algo-mm-market-data-viewer", &subjects)?;
    shared.set_connection(
        "connected",
        format!("subscribed to {}", subjects.join(", ")),
    );

    loop {
        let message = client.next_message()?;
        if let Ok(Some(strategy)) = parse_strategy_status(&message.payload) {
            shared.apply_strategy(strategy);
            continue;
        }
        match parse_market_data_envelope(&message.payload) {
            Ok(Some(envelope)) => {
                if let Some(applied) = apply_envelope(envelope, engine, config.book_depth)? {
                    shared.apply_books(applied);
                }
            }
            Ok(None) => {}
            Err(error) => {
                eprintln!(
                    "failed to parse market data envelope on {}: {error:#}",
                    message.subject
                );
                shared.set_connection("connected", format!("bad envelope: {error:#}"));
            }
        }
    }
}

pub(crate) fn strategy_nats_worker(config: ViewerConfig, shared: SharedState) {
    if config.strategy_subjects.is_empty() {
        return;
    }
    loop {
        match run_strategy_nats_once(&config, &shared) {
            Ok(()) => {
                eprintln!("market data viewer strategy status connection closed");
            }
            Err(error) => {
                eprintln!("market data viewer strategy status loop failed: {error:#}");
            }
        }
        thread::sleep(Duration::from_secs(2));
    }
}

fn run_strategy_nats_once(config: &ViewerConfig, shared: &SharedState) -> Result<()> {
    let mut subjects = config.strategy_subjects.clone();
    subjects.sort();
    subjects.dedup();
    let mut client = NatsClient::connect(
        &config.nats_addr,
        "algo-mm-market-data-viewer-strategy",
        &subjects,
    )?;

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

fn parse_strategy_status(payload: &[u8]) -> Result<Option<ViewerStrategy>> {
    let value: serde_json::Value = serde_json::from_slice(payload)?;
    let message_type = value
        .get("message_type")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    if message_type != "strategy_status" {
        return Ok(None);
    }
    Ok(Some(serde_json::from_value(value)?))
}
