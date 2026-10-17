use algo_mm_market_data::live_consume::NatsClient;
use algo_mm_strategy::{StrategyEngine, StrategyMetrics, StrategyMode};
use serde::{Deserialize, Serialize};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[path = "strategy_control/log.rs"]
mod log;
#[path = "strategy_control/snapshot.rs"]
mod snapshot;
pub(crate) use log::{StrategyLog, StrategyLogEntry, action_entries, order_event_entry};
pub(crate) use snapshot::StrategyActionDiagnostics;
pub(crate) use snapshot::{StrategyStatusContext, StrategyStatusSnapshot, build_status_snapshot};

/// Status snapshots and log batches share this queue; a full queue drops the
/// newest message rather than stall the trading loop.
const TELEMETRY_QUEUE_CAPACITY: usize = 256;
const CONTROL_QUEUE_CAPACITY: usize = 16;
const CONTROL_RESPONSE_TIMEOUT: Duration = Duration::from_secs(2);
const CONTROL_RECONNECT_DELAY: Duration = Duration::from_secs(1);
const TELEMETRY_RECONNECT_DELAY: Duration = Duration::from_millis(500);

pub(crate) struct StrategyComms {
    pub(crate) telemetry: StrategyTelemetryHandle,
    pub(crate) control_rx: Receiver<PendingControlCommand>,
    pub(crate) context: StrategyStatusContext,
}

#[derive(Clone)]
pub(crate) struct StrategyTelemetryHandle {
    sender: SyncSender<TelemetryMessage>,
}

enum TelemetryMessage {
    Status(Box<StrategyStatusSnapshot>),
    Log(log::StrategyLogBatch),
    /// Acknowledged once every earlier message has been published or dropped.
    Flush(SyncSender<()>),
}

pub(crate) struct PendingControlCommand {
    pub(crate) command: StrategyControlCommand,
    pub(crate) response_tx: SyncSender<StrategyControlResponse>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub(crate) enum StrategyControlCommand {
    SetMode {
        mode: String,
    },
    SetDrawdownParams {
        drawdown_reduce: f64,
        drawdown_shutdown: f64,
    },
    ResetHighWaterMark,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct StrategyControlResponse {
    pub(crate) accepted: bool,
    pub(crate) message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) status: Option<StrategyStatusSnapshot>,
}

impl StrategyComms {
    pub(crate) fn start(
        nats_addr: impl Into<String>,
        strategy_id: impl Into<String>,
        prod_strategy_id: u64,
        status_subject: Option<String>,
        control_subject: Option<String>,
    ) -> Self {
        let nats_addr = nats_addr.into();
        let strategy_id = strategy_id.into();
        let status_subject = status_subject.unwrap_or_else(|| default_status_subject(&strategy_id));
        let control_subject =
            control_subject.unwrap_or_else(|| default_control_subject(&strategy_id));
        let session_id = new_strategy_session_id(&strategy_id);
        let context = StrategyStatusContext {
            strategy_id,
            prod_strategy_id,
            session_id,
            status_subject,
            control_subject,
        };
        let log_subject = default_log_subject(&context.strategy_id);

        let (telemetry_tx, telemetry_rx) = mpsc::sync_channel(TELEMETRY_QUEUE_CAPACITY);
        let (control_tx, control_rx) = mpsc::sync_channel(CONTROL_QUEUE_CAPACITY);

        {
            let addr = nats_addr.clone();
            let subject = context.status_subject.clone();
            thread::Builder::new()
                .name("strategy-status-publisher".to_owned())
                .spawn(move || telemetry_loop(addr, subject, log_subject, telemetry_rx))
                .expect("strategy telemetry thread must spawn");
        }

        {
            let addr = nats_addr;
            let subject = context.control_subject.clone();
            thread::Builder::new()
                .name("strategy-control-listener".to_owned())
                .spawn(move || control_loop(addr, subject, control_tx))
                .expect("strategy control thread must spawn");
        }

        Self {
            telemetry: StrategyTelemetryHandle {
                sender: telemetry_tx,
            },
            control_rx,
            context,
        }
    }
}

impl StrategyTelemetryHandle {
    pub(crate) fn publish(&self, snapshot: StrategyStatusSnapshot) {
        self.send(TelemetryMessage::Status(Box::new(snapshot)));
    }

    fn publish_log(&self, batch: log::StrategyLogBatch) {
        self.send(TelemetryMessage::Log(batch));
    }

    /// Wait up to `timeout` for queued telemetry to go out, so a final log entry
    /// is not lost when the process exits right after it.
    fn flush(&self, timeout: Duration) {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if self
            .sender
            .try_send(TelemetryMessage::Flush(ack_tx))
            .is_ok()
        {
            let _ = ack_rx.recv_timeout(timeout);
        }
    }

    fn send(&self, message: TelemetryMessage) {
        match self.sender.try_send(message) {
            Ok(()) | Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {}
        }
    }
}

pub(crate) fn apply_control_command(
    engine: &mut StrategyEngine,
    last_metrics: Option<StrategyMetrics>,
    command: &StrategyControlCommand,
) -> Result<&'static str, String> {
    match command {
        StrategyControlCommand::SetMode { mode } => {
            engine.strategy.state.mode = parse_settable_mode(mode)?;
            Ok("mode updated")
        }
        StrategyControlCommand::SetDrawdownParams {
            drawdown_reduce,
            drawdown_shutdown,
        } => {
            validate_drawdown_params(*drawdown_reduce, *drawdown_shutdown)?;
            engine.strategy.state.drawdown_params.drawdown_reduce = *drawdown_reduce;
            engine.strategy.state.drawdown_params.drawdown_shutdown = *drawdown_shutdown;
            Ok("drawdown parameters updated")
        }
        StrategyControlCommand::ResetHighWaterMark => {
            let Some(metrics) = last_metrics else {
                return Err("cannot reset high water mark before a valid PnL valuation".to_owned());
            };
            engine.strategy.state.high_water_mark = metrics.pnl;
            Ok("high water mark reset")
        }
    }
}

pub(crate) fn accepted_response(
    message: impl Into<String>,
    status: StrategyStatusSnapshot,
) -> StrategyControlResponse {
    StrategyControlResponse {
        accepted: true,
        message: message.into(),
        status: Some(status),
    }
}

pub(crate) fn rejected_response(message: impl Into<String>) -> StrategyControlResponse {
    StrategyControlResponse {
        accepted: false,
        message: message.into(),
        status: None,
    }
}

pub(crate) fn default_status_subject(strategy_id: &str) -> String {
    format!("strategy.{}.status", subject_token(strategy_id))
}

pub(crate) fn default_control_subject(strategy_id: &str) -> String {
    format!("strategy.{}.control", subject_token(strategy_id))
}

/// Not configurable: the viewer subscribes to `strategy.*.log`.
pub(crate) fn default_log_subject(strategy_id: &str) -> String {
    format!("strategy.{}.log", subject_token(strategy_id))
}

fn telemetry_loop(
    nats_addr: String,
    status_subject: String,
    log_subject: String,
    rx: Receiver<TelemetryMessage>,
) {
    let mut client = None;
    while let Ok(message) = rx.recv() {
        let (subject, payload) = match &message {
            TelemetryMessage::Status(snapshot) => (&status_subject, serde_json::to_vec(snapshot)),
            TelemetryMessage::Log(batch) => (&log_subject, serde_json::to_vec(batch)),
            TelemetryMessage::Flush(ack) => {
                let _ = ack.try_send(());
                continue;
            }
        };
        let payload = match payload {
            Ok(payload) => payload,
            Err(error) => {
                eprintln!("failed to serialize strategy telemetry: {error}");
                continue;
            }
        };
        if client.is_none() {
            client = connect_publisher(&nats_addr);
        }
        let Some(nats) = client.as_mut() else {
            thread::sleep(TELEMETRY_RECONNECT_DELAY);
            continue;
        };
        if let Err(error) = nats.publish(subject, &payload) {
            eprintln!("strategy telemetry publish failed: {error:#}");
            client = None;
        }
    }
}

fn control_loop(
    nats_addr: String,
    control_subject: String,
    command_tx: SyncSender<PendingControlCommand>,
) {
    loop {
        let mut client = match NatsClient::connect(
            &nats_addr,
            "algo-mm-strategy-control-listener",
            std::slice::from_ref(&control_subject),
        ) {
            Ok(client) => client,
            Err(error) => {
                eprintln!("strategy control connect failed: {error:#}");
                thread::sleep(CONTROL_RECONNECT_DELAY);
                continue;
            }
        };

        loop {
            let message = match client.next_message() {
                Ok(message) => message,
                Err(error) => {
                    eprintln!("strategy control listener failed: {error:#}");
                    break;
                }
            };
            let response = match serde_json::from_slice::<StrategyControlCommand>(&message.payload)
            {
                Ok(command) => dispatch_control(command, &command_tx),
                Err(error) => rejected_response(format!("invalid control command: {error}")),
            };
            if let Some(reply) = message.reply {
                if let Err(error) = publish_control_response(&mut client, &reply, &response) {
                    eprintln!("strategy control response publish failed: {error:#}");
                    break;
                }
            }
        }
        thread::sleep(CONTROL_RECONNECT_DELAY);
    }
}

fn dispatch_control(
    command: StrategyControlCommand,
    command_tx: &SyncSender<PendingControlCommand>,
) -> StrategyControlResponse {
    let (response_tx, response_rx) = mpsc::sync_channel(1);
    match command_tx.try_send(PendingControlCommand {
        command,
        response_tx,
    }) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            return rejected_response("strategy control queue is full");
        }
        Err(TrySendError::Disconnected(_)) => {
            return rejected_response("strategy control loop is not running");
        }
    }
    response_rx
        .recv_timeout(CONTROL_RESPONSE_TIMEOUT)
        .unwrap_or_else(|_| rejected_response("strategy control command timed out"))
}

fn publish_control_response(
    client: &mut NatsClient,
    reply: &str,
    response: &StrategyControlResponse,
) -> anyhow::Result<()> {
    let payload = serde_json::to_vec(response)?;
    client.publish(reply, &payload)
}

fn connect_publisher(nats_addr: &str) -> Option<NatsClient> {
    match NatsClient::connect(nats_addr, "algo-mm-strategy-status-publisher", &[]) {
        Ok(client) => Some(client),
        Err(error) => {
            eprintln!("strategy status publisher connect failed: {error:#}");
            None
        }
    }
}

fn parse_settable_mode(value: &str) -> Result<StrategyMode, String> {
    match normalized_token(value).as_str() {
        "normal" => Ok(StrategyMode::Normal),
        "reduceposition" | "reduce_position" => Ok(StrategyMode::ReducePosition),
        "stopped" => Ok(StrategyMode::Stopped),
        _ => Err(format!(
            "mode must be one of Normal, ReducePosition, or Stopped; got {value}"
        )),
    }
}

fn validate_drawdown_params(drawdown_reduce: f64, drawdown_shutdown: f64) -> Result<(), String> {
    for (name, value) in [
        ("drawdown_reduce", drawdown_reduce),
        ("drawdown_shutdown", drawdown_shutdown),
    ] {
        if !value.is_finite() || value < 0.0 {
            return Err(format!("{name} must be a finite non-negative number"));
        }
    }
    if drawdown_reduce > 0.0 && drawdown_shutdown > 0.0 && drawdown_reduce > drawdown_shutdown {
        return Err(
            "drawdown_reduce must be <= drawdown_shutdown when both are enabled".to_owned(),
        );
    }
    Ok(())
}

fn normalized_token(value: &str) -> String {
    value
        .trim()
        .chars()
        .filter(|ch| *ch != '-' && !ch.is_whitespace())
        .flat_map(char::to_lowercase)
        .collect()
}

fn subject_token(value: &str) -> String {
    let mut token = String::new();
    let mut last_was_separator = false;
    for ch in value.chars().flat_map(char::to_lowercase) {
        if ch.is_ascii_alphanumeric() {
            token.push(ch);
            last_was_separator = false;
        } else if !last_was_separator {
            token.push('_');
            last_was_separator = true;
        }
    }
    let token = token.trim_matches('_');
    if token.is_empty() {
        "default".to_owned()
    } else {
        token.to_owned()
    }
}

fn new_strategy_session_id(strategy_id: &str) -> String {
    format!(
        "{}-{}-{}",
        subject_token(strategy_id),
        std::process::id(),
        now_unix_nanos()
    )
}

fn now_unix_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}
