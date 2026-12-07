//! What the venues whose order entry runs one websocket session on a worker
//! thread (HelloTrade, Hyperliquid, Kraken, Lighter, OKX, Binance, Bybit,
//! Coinbase) share: starting the worker, the socket and its frames, how a
//! session ends, and the pieces of recovering a lost connection that do not
//! depend on the venue.
//!
//! Each venue keeps its own session loop and recovery: how it pings, batches
//! requests, settles orders, and cancels on a fatal all differ.

use crate::worker::{CommandQueue, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns};
use algo_mm_execution::{ExecutionError, RejectReason};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::future::Future;
use std::sync::mpsc as std_mpsc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::tungstenite::{self, Message, Utf8Bytes};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};

pub(crate) type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Bounds opening a websocket.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const FIRST_RETRY: Duration = Duration::from_millis(250);
const LAST_RETRY: Duration = Duration::from_secs(5);

/// Start the venue's worker thread on a current-thread runtime of its own.
/// `start` runs there first and returns startup metadata `T` alongside the
/// session to run; `(venue, info)` is returned once it succeeds, or its error
/// once it fails or `startup_limit` passes.
pub(crate) fn spawn_session_with<T, F>(
    name: &'static str,
    thread_name: &str,
    commands: impl CommandQueue + 'static,
    startup_limit: Duration,
    start: impl FnOnce(&Runtime, WorkerOutput) -> Result<(T, F), String> + Send + 'static,
) -> Result<(WorkerVenue, T), ExecutionError>
where
    T: Send + 'static,
    F: Future<Output = ()>,
{
    let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
    let venue = WorkerVenue::spawn(name, thread_name, commands, move |output| {
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => {
                let _ = ready_tx.send(Err(format!("cannot start the async runtime: {error}")));
                return;
            }
        };
        match start(&runtime, output) {
            Ok((info, session)) => {
                let _ = ready_tx.send(Ok(info));
                runtime.block_on(session);
            }
            Err(error) => {
                let _ = ready_tx.send(Err(error));
            }
        }
    })?;
    match ready_rx.recv_timeout(startup_limit) {
        Ok(Ok(info)) => Ok((venue, info)),
        Ok(Err(error)) => Err(ExecutionError::new(format!("startup failed: {error}"))),
        Err(_) => Err(ExecutionError::new("startup timed out")),
    }
}

/// Start the venue's worker thread on a current-thread runtime of its own.
/// `start` runs there first and returns the session to run; the venue is
/// returned once it succeeds, or its error once it fails or `startup_limit`
/// passes.
pub(crate) fn spawn_session<F>(
    name: &'static str,
    thread_name: &str,
    commands: impl CommandQueue + 'static,
    startup_limit: Duration,
    start: impl FnOnce(&Runtime, WorkerOutput) -> Result<F, String> + Send + 'static,
) -> Result<WorkerVenue, ExecutionError>
where
    F: Future<Output = ()>,
{
    spawn_session_with(
        name,
        thread_name,
        commands,
        startup_limit,
        move |rt, out| start(rt, out).map(|session| ((), session)),
    )
    .map(|(venue, ())| venue)
}

/// Why a trading session ended.
pub(crate) enum SessionEnd {
    /// The strategy dropped the venue.
    Shutdown,
    /// The connection was lost or went silent; recovery may resume trading.
    Disconnected(String),
    Fatal {
        error: ExecutionError,
        /// The socket can still carry a cancel-all.
        connected: bool,
    },
}

pub(crate) fn disconnected(message: String) -> SessionEnd {
    SessionEnd::Disconnected(message)
}

/// A fatal error once the connection is gone.
pub(crate) fn fatal(error: ExecutionError) -> SessionEnd {
    SessionEnd::Fatal {
        error,
        connected: false,
    }
}

/// Why settling a lost connection's orders stopped short.
pub(crate) enum Interrupt {
    /// The new connection was lost too.
    Lost(String),
    /// The strategy dropped the venue.
    Shutdown,
    /// The venue's account disagrees with the order state: fatal.
    Failed(ExecutionError),
}

/// How long each phase of recovery may take before the venue gives up.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RecoveryLimits {
    /// Reconnecting, retried with backoff until this runs out.
    pub reconnect: Duration,
    /// Settling the orders and confirming the position, per reconnect.
    pub settle: Duration,
    /// Between reads of the venue's orders and account.
    pub poll: Duration,
}

impl Default for RecoveryLimits {
    fn default() -> Self {
        Self {
            reconnect: Duration::from_secs(60),
            settle: Duration::from_secs(30),
            poll: Duration::from_secs(1),
        }
    }
}

/// Run `attempt` until it succeeds, backing off between failures, while a
/// retry would still start before `deadline`; then its last error.
pub(crate) async fn retry_until<T>(
    deadline: Instant,
    what: &str,
    mut attempt: impl AsyncFnMut() -> Result<T, String>,
) -> Result<T, String> {
    let mut retry = FIRST_RETRY;
    loop {
        match attempt().await {
            Ok(value) => return Ok(value),
            Err(error) if Instant::now() + retry < deadline => {
                eprintln!("{what} failed ({error}); retrying in {retry:?}");
                sleep(retry).await;
                retry = (retry * 2).min(LAST_RETRY);
            }
            Err(error) => return Err(error),
        }
    }
}

/// One read of the account's position while recovery confirms it: `true`
/// once it is the `expected` position the fills add up to, `false` to read
/// again, and an error once `past_deadline` without a match. `text` writes a
/// position.
pub(crate) fn position_confirmed(
    venue: &str,
    read: Result<i128, String>,
    expected: i128,
    past_deadline: bool,
    text: impl Fn(i128) -> String,
) -> Result<bool, ExecutionError> {
    match read {
        Ok(position) if position == expected => Ok(true),
        Ok(position) if past_deadline => Err(ExecutionError::new(format!(
            "{venue} position is {}, but the fills add up to {}",
            text(position),
            text(expected)
        ))),
        Err(error) if past_deadline => Err(ExecutionError::new(format!(
            "cannot confirm the {venue} position: {error}"
        ))),
        Ok(_) => Ok(false),
        Err(error) => {
            eprintln!("{venue} account read failed: {error}");
            Ok(false)
        }
    }
}

/// POST the JSON text `body` to `url`, labelled `what` in errors. A refusal
/// carries the venue's reason in its body, so it is kept.
pub(crate) async fn post_json(
    client: &reqwest::Client,
    url: &str,
    what: &str,
    body: String,
) -> Result<Value, String> {
    let response = client
        .post(url)
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .map_err(|error| format!("{what}: {error}"))?;
    let status = response.status();
    let text = response
        .text()
        .await
        .map_err(|error| format!("{what}: {error}"))?;
    if !status.is_success() {
        return Err(format!("{what} refused ({status}): {text}"));
    }
    serde_json::from_str(&text).map_err(|error| format!("{what}: {error}: {text}"))
}

pub(crate) async fn connect(url: &str) -> Result<Socket, String> {
    let (socket, _) = within(CONNECT_TIMEOUT, url, async {
        connect_async_with_config(url, None, true).await.map_err(|error| {
            // A refused upgrade says why in its body, e.g. that trading is
            // not available from this host's region.
            let body = match &error {
                tungstenite::Error::Http(response) => response
                    .body()
                    .as_deref()
                    .map(|body| format!(": {}", String::from_utf8_lossy(body))),
                _ => None,
            };
            format!(
                "cannot connect to {url}: {error}{}",
                body.unwrap_or_default()
            )
        })
    })
    .await?;
    Ok(socket)
}

/// What one frame `socket` delivered means: its text, nothing (a ping, now
/// answered, or a frame of no interest), or the end of the connection, as
/// why it ended.
pub(crate) async fn read_frame(
    socket: &mut Socket,
    frame: Option<Result<Message, tungstenite::Error>>,
    venue: &str,
) -> Result<Option<Utf8Bytes>, String> {
    match frame {
        Some(Ok(Message::Text(text))) => Ok(Some(text)),
        Some(Ok(Message::Ping(payload))) => socket
            .send(Message::Pong(payload))
            .await
            .map(|()| None)
            .map_err(|error| format!("{venue} pong failed: {error}")),
        Some(Ok(Message::Close(frame))) => Err(format!("{venue} closed the connection: {frame:?}")),
        Some(Ok(_)) => Ok(None),
        Some(Err(error)) => Err(format!("{venue} connection failed: {error}")),
        None => Err(format!("{venue} connection ended")),
    }
}

/// The next text frame, as JSON.
pub(crate) async fn next_json(socket: &mut Socket, venue: &str) -> Result<Value, String> {
    loop {
        let frame = socket.next().await;
        if let Some(text) = read_frame(socket, frame, venue).await? {
            return serde_json::from_str(&text)
                .map_err(|error| format!("{venue} sent invalid JSON ({error}): {text}"));
        }
    }
}

pub(crate) async fn send_text(socket: &mut Socket, text: &str) -> Result<(), String> {
    socket
        .send(Message::Text(text.to_owned().into()))
        .await
        .map_err(|error| error.to_string())
}

pub(crate) async fn send_json(socket: &mut Socket, message: &Value) -> Result<(), String> {
    send_text(socket, &message.to_string()).await
}

/// `future`, or a timeout error naming `what` once `limit` passes.
pub(crate) async fn within<T>(
    limit: Duration,
    what: &str,
    future: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    timeout(limit, future)
        .await
        .map_err(|_| format!("timed out waiting for {what}"))?
}

/// Reject one command that arrived while the venue is recovering its
/// connection, and time it with default timing.
pub(crate) fn reject_command_during_recovery(
    command: WorkerCommand,
    output: &WorkerOutput,
    venue: &str,
) {
    let now = now_timestamp_ns();
    let reason = RejectReason::NotSent(format!("{venue} is recovering its connection"));
    output.emit_all(command.rejected(now, reason));
    output.answered_locally(&command);
}

/// Drain every command currently queued on `commands`, rejecting each with
/// `NotSent` and default timing. Returns `true` if the channel closed
/// (the strategy dropped the venue).
pub(crate) fn drain_commands_during_recovery(
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &WorkerOutput,
    venue: &str,
) -> bool {
    loop {
        match commands.try_recv() {
            Ok(command) => reject_command_during_recovery(command, output, venue),
            Err(mpsc::error::TryRecvError::Empty) => return false,
            Err(mpsc::error::TryRecvError::Disconnected) => return true,
        }
    }
}

/// Time every remaining command queued before or after a fatal error so no
/// deferred action record is ever stranded untimed.
pub(crate) async fn drain_commands_after_fatal(
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &WorkerOutput,
) {
    while let Some(command) = commands.recv().await {
        output.answered_locally(&command);
    }
}
