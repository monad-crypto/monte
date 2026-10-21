//! HelloTrade order entry over its trading websocket, on a worker thread.
//!
//! Startup reads the instrument's units from the public `instruments`
//! channel, refuses an account that already has resting orders on it, then
//! authenticates and subscribes to execution reports. After that the worker
//! sends the strategy's requests, paced under the venue's request rate, and
//! turns replies and execution reports into order events.
//!
//! A replace is sent as a cancel and then a new order. HelloTrade's own
//! `replaceOrder` keeps the order's IDs, which the order manager's separate
//! parent and child orders cannot follow.
//!
//! Anything the order state cannot account for is fatal, and so is a lost or
//! silent connection: missed execution reports would leave the position
//! wrong. On a fatal, the worker cancels every order on the instrument, over a
//! fresh session if the old one is gone, so nothing is left resting while the
//! strategy shuts down.

use super::instrument::{Instrument, OrderUnits};
use super::orders::{CancelAction, HelloTradeFeeRates, HelloTradeOrders};
use super::signing::HelloTradeSigner;
use crate::evm::eip712::Eip712Domain;
use crate::worker::{COMMAND_CAPACITY, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns};
use algo_mm_core::InstrumentId;
use algo_mm_execution::ExecutionError;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::future::Future;
use std::sync::mpsc as std_mpsc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until, timeout};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Bounds connecting and each step of the session handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// How long startup may take in all before the venue gives up.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
/// The venue drops a connection idle for 30 s; ping well inside that.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
/// No frame at all for this long means the connection is dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(30);
/// HelloTrade allows 20 requests in any rolling second per wallet; keep a
/// margin for clock differences.
const REQUESTS_PER_SECOND: usize = 18;
/// How long a closing cancel-all waits for its acknowledgment.
const CANCEL_ALL_TIMEOUT: Duration = Duration::from_secs(5);

/// Everything the venue needs to trade one HelloTrade instrument.
#[derive(Clone)]
pub struct HelloTradeLiveConfig {
    pub instrument: InstrumentId,
    /// HelloTrade's symbol for the instrument, e.g. `BTC`.
    pub native_id: String,
    pub tick_size: f64,
    pub trading_url: String,
    pub market_data_url: String,
    pub api_url: String,
    pub vault_domain: Eip712Domain,
    pub private_key_hex: String,
    pub fees: HelloTradeFeeRates,
}

/// Check the account, open the session, and start the venue. Sends no order.
pub fn connect_hellotrade_live_venue(
    config: HelloTradeLiveConfig,
) -> Result<WorkerVenue, ExecutionError> {
    let signer = HelloTradeSigner::new(&config.private_key_hex, &config.vault_domain)
        .map_err(ExecutionError::new)?;
    check_no_resting_orders(&config.api_url, &signer.account_hex(), &config.native_id)
        .map_err(ExecutionError::new)?;
    spawn_live_venue(config, signer)
}

/// Start the worker and wait for its session to open.
pub(crate) fn spawn_live_venue(
    config: HelloTradeLiveConfig,
    signer: HelloTradeSigner,
) -> Result<WorkerVenue, ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
    let venue = WorkerVenue::spawn("HelloTrade", "hellotrade-venue", commands, move |output| {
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
        runtime.block_on(run_worker(config, signer, command_rx, output, ready_tx));
    })?;
    match ready_rx.recv_timeout(STARTUP_TIMEOUT) {
        Ok(Ok(())) => Ok(venue),
        Ok(Err(error)) => Err(ExecutionError::new(format!("HelloTrade startup: {error}"))),
        Err(_) => Err(ExecutionError::new("HelloTrade startup timed out")),
    }
}

async fn run_worker(
    config: HelloTradeLiveConfig,
    signer: HelloTradeSigner,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    ready: std_mpsc::SyncSender<Result<(), String>>,
) {
    let startup = async {
        let instrument = fetch_instrument(&config.market_data_url, &config.native_id).await?;
        let units = OrderUnits::new(&config.native_id, &instrument)?;
        units.check_tick_size(config.tick_size)?;
        let mut orders = HelloTradeOrders::new(
            config.instrument.clone(),
            units,
            signer,
            config.fees,
            now_timestamp_ns(),
        );
        let socket = open_session(&config.trading_url, &mut orders, true).await?;
        Ok::<_, String>((orders, socket))
    }
    .await;
    let (orders, socket) = match startup {
        Ok(session) => {
            let _ = ready.send(Ok(()));
            session
        }
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    Session {
        trading_url: config.trading_url,
        orders,
        socket,
        commands,
        output,
        outbox: VecDeque::new(),
        rate: RequestRate::default(),
        last_frame: Instant::now(),
    }
    .run()
    .await;
}

enum SessionEnd {
    /// The strategy dropped the venue.
    Shutdown,
    Fatal {
        error: ExecutionError,
        /// The socket can still carry a cancel-all.
        connected: bool,
    },
}

struct Session {
    trading_url: String,
    orders: HelloTradeOrders,
    socket: Socket,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    /// Requests waiting for room under the request rate, oldest first.
    outbox: VecDeque<Value>,
    rate: RequestRate,
    last_frame: Instant,
}

impl Session {
    async fn run(mut self) {
        match self.trade().await {
            SessionEnd::Shutdown => {
                // Graceful shutdown cancels each order; this catches any left.
                if self.orders.has_open_orders() {
                    let _ = self.cancel_all_on_socket().await;
                }
                let _ = self.socket.close(None).await;
            }
            SessionEnd::Fatal { error, connected } => {
                eprintln!("HelloTrade venue stopping: {error}");
                self.output.stop(error);
                let cancelled = if connected {
                    self.cancel_all_on_socket().await
                } else {
                    Err("connection lost".to_owned())
                };
                if let Err(first) = cancelled {
                    if let Err(error) = self.cancel_all_on_new_session().await {
                        eprintln!(
                            "HelloTrade could not cancel resting orders ({first}; then {error}); \
                             check the account by hand"
                        );
                    }
                }
                // Requests already queued are dropped; the venue refuses more.
                while self.commands.recv().await.is_some() {}
            }
        }
    }

    async fn trade(&mut self) -> SessionEnd {
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        loop {
            if let Err(end) = self.flush().await {
                return end;
            }
            let wake = if self.outbox.is_empty() {
                None
            } else {
                self.rate.ready_at(Instant::now())
            };
            tokio::select! {
                frame = self.socket.next() => {
                    if let Err(end) = self.on_frame(frame).await {
                        return end;
                    }
                }
                command = self.commands.recv() => match command {
                    Some(command) => self.on_command(command),
                    None => return SessionEnd::Shutdown,
                },
                _ = sleep_until(wake.unwrap_or_else(Instant::now)), if wake.is_some() => {}
                _ = heartbeat.tick() => {
                    if self.last_frame.elapsed() > SILENCE_LIMIT {
                        return fatal_disconnected(format!(
                            "HelloTrade sent nothing for {}s",
                            SILENCE_LIMIT.as_secs()
                        ));
                    }
                    if let Err(error) = self.socket.send(Message::Ping(Vec::new().into())).await {
                        return fatal_disconnected(format!("HelloTrade ping failed: {error}"));
                    }
                }
            }
        }
    }

    fn on_command(&mut self, command: WorkerCommand) {
        let now = now_timestamp_ns();
        match &command {
            WorkerCommand::Submit(request) => match self.orders.submit(request, now) {
                Ok(message) => self.outbox.push_back(message),
                Err(reason) => self.output.emit_all(command.rejected(now, reason)),
            },
            WorkerCommand::Cancel(request) => match self.orders.cancel(request, now) {
                CancelAction::Send(message) => self.outbox.push_back(message),
                CancelAction::Deferred => {}
                CancelAction::Refused(reason) => {
                    self.output.emit_all(command.rejected(now, reason));
                }
            },
            WorkerCommand::Replace(request) => {
                self.on_command(WorkerCommand::Cancel(request.cancel.clone()));
                self.on_command(WorkerCommand::Submit(request.submit.clone()));
            }
        }
    }

    async fn on_frame(
        &mut self,
        frame: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    ) -> Result<(), SessionEnd> {
        self.last_frame = Instant::now();
        let text = match frame {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Ping(payload))) => {
                return self
                    .socket
                    .send(Message::Pong(payload))
                    .await
                    .map_err(|error| {
                        fatal_disconnected(format!("HelloTrade pong failed: {error}"))
                    });
            }
            Some(Ok(Message::Close(frame))) => {
                return Err(fatal_disconnected(format!(
                    "HelloTrade closed the connection: {frame:?}"
                )));
            }
            Some(Ok(_)) => return Ok(()),
            Some(Err(error)) => {
                return Err(fatal_disconnected(format!(
                    "HelloTrade connection failed: {error}"
                )));
            }
            None => return Err(fatal_disconnected("HelloTrade connection ended".to_owned())),
        };
        let message: Value = serde_json::from_str(&text).map_err(|error| SessionEnd::Fatal {
            error: ExecutionError::new(format!("HelloTrade sent invalid JSON ({error}): {text}")),
            connected: true,
        })?;
        let reaction = self
            .orders
            .on_message(&message, now_timestamp_ns())
            .map_err(|error| SessionEnd::Fatal {
                error,
                connected: true,
            })?;
        self.output.emit_all(reaction.events);
        self.outbox.extend(reaction.send);
        Ok(())
    }

    /// Send queued requests while the request rate has room.
    async fn flush(&mut self) -> Result<(), SessionEnd> {
        while !self.outbox.is_empty() && self.rate.ready_at(Instant::now()).is_none() {
            let message = self.outbox.pop_front().expect("outbox is not empty");
            self.rate.record(Instant::now());
            if let Err(error) = send_json(&mut self.socket, &message).await {
                return Err(fatal_disconnected(format!(
                    "HelloTrade send failed: {error}"
                )));
            }
        }
        Ok(())
    }

    async fn cancel_all_on_socket(&mut self) -> Result<(), String> {
        let message = self.orders.cancel_all(now_timestamp_ns())?;
        cancel_all(&mut self.socket, &message).await
    }

    async fn cancel_all_on_new_session(&mut self) -> Result<(), String> {
        let mut socket = open_session(&self.trading_url, &mut self.orders, false).await?;
        let message = self.orders.cancel_all(now_timestamp_ns())?;
        let result = cancel_all(&mut socket, &message).await;
        let _ = socket.close(None).await;
        result
    }
}

fn fatal_disconnected(message: String) -> SessionEnd {
    SessionEnd::Fatal {
        error: ExecutionError::new(message),
        connected: false,
    }
}

async fn cancel_all(socket: &mut Socket, message: &Value) -> Result<(), String> {
    send_json(socket, message)
        .await
        .map_err(|error| error.to_string())?;
    let reply = expect_reply(socket, "massCanceled", CANCEL_ALL_TIMEOUT).await?;
    eprintln!(
        "HelloTrade cancelled {} resting orders",
        reply["numberOfOrders"]
    );
    Ok(())
}

/// Connect, authenticate, and optionally subscribe to execution reports.
async fn open_session(
    url: &str,
    orders: &mut HelloTradeOrders,
    subscribe: bool,
) -> Result<Socket, String> {
    let mut socket = connect(url).await?;
    let authenticate = orders.authenticate(now_timestamp_ns())?;
    send_json(&mut socket, &authenticate)
        .await
        .map_err(|error| error.to_string())?;
    expect_reply(&mut socket, "authenticateSuccess", HANDSHAKE_TIMEOUT).await?;
    if subscribe {
        send_json(&mut socket, &json!({"type": "subscribeTrading"}))
            .await
            .map_err(|error| error.to_string())?;
        expect_reply(&mut socket, "subscribeTradingSuccess", HANDSHAKE_TIMEOUT).await?;
    }
    Ok(socket)
}

/// The instrument's metadata from the public `instruments` channel.
async fn fetch_instrument(url: &str, native_id: &str) -> Result<Instrument, String> {
    let mut socket = connect(url).await?;
    send_json(
        &mut socket,
        &json!({"type": "subscribe", "channel": "instruments"}),
    )
    .await
    .map_err(|error| error.to_string())?;
    let found = within(HANDSHAKE_TIMEOUT, "the instrument list", async {
        loop {
            let message = next_json(&mut socket).await?;
            if message["type"] == "error" {
                return Err(format!(
                    "HelloTrade instruments subscription failed: {message}"
                ));
            }
            if message["type"] != "marketData" || message["channel"] != "instruments" {
                continue;
            }
            let data = &message["data"];
            if data["lastMessage"] == "Y" {
                return Err(format!("HelloTrade does not list instrument {native_id}"));
            }
            if data["symbol"] == native_id {
                return Instrument::parse(data)
                    .map_err(|error| format!("HelloTrade {native_id} metadata: {error}"));
            }
        }
    })
    .await;
    let _ = socket.close(None).await;
    found
}

/// Refuse to start over resting orders: this strategy did not place them, so
/// it could neither track their fills nor cancel them on shutdown.
fn check_no_resting_orders(api_url: &str, account: &str, native_id: &str) -> Result<(), String> {
    let url = format!(
        "{}/open_orders?wallet={}",
        api_url.trim_end_matches('/'),
        account.to_ascii_lowercase()
    );
    let response: Value = reqwest::blocking::Client::builder()
        .timeout(HANDSHAKE_TIMEOUT)
        .build()
        .and_then(|client| client.get(&url).send())
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .map_err(|error| format!("HelloTrade open orders: {error}"))?;
    let orders = response["orders"]
        .as_array()
        .ok_or_else(|| format!("HelloTrade open orders: unexpected reply {response}"))?;
    let resting = orders
        .iter()
        .filter(|order| order["instrument"] == native_id)
        .count();
    if resting > 0 {
        return Err(format!(
            "account {account} already has {resting} resting HelloTrade {native_id} orders; \
             cancel them before starting"
        ));
    }
    Ok(())
}

async fn connect(url: &str) -> Result<Socket, String> {
    let (socket, _) = within(HANDSHAKE_TIMEOUT, url, async {
        connect_async(url).await.map_err(|error| {
            // A refused upgrade says why in its body, e.g. that trading is
            // not available from this host's region.
            let body = match &error {
                tokio_tungstenite::tungstenite::Error::Http(response) => response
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

/// Read until a reply of type `expected`. An `error` reply fails the step;
/// anything else, such as the resting-order snapshot, is skipped.
async fn expect_reply(
    socket: &mut Socket,
    expected: &str,
    limit: Duration,
) -> Result<Value, String> {
    within(limit, expected, async {
        loop {
            let message = next_json(socket).await?;
            match message["type"].as_str() {
                Some(kind) if kind == expected => return Ok(message),
                Some("error") => return Err(describe_error(&message)),
                _ => {}
            }
        }
    })
    .await
}

fn describe_error(message: &Value) -> String {
    let code = message["code"].as_i64().unwrap_or_default();
    let text = message["message"].as_str().unwrap_or_default();
    match code {
        4015 => format!(
            "HelloTrade error 4015: this wallet has no app access; apply an invite code ({text})"
        ),
        _ => format!("HelloTrade error {code}: {text}"),
    }
}

async fn next_json(socket: &mut Socket) -> Result<Value, String> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                return serde_json::from_str(&text)
                    .map_err(|error| format!("HelloTrade sent invalid JSON ({error}): {text}"));
            }
            Some(Ok(Message::Ping(payload))) => {
                let _ = socket.send(Message::Pong(payload)).await;
            }
            Some(Ok(Message::Close(frame))) => {
                return Err(format!("HelloTrade closed the connection: {frame:?}"));
            }
            Some(Ok(_)) => {}
            Some(Err(error)) => return Err(format!("HelloTrade connection failed: {error}")),
            None => return Err("HelloTrade connection ended".to_owned()),
        }
    }
}

async fn send_json(
    socket: &mut Socket,
    message: &Value,
) -> Result<(), tokio_tungstenite::tungstenite::Error> {
    socket.send(Message::Text(message.to_string().into())).await
}

async fn within<T>(
    limit: Duration,
    what: &str,
    future: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    timeout(limit, future)
        .await
        .map_err(|_| format!("timed out waiting for {what}"))?
}

/// The requests sent in the last second, so the next waits for room.
#[derive(Default)]
struct RequestRate {
    sent: VecDeque<Instant>,
}

impl RequestRate {
    /// When the next request may go, or `None` if it may go now.
    fn ready_at(&mut self, now: Instant) -> Option<Instant> {
        while self
            .sent
            .front()
            .is_some_and(|sent| now.duration_since(*sent) >= Duration::from_secs(1))
        {
            self.sent.pop_front();
        }
        (self.sent.len() >= REQUESTS_PER_SECOND).then(|| self.sent[0] + Duration::from_secs(1))
    }

    fn record(&mut self, now: Instant) {
        self.sent.push_back(now);
    }
}
