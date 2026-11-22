//! Recovering a lost trading connection without stopping the strategy.
//!
//! Execution reports sent while the connection was down are gone: a new
//! session's snapshot lists only the orders still resting, not the fills in
//! between. So recovery first makes the account's orders final, then reads
//! how each ended:
//!
//! 1. Reconnect, authenticate, subscribe, and cancel every order on the
//!    instrument. After that no order of ours can fill or change.
//! 2. Settle each open order from the REST order history, once that shows it
//!    ended: the history lags the venue by seconds, and an order it still
//!    shows live is read again. Fills the reports missed come out as one fill
//!    per order (see [`HelloTradeOrders::settle`]).
//! 3. Check that the account's position is what the reported fills add up
//!    to. A mismatch means something was missed, and is fatal.
//!
//! A placement still queued when the connection dropped never went out, so it
//! is rejected at once. One sent but never acknowledged may or may not have
//! arrived; if the history never shows it, it is rejected, and the position
//! check covers the case where it filled after all.
//!
//! While recovering, the session still answers the venue's pings so the new
//! connection is not dropped as idle. The strategy's submits are refused
//! rather than queued, so no quote goes out at a stale price, and its cancels
//! are recorded as requested: the cancel-all already covers them.

use super::{HANDSHAKE_TIMEOUT, Session, SessionEnd, Socket, cancel_all, open_session};
use crate::hellotrade::orders::{CancelAction, HelloTradeOrders};
use crate::worker::{WorkerCommand, now_timestamp_ns};
use algo_mm_execution::{ExecutionError, RejectReason};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::HashSet;
use std::time::Duration;
use tokio::time::{Instant, sleep};
use tokio_tungstenite::tungstenite::Message;

/// How long each phase of recovery may take before the venue gives up.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RecoveryLimits {
    /// Reconnecting, retried with backoff until this runs out.
    pub reconnect: Duration,
    /// Settling the orders and confirming the position, per reconnect. The
    /// order history has lagged the venue by up to about 6 s.
    pub settle: Duration,
    /// Between reads of the order history and the account.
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

const FIRST_RETRY: Duration = Duration::from_millis(250);
const LAST_RETRY: Duration = Duration::from_secs(5);

/// HelloTrade's REST API for one wallet: public reads, and the signed leverage
/// update.
pub(crate) struct Rest {
    client: reqwest::Client,
    api_url: String,
    wallet: String,
}

impl Rest {
    pub(crate) fn new(api_url: &str, wallet: String) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .timeout(HANDSHAKE_TIMEOUT)
            .build()
            .map_err(|error| format!("cannot build the HelloTrade REST client: {error}"))?;
        Ok(Self {
            client,
            api_url: api_url.trim_end_matches('/').to_owned(),
            wallet,
        })
    }

    async fn get(&self, path: &str) -> Result<Value, String> {
        let url = format!("{}/{path}", self.api_url);
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|error| format!("HelloTrade {path}: {error}"))?;
        response
            .json()
            .await
            .map_err(|error| format!("HelloTrade {path}: {error}"))
    }

    /// POST `body`; a refusal carries HelloTrade's reason in its body.
    async fn post(&self, path: &str, body: &Value) -> Result<Value, String> {
        let url = format!("{}/{path}", self.api_url);
        let response = self
            .client
            .post(&url)
            .json(body)
            .send()
            .await
            .map_err(|error| format!("HelloTrade {path}: {error}"))?;
        let status = response.status();
        let text = response
            .text()
            .await
            .map_err(|error| format!("HelloTrade {path}: {error}"))?;
        if !status.is_success() {
            return Err(format!("HelloTrade {path} refused ({status}): {text}"));
        }
        serde_json::from_str(&text).map_err(|error| format!("HelloTrade {path}: {error}: {text}"))
    }

    /// Set the instrument's cross-margin leverage, and wait until the account
    /// shows it. A flat account lists no leverage, so the update is then
    /// taken as applied once HelloTrade accepts it.
    pub(crate) async fn set_leverage(
        &self,
        orders: &mut HelloTradeOrders,
        leverage: u32,
        poll: Duration,
    ) -> Result<(), String> {
        let body = orders.leverage_update(leverage, now_timestamp_ns())?;
        let instrument = body["instrument"].as_str().unwrap_or_default();
        let reply = self.post("update_leverage", &body).await?;
        if reply["status"] != "Submitted" {
            return Err(format!(
                "HelloTrade update_leverage: unexpected reply {reply}"
            ));
        }
        let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
        loop {
            let summary = self
                .get(&format!("account_summary?wallet={}", self.wallet))
                .await?;
            match orders.summary_leverage(&summary)? {
                None => {
                    eprintln!(
                        "HelloTrade: set {instrument} leverage to {leverage}x; the account has no position to show it"
                    );
                    return Ok(());
                }
                Some(read) if read == f64::from(leverage) => {
                    eprintln!("HelloTrade: {instrument} leverage is {leverage}x");
                    return Ok(());
                }
                Some(read) if Instant::now() >= deadline => {
                    return Err(format!(
                        "HelloTrade {instrument} leverage is still {read}x, not the configured {leverage}x"
                    ));
                }
                Some(_) => sleep(poll).await,
            }
        }
    }

    /// The order history's record of an order, if it has one yet.
    async fn order(&self, trader_order_id: u64) -> Result<Option<Value>, String> {
        let reply = self
            .get(&format!(
                "historic/orders?wallet={}&traderOrderId={trader_order_id}",
                self.wallet
            ))
            .await?;
        let orders = reply["orders"]
            .as_array()
            .ok_or_else(|| format!("HelloTrade historic/orders: unexpected reply {reply}"))?;
        Ok(orders
            .iter()
            .find(|order| order["traderOrderId"].as_u64() == Some(trader_order_id))
            .cloned())
    }

    /// The account's position in the instrument, in quantity units.
    pub(crate) async fn position(&self, orders: &HelloTradeOrders) -> Result<i128, String> {
        let summary = self
            .get(&format!("account_summary?wallet={}", self.wallet))
            .await?;
        orders.summary_position(&summary)
    }
}

/// Why settling stopped short.
enum Interrupt {
    /// The new connection was lost too.
    Lost(String),
    /// The strategy dropped the venue.
    Shutdown,
    /// The venue's account disagrees with the order state: fatal.
    Failed(ExecutionError),
}

impl Session {
    /// Reconnect and settle every open order. An error ends the session.
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        eprintln!(
            "HelloTrade connection lost ({reason}); reconnecting to settle {} open orders",
            self.orders.open_orders().len()
        );
        // What is still queued never went out: those placements never
        // reached the venue, and the cancel-all covers those cancels.
        let now = now_timestamp_ns();
        for message in std::mem::take(&mut self.outbox) {
            if message["type"] == "placeOrder" {
                let id = message["traderOrderId"]
                    .as_u64()
                    .expect("placements carry an ID");
                let rejected = self.orders.lose(id, now).map_err(fatal)?;
                self.output.emit(rejected);
            }
        }
        let started = Instant::now();
        loop {
            self.reconnect(started + self.limits.reconnect).await?;
            // Each attempt settles over a window of its own: the cancel-all
            // it just sent takes as long to reach the order history as the
            // first one did.
            let deadline = Instant::now() + self.limits.settle;
            let interrupt = match self.settle(deadline).await {
                Ok(()) => break,
                Err(interrupt) => interrupt,
            };
            match interrupt {
                Interrupt::Shutdown => return Err(SessionEnd::Shutdown),
                Interrupt::Failed(error) => return Err(fatal(error)),
                Interrupt::Lost(reason) => {
                    eprintln!("HelloTrade connection lost again ({reason}); reconnecting");
                }
            }
        }
        // Refuse what queued while reconnecting, as settling refused the rest.
        while let Ok(command) = self.commands.try_recv() {
            self.on_recovery_command(command);
        }
        self.last_frame = Instant::now();
        eprintln!(
            "HelloTrade reconnected after {:.1}s; position {}",
            started.elapsed().as_secs_f64(),
            self.orders.position_text(self.orders.position())
        );
        Ok(())
    }

    /// Open a subscribed session and cancel every order on the instrument,
    /// retrying with backoff until `deadline`.
    async fn reconnect(&mut self, deadline: Instant) -> Result<(), SessionEnd> {
        let mut retry = FIRST_RETRY;
        loop {
            match self.open_and_cancel_all().await {
                Ok(socket) => {
                    self.socket = socket;
                    return Ok(());
                }
                Err(error) if Instant::now() + retry < deadline => {
                    eprintln!("HelloTrade reconnect failed ({error}); retrying in {retry:?}");
                    sleep(retry).await;
                    retry = (retry * 2).min(LAST_RETRY);
                }
                Err(error) => {
                    return Err(fatal(ExecutionError::new(format!(
                        "HelloTrade could not reconnect: {error}"
                    ))));
                }
            }
        }
    }

    async fn open_and_cancel_all(&mut self) -> Result<Socket, String> {
        let mut socket = open_session(&self.trading_url, &mut self.orders, true).await?;
        let message = self.orders.cancel_all(now_timestamp_ns())?;
        cancel_all(&mut socket, &message).await?;
        Ok(socket)
    }

    /// Settle the open orders from the order history, then confirm the
    /// position, reading again each poll until `deadline`.
    async fn settle(&mut self, deadline: Instant) -> Result<(), Interrupt> {
        // Orders the history has shown: they reached the venue.
        let mut shown = HashSet::new();
        while self.orders.has_open_orders() {
            for id in self.orders.open_orders() {
                let record = match self.rest.order(id).await {
                    Ok(Some(record)) => {
                        shown.insert(id);
                        record
                    }
                    Ok(None) => continue,
                    Err(error) => {
                        eprintln!("HelloTrade order history read failed: {error}");
                        continue;
                    }
                };
                match self.orders.settle(id, &record, now_timestamp_ns()) {
                    Ok(Some(events)) => self.output.emit_all(events),
                    Ok(None) => {}
                    Err(error) => return Err(Interrupt::Failed(error)),
                }
            }
            if !self.orders.has_open_orders() {
                break;
            }
            if Instant::now() >= deadline {
                for id in self.orders.open_orders() {
                    if shown.contains(&id) {
                        return Err(Interrupt::Failed(ExecutionError::new(format!(
                            "HelloTrade order history still shows trader order ID {id} live \
                             after the cancel-all"
                        ))));
                    }
                    match self.orders.lose(id, now_timestamp_ns()) {
                        Ok(rejected) => self.output.emit(rejected),
                        Err(error) => return Err(Interrupt::Failed(error)),
                    }
                }
                break;
            }
            self.idle(self.limits.poll).await?;
        }
        let expected = self.orders.position();
        loop {
            let read = self.rest.position(&self.orders).await;
            match read {
                Ok(position) if position == expected => return Ok(()),
                Ok(position) if Instant::now() >= deadline => {
                    return Err(Interrupt::Failed(ExecutionError::new(format!(
                        "HelloTrade position is {}, but the fills reported add up to {}",
                        self.orders.position_text(position),
                        self.orders.position_text(expected)
                    ))));
                }
                Err(error) if Instant::now() >= deadline => {
                    return Err(Interrupt::Failed(ExecutionError::new(format!(
                        "cannot confirm the HelloTrade position: {error}"
                    ))));
                }
                Ok(_) => {}
                Err(error) => eprintln!("HelloTrade account read failed: {error}"),
            }
            self.idle(self.limits.poll).await?;
        }
    }

    /// Wait `duration`, answering pings and the strategy's requests.
    async fn idle(&mut self, duration: Duration) -> Result<(), Interrupt> {
        let until = sleep(duration);
        tokio::pin!(until);
        loop {
            tokio::select! {
                _ = &mut until => return Ok(()),
                frame = self.socket.next() => match frame {
                    Some(Ok(Message::Ping(payload))) => {
                        if let Err(error) = self.socket.send(Message::Pong(payload)).await {
                            return Err(Interrupt::Lost(format!("pong failed: {error}")));
                        }
                    }
                    // Reports for orders being settled; the order history
                    // and the position check account for them.
                    Some(Ok(Message::Close(frame))) => {
                        return Err(Interrupt::Lost(format!("closed: {frame:?}")));
                    }
                    Some(Ok(_)) => {}
                    Some(Err(error)) => return Err(Interrupt::Lost(error.to_string())),
                    None => return Err(Interrupt::Lost("connection ended".to_owned())),
                },
                command = self.commands.recv() => match command {
                    Some(command) => self.on_recovery_command(command),
                    None => return Err(Interrupt::Shutdown),
                },
            }
        }
    }

    fn on_recovery_command(&mut self, command: WorkerCommand) {
        let now = now_timestamp_ns();
        match &command {
            WorkerCommand::Cancel(request) => match self.orders.cancel(request, now) {
                CancelAction::Send(_) | CancelAction::Deferred => {}
                CancelAction::Refused(reason) => {
                    self.output.emit_all(command.rejected(now, reason));
                }
            },
            WorkerCommand::Submit(_) | WorkerCommand::Replace(_) => {
                self.output.emit_all(command.rejected(
                    now,
                    RejectReason::NotSent("HelloTrade is reconnecting".to_owned()),
                ));
            }
        }
    }
}

fn fatal(error: ExecutionError) -> SessionEnd {
    SessionEnd::Fatal {
        error,
        connected: false,
    }
}
