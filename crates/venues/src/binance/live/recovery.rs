//! Recovering a lost Binance WebSocket connection:
//!
//! 1. Reconnect the WebSocket API (and re-subscribe `userDataStream.subscribe.signature`
//!    on Spot, or create a new listenKey + User Data Stream socket on USD-M Perp).
//! 2. Cancel every open order on the symbol over REST.
//! 3. Settle every tracked open order from REST order queries and trade history
//!    since session start, deduplicating fills by trade ID.
//! 4. Confirm the account's position (Perp) or base balance (Spot) matches the
//!    expected value from startup + fills. Any unexplained discrepancy is fatal.

use super::{Session, open_sockets};
use crate::live_session::{Interrupt, position_confirmed, retry_until};
use crate::worker::now_timestamp_ns;
use algo_mm_execution::{ExecutionError, RejectReason};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::time::{Instant, sleep};

impl Session {
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), Interrupt> {
        eprintln!("Binance: connection lost ({reason}); recovering");
        self.orders.clear_inflight();
        self.untimed.drain(&self.output);
        self.reject_queued_commands()?;

        let reconnect_deadline = Instant::now() + self.limits.reconnect;
        let _ = self.rest.sync_server_time().await;
        let (ws_api, user_stream) = retry_until(reconnect_deadline, "Binance reconnect", || async {
            open_sockets(
                self.category,
                &self.ws_api_url,
                self.usdm_user_stream_url.as_deref(),
                &self.rest,
                &self.orders.signer,
            )
            .await
        })
        .await
        .map_err(|e| Interrupt::Failed(ExecutionError::new(format!("Binance reconnect failed: {e}"))))?;

        self.ws_api = ws_api;
        self.user_stream = user_stream;
        let now = Instant::now();
        self.last_ws_api_frame = now;
        self.last_user_stream_frame = now;

        let settle_deadline = Instant::now() + self.limits.settle;

        // Cancel all open orders on the symbol so nothing rests unmanaged.
        retry_until(settle_deadline, "Binance recovery cancel-all", || async {
            self.rest.cancel_all_open_orders().await
        })
        .await
        .map_err(|e| {
            Interrupt::Failed(ExecutionError::new(format!(
                "Binance recovery cancel-all failed: {e}"
            )))
        })?;

        // Poll order statuses and trade history until every tracked order is
        // terminal and the account position/balance matches.
        loop {
            self.reject_queued_commands()?;
            let now_ns = now_timestamp_ns();

            let open = self.orders.open_order_client_ids();
            let mut queried = Vec::with_capacity(open.len());
            let mut all_queries_ok = true;
            for (internal_id, cloid, _) in &open {
                match self.rest.query_order(cloid).await {
                    Ok(status) => {
                        let settle_as = match &status {
                            Some(s) => {
                                let (settle_as, events) =
                                    self.orders.resolve_rest_status(internal_id, s, now_ns);
                                if !events.is_empty() {
                                    self.output.emit_all(events);
                                }
                                settle_as
                            }
                            None => internal_id.clone(),
                        };
                        queried.push((settle_as, status));
                    }
                    Err(error) => {
                        all_queries_ok = false;
                        if Instant::now() >= settle_deadline {
                            return Err(Interrupt::Failed(ExecutionError::new(format!(
                                "Binance recovery order query failed: {error}"
                            ))));
                        }
                    }
                }
            }

            // Settle trades only when every open order's `orderId` was
            // resolved, so a transient `query_order` failure never causes
            // `settle_trades` to treat one of our own fills as foreign.
            if all_queries_ok {
                let from_id = self
                    .orders
                    .last_trade_id()
                    .and_then(|id| id.checked_add(1));
                match self.rest.user_trades(self.session_start_ms, from_id).await {
                    Ok(trades) => {
                        let events = self
                            .orders
                            .settle_trades(&trades, now_ns)
                            .map_err(Interrupt::Failed)?;
                        if !events.is_empty() {
                            self.output.emit_all(events);
                        }
                    }
                    Err(error) => {
                        if Instant::now() >= settle_deadline {
                            return Err(Interrupt::Failed(ExecutionError::new(format!(
                                "Binance recovery trade history failed: {error}"
                            ))));
                        }
                    }
                }
            }

            for (internal_id, status) in &queried {
                let events = self
                    .orders
                    .settle_order(internal_id, status.as_ref(), now_ns);
                if !events.is_empty() {
                    self.output.emit_all(events);
                }
            }

            let past_deadline = Instant::now() >= settle_deadline;
            if !self.orders.has_open_orders() {
                let confirmed = match self.category {
                    crate::binance::Category::Perp => {
                        let read = self.rest.read_perp_position(&self.orders.units).await;
                        let expected = self.orders.expected_perp_position_steps();
                        let units = &self.orders.units;
                        position_confirmed("Binance", read, expected, past_deadline, |steps| {
                            units.signed_qty_to_string(steps)
                        })
                        .map_err(Interrupt::Failed)?
                    }
                    crate::binance::Category::Spot => {
                        let expected = self.orders.expected_spot_base_balance();
                        let tolerance = self.orders.units.step_size() * 0.25;
                        match self.rest.read_spot_base_balance(&self.orders.base).await {
                            Ok(actual) if (actual - expected).abs() <= tolerance => true,
                            Ok(actual) if past_deadline => {
                                return Err(Interrupt::Failed(ExecutionError::new(format!(
                                    "Binance spot {} balance is {actual}, but fills add up to \
                                     {expected}",
                                    self.orders.base
                                ))));
                            }
                            Err(error) if past_deadline => {
                                return Err(Interrupt::Failed(ExecutionError::new(format!(
                                    "cannot confirm Binance spot balance: {error}"
                                ))));
                            }
                            Ok(_) => false,
                            Err(error) => {
                                eprintln!("Binance spot account read failed: {error}");
                                false
                            }
                        }
                    }
                };
                if confirmed {
                    eprintln!("Binance: connection recovered");
                    return Ok(());
                }
            } else if past_deadline {
                return Err(Interrupt::Failed(ExecutionError::new(
                    "Binance recovery timed out with orders still open",
                )));
            }

            sleep(self.limits.poll).await;
        }
    }

    /// Reject and time any commands queued while disconnected so no action
    /// record is ever left untimed, and return `Interrupt::Shutdown` if the
    /// strategy has dropped the venue.
    fn reject_queued_commands(&mut self) -> Result<(), Interrupt> {
        loop {
            match self.commands.try_recv() {
                Ok(command) => {
                    let events = command.rejected(
                        now_timestamp_ns(),
                        RejectReason::NotSent("Binance connection lost; recovering".to_owned()),
                    );
                    self.output.answered_locally(&command);
                    self.output.emit_all(events);
                }
                Err(TryRecvError::Empty) => return Ok(()),
                Err(TryRecvError::Disconnected) => return Err(Interrupt::Shutdown),
            }
        }
    }
}
