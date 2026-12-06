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
use tokio::time::{Instant, sleep};

impl Session {
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), Interrupt> {
        eprintln!("Binance: connection lost ({reason}); recovering");
        self.orders.clear_inflight();
        self.untimed.drain(&self.output);
        self.reject_queued_commands();

        let reconnect_deadline = Instant::now() + self.limits.reconnect;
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
        self.last_frame = Instant::now();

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
            self.reject_queued_commands();
            let now_ns = now_timestamp_ns();

            let open = self.orders.open_order_client_ids();
            let mut queried = Vec::with_capacity(open.len());
            for (internal_id, cloid, _) in &open {
                match self.rest.query_order(cloid).await {
                    Ok(status) => {
                        if let Some(ref s) = status {
                            self.orders.record_rest_order_id(internal_id, s.order_id);
                        }
                        queried.push((internal_id.clone(), status));
                    }
                    Err(error) => {
                        if Instant::now() >= settle_deadline {
                            return Err(Interrupt::Failed(ExecutionError::new(format!(
                                "Binance recovery order query failed: {error}"
                            ))));
                        }
                    }
                }
            }

            // Settle trades before closing orders so any fill that raced the
            // cancel is applied first.
            match self.rest.user_trades(self.session_start_ms).await {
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
                        match self.rest.read_spot_base_balance(&self.orders.base).await {
                            Ok(actual) if (actual - expected).abs() <= 1e-7 => true,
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
    /// record is ever left untimed.
    fn reject_queued_commands(&mut self) {
        while let Ok(command) = self.commands.try_recv() {
            let events = command.rejected(
                now_timestamp_ns(),
                RejectReason::NotSent("Binance connection lost; recovering".to_owned()),
            );
            self.output.answered_locally(&command);
            self.output.emit_all(events);
        }
    }
}
