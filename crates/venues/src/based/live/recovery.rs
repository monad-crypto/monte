//! Recovering a lost Based User Data Stream, dead-man switch refresh failure,
//! `userStreamResync` (`c=false`), or ambiguous REST order reply:
//!
//! 1. Abort in-flight REST tasks, flush untimed records, and reject queued commands.
//! 2. Re-sync server time, mint a fresh `listenKey`, reconnect the User Data Stream,
//!    and re-arm `countdownCancelAll` (perps).
//! 3. Cancel every open order on the symbol over REST (`DELETE /fapi/v1/allOpenOrders`).
//! 4. Poll `GET /fapi/v1/order` and `GET /fapi/v1/userTrades` (paginated at 500/page)
//!    until every tracked order is terminal.
//! 5. Confirm the account's position (Perp) or base balance (Spot) matches startup + fills.

use super::{DEAD_MAN_HORIZON_MS, Session, open_user_stream};
use crate::live_session::{
    Interrupt, drain_commands_during_recovery, position_confirmed, retry_until,
};
use crate::worker::now_timestamp_ns;
use monte_execution::ExecutionError;
use tokio::time::{Instant, sleep};

impl Session {
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), Interrupt> {
        eprintln!("Based: connection lost ({reason}); recovering");
        self.inflight_rest.abort_all();
        while self.inflight_rest.join_next().await.is_some() {}
        self.untimed.drain(&self.output);
        self.reject_queued_commands()?;

        let reconnect_deadline = Instant::now() + self.limits.reconnect;
        let _ = self.rest.sync_server_time().await;
        let user_stream = retry_until(reconnect_deadline, "Based reconnect", || async {
            let ws = open_user_stream(&self.user_stream_url, &self.rest).await?;
            if self.category == crate::based::Category::Perp {
                self.rest
                    .countdown_cancel_all(DEAD_MAN_HORIZON_MS)
                    .await
                    .map_err(|e| format!("re-arm dead-man switch: {e}"))?;
            }
            Ok(ws)
        })
        .await
        .map_err(|e| {
            Interrupt::Failed(ExecutionError::new(format!("Based reconnect failed: {e}")))
        })?;

        self.user_stream = user_stream;
        self.last_user_stream_frame = Instant::now();
        self.user_stream_connected_at = Instant::now();
        self.stream_gap_active = false;

        let settle_deadline = Instant::now() + self.limits.settle;

        retry_until(settle_deadline, "Based recovery cancel-all", || async {
            self.rest.cancel_all_open_orders().await
        })
        .await
        .map_err(|e| {
            Interrupt::Failed(ExecutionError::new(format!(
                "Based recovery cancel-all failed: {e}"
            )))
        })?;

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
                                "Based recovery order query failed: {error}"
                            ))));
                        }
                    }
                }
            }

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
                                "Based recovery trade history failed: {error}"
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
                    crate::based::Category::Perp => {
                        let read = self.rest.read_perp_position(&self.orders.units).await;
                        let expected = self.orders.expected_perp_position_steps();
                        let units = &self.orders.units;
                        position_confirmed("Based", read, expected, past_deadline, |steps| {
                            units.signed_qty_to_string(steps)
                        })
                        .map_err(Interrupt::Failed)?
                    }
                    crate::based::Category::Spot => {
                        let expected = self.orders.expected_spot_base_balance();
                        let tolerance = self.orders.units.step_size() * 0.25;
                        match self.rest.read_spot_base_balance(&self.orders.base).await {
                            Ok(actual) if (actual - expected).abs() <= tolerance => true,
                            Ok(actual) if past_deadline => {
                                return Err(Interrupt::Failed(ExecutionError::new(format!(
                                    "Based spot {} balance is {actual}, but fills add up to \
                                     {expected}",
                                    self.orders.base
                                ))));
                            }
                            Err(error) if past_deadline => {
                                return Err(Interrupt::Failed(ExecutionError::new(format!(
                                    "cannot confirm Based spot balance: {error}"
                                ))));
                            }
                            Ok(_) => false,
                            Err(error) => {
                                eprintln!("Based spot account read failed: {error}");
                                false
                            }
                        }
                    }
                };
                if confirmed {
                    eprintln!("Based: connection recovered");
                    return Ok(());
                }
            } else if past_deadline {
                return Err(Interrupt::Failed(ExecutionError::new(
                    "Based recovery timed out with orders still open",
                )));
            }

            sleep(self.limits.poll).await;
        }
    }

    fn reject_queued_commands(&mut self) -> Result<(), Interrupt> {
        if drain_commands_during_recovery(&mut self.commands, &self.output, "Based") {
            Err(Interrupt::Shutdown)
        } else {
            Ok(())
        }
    }
}
