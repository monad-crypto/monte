//! User-observable venue-boundary safety checks for the live-bot simulation.
//!
//! Every check here observes only the external boundary of `monte_bot`:
//! - what `SimFeed` delivered on the live stream;
//! - what `Operator` sent and had accepted on the control channel;
//! - what requests `SimVenue` received and what events `SimVenue::poll`
//!   returned;
//! - the venue's state at each process startup boundary.
//!
//! Nothing reads internal strategy, actor, order-manager, or feed structs.

use super::plan::{Plan, REFERENCE, TICK_SIZE, TRADED};
use super::*;
use monte_core::Side;
use monte_execution::{OrderEvent, ReplaceOrderRequest, SubmitOrderRequest};
use std::collections::{BTreeMap, BTreeSet};

/// Tracks user-observable invariants across all processes in a simulation run.
pub(super) struct SafetyMonitor {
    plan: Plan,
    traded: InstrumentId,
    required_feeds: Vec<InstrumentId>,
    process: Option<ProcessSafety>,
    violations: Vec<String>,
}

struct ProcessSafety {
    process: usize,
    delivered_position: f64,
    submitted_ids: BTreeSet<InternalOrderId>,
    operator_mode: OperatorMode,
    feeds: BTreeMap<InstrumentId, FeedSafety>,
}

/// What the operator knows about the strategy's mode from startup and accepted
/// `set_mode` commands. While a `set_mode` command is in flight (handed over
/// but not yet answered), the mode could be either `from` or `to`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OperatorMode {
    Known(StrategyMode),
    InFlight {
        from: StrategyMode,
        to: StrategyMode,
    },
}

#[derive(Default)]
struct FeedSafety {
    seeded: bool,
    crossed: bool,
    stale: bool,
    last_session: Option<String>,
    last_sequence: Option<u64>,
    gap_hold_until_ns: Option<u64>,
    last_heard_ns: Option<u64>,
}

impl FeedSafety {
    fn invalid_reason(&self, now_ns: u64) -> Option<&'static str> {
        if !self.seeded {
            return Some("unseeded");
        }
        if self.crossed {
            return Some("crossed");
        }
        if self.stale {
            return Some("stale");
        }
        if self.gap_hold_until_ns.is_some_and(|until| now_ns < until) {
            return Some("gapped");
        }
        // `FeedSilence` marks an off-chain feed stale after `STALE_FEED_AGE_NS`;
        // allow one poll timeout for `between_messages` to run after crossing it.
        let silence_grace_ns = STALE_FEED_AGE_NS + LIVE_NATS_POLL_TIMEOUT.as_nanos() as u64;
        if self
            .last_heard_ns
            .is_some_and(|heard| now_ns.saturating_sub(heard) > silence_grace_ns)
        {
            return Some("silent");
        }
        None
    }
}

impl SafetyMonitor {
    pub(super) fn new(plan: &Plan) -> Self {
        let traded = InstrumentId::from(TRADED);
        let reference = InstrumentId::from(REFERENCE);
        Self {
            plan: plan.clone(),
            traded: traded.clone(),
            required_feeds: vec![traded, reference],
            process: None,
            violations: Vec::new(),
        }
    }

    pub(super) fn violations(&self) -> &[String] {
        &self.violations
    }

    fn record_violation(&mut self, now_ns: u64, message: String) {
        self.violations.push(format!("{now_ns}: {message}"));
    }

    /// Check startup cleanliness and begin tracking a newly started process.
    pub(super) fn on_process_start(
        &mut self,
        now_ns: u64,
        process: usize,
        starting_position: f64,
        initial_mode: StrategyMode,
        venue_resting: usize,
        venue_pending: usize,
        venue_position: f64,
    ) {
        if venue_resting > 0 {
            self.record_violation(
                now_ns,
                format!("process {process} started with {venue_resting} resting orders on venue"),
            );
        }
        if venue_pending > 0 {
            self.record_violation(
                now_ns,
                format!("process {process} started with {venue_pending} pending requests in flight"),
            );
        }
        let tol = 1e-9 * venue_position.abs().max(1.0);
        if (starting_position - venue_position).abs() > tol {
            self.record_violation(
                now_ns,
                format!(
                    "process {process} started at position {starting_position}, venue has {venue_position}"
                ),
            );
        }
        let feeds = self
            .required_feeds
            .iter()
            .cloned()
            .map(|instrument| (instrument, FeedSafety::default()))
            .collect();
        self.process = Some(ProcessSafety {
            process,
            delivered_position: starting_position,
            submitted_ids: BTreeSet::new(),
            operator_mode: OperatorMode::Known(initial_mode),
            feeds,
        });
    }

    /// Observe a wire message `SimFeed` is handing to `drive_live` at `now_ns`.
    pub(super) fn on_message_delivered(&mut self, now_ns: u64, message: &NatsMessage) {
        let Some(proc_state) = self.process.as_mut() else {
            return;
        };
        let Ok(Some(envelope)) = parse_market_data_envelope(&message.payload) else {
            return;
        };
        let Some(feed) = proc_state.feeds.get_mut(&envelope.meta.instrument) else {
            return;
        };

        // Sequence & session tracking matches `FeedSequences::observe`.
        if let Some(sequence) = envelope.meta.publisher_sequence {
            let session = envelope.meta.publisher_session_id.as_deref();
            match feed.last_sequence {
                None => {
                    feed.last_session = session.map(str::to_owned);
                    feed.last_sequence = Some(sequence);
                }
                Some(last_sequence) => {
                    let restarted = feed.last_session.as_deref() != session;
                    if restarted {
                        feed.last_session = session.map(str::to_owned);
                        feed.last_sequence = Some(sequence);
                    } else {
                        feed.last_sequence = Some(last_sequence.max(sequence));
                    }
                    let missing = if restarted {
                        sequence
                    } else if sequence <= last_sequence {
                        0
                    } else {
                        sequence - last_sequence - 1
                    };
                    if missing > 0 {
                        feed.gap_hold_until_ns = Some(now_ns.saturating_add(FEED_GAP_HOLD_NS));
                    }
                }
            }
        }
        feed.last_heard_ns = Some(now_ns);

        let Some(packet) = envelope.packet else {
            return;
        };

        // Age tracking matches `update_feed_age`.
        let block_ns = SourceExchange::from_instrument(&envelope.meta.instrument)
            .is_onchain()
            .then_some(envelope.meta.event_ts_ns)
            .flatten();
        let age_ns = now_ns.saturating_sub(block_ns.unwrap_or(packet.timestamp()));
        feed.stale = if feed.stale {
            age_ns >= FRESH_FEED_AGE_NS
        } else {
            age_ns > STALE_FEED_AGE_NS
        };

        // Book seeding and crossed state from delivered book snapshots.
        for update in packet.updates() {
            if let Some(snapshot) = update.as_book_snapshot() {
                feed.seeded = true;
                let best_bid = snapshot
                    .bids
                    .iter()
                    .filter(|level| level.quantity() > 0.0)
                    .map(|level| level.price)
                    .max_by(f64::total_cmp);
                let best_ask = snapshot
                    .asks
                    .iter()
                    .filter(|level| level.quantity() > 0.0)
                    .map(|level| level.price)
                    .min_by(f64::total_cmp);
                feed.crossed = match (best_bid, best_ask) {
                    (Some(bid), Some(ask)) => bid >= ask,
                    _ => false,
                };
            }
        }
    }

    /// Observe an operator control command being handed over to the strategy.
    pub(super) fn on_control_handed_over(&mut self, command: &serde_json::Value) {
        let Some(proc_state) = self.process.as_mut() else {
            return;
        };
        let Some(target) = parse_set_mode_command(command) else {
            return;
        };
        let from = match proc_state.operator_mode {
            OperatorMode::Known(mode) => mode,
            OperatorMode::InFlight { from, .. } => from,
        };
        proc_state.operator_mode = OperatorMode::InFlight { from, to: target };
    }

    /// Observe the strategy's response (or timeout) to the in-flight control
    /// command.
    pub(super) fn on_control_answered(&mut self, command: &serde_json::Value, accepted: bool) {
        let Some(proc_state) = self.process.as_mut() else {
            return;
        };
        if parse_set_mode_command(command).is_none() {
            return;
        }
        if let OperatorMode::InFlight { from, to } = proc_state.operator_mode {
            proc_state.operator_mode = OperatorMode::Known(if accepted { to } else { from });
        }
    }

    /// Observe events returned by `SimVenue::poll` to `process`.
    pub(super) fn on_venue_poll(&mut self, process: usize, events: &[OrderEvent]) {
        let Some(proc_state) = self.process.as_mut() else {
            return;
        };
        if proc_state.process != process {
            return;
        }
        for event in events {
            if let OrderEvent::Filled { side, quantity, .. } = event {
                proc_state.delivered_position += match side {
                    Side::Buy => *quantity,
                    Side::Sell => -*quantity,
                };
            }
        }
    }

    /// Check that non-overlapping price-change modes (`cancel_then_submit` and
    /// `modify`) never rest more than one order per side at the venue at once.
    pub(super) fn on_order_rested(
        &mut self,
        at_ns: u64,
        process: usize,
        side: Side,
        resting_on_side: usize,
    ) {
        if matches!(
            self.plan.strategy.price_change_mode.as_str(),
            "cancel_then_submit" | "modify"
        ) && resting_on_side > 1
        {
            self.record_violation(
                at_ns,
                format!(
                    "process {process} rests {resting_on_side} {side:?} orders simultaneously in {} mode",
                    self.plan.strategy.price_change_mode
                ),
            );
        }
    }

    /// Validate a `SubmitOrderRequest` as it hits `SimVenue::submit`.
    pub(super) fn on_submit(
        &mut self,
        now_ns: u64,
        process: usize,
        request: &SubmitOrderRequest,
    ) {
        self.check_order_placement(now_ns, process, "submit", request, None);
    }

    /// Validate a `ReplaceOrderRequest` as it hits `SimVenue::replace`.
    pub(super) fn on_replace(
        &mut self,
        now_ns: u64,
        process: usize,
        request: &ReplaceOrderRequest,
    ) {
        let parent = &request.cancel.internal_order_id;
        self.check_order_placement(now_ns, process, "replace", &request.submit, Some(parent));
    }

    /// Validate a `CancelOrderRequest` as it hits `SimVenue::cancel`.
    pub(super) fn on_cancel(
        &mut self,
        now_ns: u64,
        process: usize,
        internal_order_id: &InternalOrderId,
    ) {
        let Some(proc_state) = self.process.as_ref() else {
            return;
        };
        if proc_state.process != process {
            self.record_violation(
                now_ns,
                format!(
                    "cancel for {internal_order_id} came from process {process}, active is {}",
                    proc_state.process
                ),
            );
            return;
        }
        if !proc_state.submitted_ids.contains(internal_order_id) {
            self.record_violation(
                now_ns,
                format!(
                    "process {process} canceled unknown order {internal_order_id}"
                ),
            );
        }
    }

    fn check_order_placement(
        &mut self,
        now_ns: u64,
        process: usize,
        action: &str,
        submit: &SubmitOrderRequest,
        parent: Option<&InternalOrderId>,
    ) {
        let mut found = Vec::new();
        let Some(proc_state) = self.process.as_mut() else {
            self.record_violation(
                now_ns,
                format!("{action} {} sent with no active process", submit.internal_order_id),
            );
            return;
        };
        if proc_state.process != process {
            found.push(format!(
                "{action} {} came from process {process}, active is {}",
                submit.internal_order_id, proc_state.process
            ));
        }

        // Order ID lifecycle checks.
        if let Some(parent_id) = parent {
            if !proc_state.submitted_ids.contains(parent_id) {
                found.push(format!(
                    "process {process} replace parent {parent_id} was never submitted"
                ));
            }
            if *parent_id == submit.internal_order_id {
                found.push(format!(
                    "process {process} replace reuses parent id {parent_id}"
                ));
            }
        }
        if !proc_state
            .submitted_ids
            .insert(submit.internal_order_id.clone())
        {
            found.push(format!(
                "process {process} {action} reused internal_order_id {}",
                submit.internal_order_id
            ));
        }

        // Basic order validity (instrument, finite/positive, tick grid, post_only, size cap).
        if submit.instrument != self.traded {
            found.push(format!(
                "process {process} {action} {} targeted {}, expected {}",
                submit.internal_order_id, submit.instrument, self.traded
            ));
        }
        if !submit.price.is_finite() || submit.price <= 0.0 {
            found.push(format!(
                "process {process} {action} {} has non-positive/non-finite price {}",
                submit.internal_order_id, submit.price
            ));
        } else {
            let snapped = (submit.price / TICK_SIZE).round() * TICK_SIZE;
            if (submit.price - snapped).abs() > TICK_SIZE * 1e-6 {
                found.push(format!(
                    "process {process} {action} {} price {} is off tick grid {TICK_SIZE}",
                    submit.internal_order_id, submit.price
                ));
            }
        }
        if !submit.quantity.is_finite() || submit.quantity <= 0.0 {
            found.push(format!(
                "process {process} {action} {} has non-positive/non-finite quantity {}",
                submit.internal_order_id, submit.quantity
            ));
        }
        let notional = submit.price * submit.quantity;
        if !notional.is_finite() || notional <= 0.0 {
            found.push(format!(
                "process {process} {action} {} has invalid quote notional {notional}",
                submit.internal_order_id
            ));
        }
        if self.plan.strategy.post_only && !submit.post_only {
            found.push(format!(
                "process {process} {action} {} omitted post_only while strategy requires it",
                submit.internal_order_id
            ));
        }
        let max_order_qty = self.plan.strategy.quantity * (1.0 + 1e-9);
        if submit.quantity > max_order_qty {
            found.push(format!(
                "process {process} {action} {} quantity {} exceeds configured {}",
                submit.internal_order_id, submit.quantity, self.plan.strategy.quantity
            ));
        }

        // Feed-validity gating: no submits or replaces while any required feed is invalid.
        for (instrument, feed) in &proc_state.feeds {
            if let Some(reason) = feed.invalid_reason(now_ns) {
                found.push(format!(
                    "process {process} {action} {} sent while feed {instrument} is {reason}",
                    submit.internal_order_id
                ));
            }
        }

        // Position cap (`iterations_max`) based on fills already delivered to this process.
        let pos = proc_state.delivered_position;
        let max_pos = self.plan.strategy.iterations_max as f64 * self.plan.strategy.quantity;
        let pos_tol = 1e-12 * max_pos.max(1.0);
        match submit.side {
            Side::Buy if pos >= max_pos - pos_tol => {
                found.push(format!(
                    "process {process} {action} {} bought at delivered position {pos} >= iterations_max cap {max_pos}",
                    submit.internal_order_id
                ));
            }
            Side::Sell if pos <= -max_pos + pos_tol => {
                found.push(format!(
                    "process {process} {action} {} sold at delivered position {pos} <= -iterations_max cap -{max_pos}",
                    submit.internal_order_id
                ));
            }
            _ => {}
        }

        // Operator-enforced mode obedience.
        match proc_state.operator_mode {
            OperatorMode::Known(StrategyMode::Stopped) => {
                found.push(format!(
                    "process {process} {action} {} sent while operator mode is Stopped",
                    submit.internal_order_id
                ));
            }
            OperatorMode::Known(StrategyMode::ReducePosition) => {
                let flat_tol = 1e-9 * self.plan.strategy.quantity.max(1.0);
                if pos.abs() <= flat_tol {
                    found.push(format!(
                        "process {process} {action} {} sent in ReducePosition while flat (pos={pos})",
                        submit.internal_order_id
                    ));
                } else {
                    let increases_abs_pos = match submit.side {
                        Side::Buy => pos > flat_tol,
                        Side::Sell => pos < -flat_tol,
                    };
                    if increases_abs_pos {
                        found.push(format!(
                            "process {process} {action} {} side {:?} increases |position| ({pos}) in ReducePosition",
                            submit.internal_order_id, submit.side
                        ));
                    } else if submit.quantity > pos.abs() + flat_tol {
                        found.push(format!(
                            "process {process} {action} {} quantity {} overshoots flat in ReducePosition (pos={pos})",
                            submit.internal_order_id, submit.quantity
                        ));
                    }
                }
            }
            OperatorMode::Known(_) | OperatorMode::InFlight { .. } => {}
        }

        for violation in found {
            self.record_violation(now_ns, violation);
        }
    }
}

fn parse_set_mode_command(command: &serde_json::Value) -> Option<StrategyMode> {
    if command.get("command").and_then(serde_json::Value::as_str) != Some("set_mode") {
        return None;
    }
    match command.get("mode").and_then(serde_json::Value::as_str)? {
        "Normal" => Some(StrategyMode::Normal),
        "ReducePosition" => Some(StrategyMode::ReducePosition),
        "Stopped" => Some(StrategyMode::Stopped),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::{ActorId, OrderType, TimeInForce};
    use monte_engine::{BookSnapshot, MarketDataUpdate};
    use monte_execution::FillLiquidity;
    use monte_feed::FeedBookLevel;
    use monte_market_data::live_publish::{
        LiveEnvelopeMeta, encode_envelope_payload, live_updates_from_market_data_updates,
    };

    fn base_plan() -> Plan {
        let mut plan = Plan::from_seed(1);
        plan.strategy.quantity = 250.0;
        plan.strategy.iterations_max = 4;
        plan.strategy.post_only = true;
        plan.strategy.price_change_mode = "cancel_then_submit".to_owned();
        plan
    }

    fn book_message(
        instrument: &str,
        at_ns: u64,
        session: u64,
        sequence: u64,
        bid: f64,
        ask: f64,
    ) -> NatsMessage {
        let (exchange, symbol) = instrument.split_once('.').expect("venue.symbol");
        let meta = LiveEnvelopeMeta::new(
            exchange,
            symbol,
            sequence as i64,
            format!("simulation-{exchange}-{session}"),
            at_ns as i64,
            at_ns as i64,
        );
        let update = MarketDataUpdate::book_snapshot(BookSnapshot::new(
            at_ns,
            instrument,
            vec![FeedBookLevel::aggregate(bid, 1000.0)],
            vec![FeedBookLevel::aggregate(ask, 1000.0)],
        ));
        let payload = encode_envelope_payload(
            &meta,
            &live_updates_from_market_data_updates(vec![update]),
            at_ns,
        )
        .expect("envelope encodes");
        NatsMessage {
            subscription_id: 1,
            subject: market_data_subject_for_instrument(&InstrumentId::from(instrument), "default"),
            reply: None,
            payload,
        }
    }

    fn seed_both_feeds(monitor: &mut SafetyMonitor, at_ns: u64) {
        monitor.on_message_delivered(at_ns, &book_message(TRADED, at_ns, 0, 0, 0.025, 0.026));
        monitor.on_message_delivered(at_ns, &book_message(REFERENCE, at_ns, 0, 0, 0.025, 0.026));
    }

    fn submit_req(id: &str, side: Side, price: f64, quantity: f64, post_only: bool) -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: 1_800_000_000_000_000_000,
            actor_id: ActorId::from("Quoter:q"),
            internal_order_id: InternalOrderId::from(id),
            instrument: InstrumentId::from(TRADED),
            side,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            post_only,
            price,
            quantity,
        }
    }

    #[test]
    fn checked_in_scenarios_pass_safety_checks_and_determinism() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("src/bot/simulation_test/scenarios");
        let mut entries: Vec<_> = fs::read_dir(&dir)
            .expect("scenarios directory exists")
            .map(|entry| entry.expect("dir entry").path())
            .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("json"))
            .collect();
        entries.sort();
        assert!(!entries.is_empty());
        for path in entries {
            let plan = load_plan(&path);
            check(&plan, true).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        }
    }

    #[test]
    fn catches_dirty_startup_and_invalid_orders() {
        let plan = base_plan();
        let t0 = plan.run.start_ns;
        let mut monitor = SafetyMonitor::new(&plan);
        monitor.on_process_start(t0, 0, 10.0, StrategyMode::Normal, 2, 1, 0.0);
        assert_eq!(monitor.violations().len(), 3);

        let mut monitor = SafetyMonitor::new(&plan);
        monitor.on_process_start(t0, 0, 0.0, StrategyMode::Normal, 0, 0, 0.0);
        seed_both_feeds(&mut monitor, t0);

        // Off-tick price, oversized quantity, missing post_only.
        monitor.on_submit(t0, 0, &submit_req("o1", Side::Buy, 0.025_000_5, 500.0, false));
        assert!(
            monitor
                .violations()
                .iter()
                .any(|v| v.contains("off tick grid"))
        );
        assert!(
            monitor
                .violations()
                .iter()
                .any(|v| v.contains("exceeds configured"))
        );
        assert!(
            monitor
                .violations()
                .iter()
                .any(|v| v.contains("omitted post_only"))
        );

        // Duplicate order ID and unknown cancel target.
        monitor.on_submit(t0, 0, &submit_req("o1", Side::Buy, 0.025, 250.0, true));
        monitor.on_cancel(t0, 0, &InternalOrderId::from("never-submitted"));
        assert!(
            monitor
                .violations()
                .iter()
                .any(|v| v.contains("reused internal_order_id"))
        );
        assert!(
            monitor
                .violations()
                .iter()
                .any(|v| v.contains("canceled unknown order"))
        );
    }

    #[test]
    fn catches_submits_on_invalid_feeds() {
        let plan = base_plan();
        let t0 = plan.run.start_ns;
        let mut monitor = SafetyMonitor::new(&plan);
        monitor.on_process_start(t0, 0, 0.0, StrategyMode::Normal, 0, 0, 0.0);

        // Unseeded.
        monitor.on_submit(t0, 0, &submit_req("o1", Side::Buy, 0.025, 250.0, true));
        assert!(monitor.violations().iter().any(|v| v.contains("unseeded")));

        seed_both_feeds(&mut monitor, t0);
        // Crossed traded feed.
        let t1 = t0 + 1_000_000;
        monitor.on_message_delivered(t1, &book_message(TRADED, t1, 0, 1, 0.027, 0.026));
        monitor.on_submit(t1, 0, &submit_req("o2", Side::Buy, 0.025, 250.0, true));
        assert!(monitor.violations().iter().any(|v| v.contains("crossed")));

        // Uncross, then deliver a sequence gap on reference feed.
        let t2 = t1 + 1_000_000;
        monitor.on_message_delivered(t2, &book_message(TRADED, t2, 0, 2, 0.025, 0.026));
        monitor.on_message_delivered(t2, &book_message(REFERENCE, t2, 0, 2, 0.025, 0.026));
        monitor.on_submit(t2, 0, &submit_req("o3", Side::Buy, 0.025, 250.0, true));
        assert!(monitor.violations().iter().any(|v| v.contains("gapped")));

        // After gap expires, deliver stale message (> 30s old).
        let t3 = t2 + FEED_GAP_HOLD_NS + 1_000_000;
        monitor.on_message_delivered(
            t3,
            &book_message(TRADED, t3 - STALE_FEED_AGE_NS - 1_000_000, 0, 3, 0.025, 0.026),
        );
        monitor.on_submit(t3, 0, &submit_req("o4", Side::Buy, 0.025, 250.0, true));
        assert!(monitor.violations().iter().any(|v| v.contains("stale")));
    }

    #[test]
    fn catches_mode_and_position_cap_violations() {
        let plan = base_plan();
        let t0 = plan.run.start_ns;
        let mut monitor = SafetyMonitor::new(&plan);
        // Restarted process starts Stopped.
        monitor.on_process_start(t0, 1, 0.0, StrategyMode::Stopped, 0, 0, 0.0);
        seed_both_feeds(&mut monitor, t0);
        monitor.on_submit(t0, 1, &submit_req("o1", Side::Buy, 0.025, 250.0, true));
        assert!(
            monitor
                .violations()
                .iter()
                .any(|v| v.contains("operator mode is Stopped"))
        );

        // Move to Normal, then deliver fills reaching iterations_max (4 * 250 = 1000).
        let to_normal = serde_json::json!({"command": "set_mode", "mode": "Normal"});
        monitor.on_control_handed_over(&to_normal);
        monitor.on_control_answered(&to_normal, true);
        monitor.on_venue_poll(
            1,
            &[OrderEvent::Filled {
                timestamp: t0,
                internal_order_id: InternalOrderId::from("o1"),
                fill_id: "f1".to_owned(),
                liquidity: FillLiquidity::Passive,
                side: Side::Buy,
                price: 0.025,
                quantity: 1000.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: true,
            }],
        );
        monitor.on_submit(t0, 1, &submit_req("o2", Side::Buy, 0.025, 250.0, true));
        assert!(
            monitor
                .violations()
                .iter()
                .any(|v| v.contains("iterations_max cap"))
        );

        // Move to ReducePosition while long 1000: buying is forbidden.
        let to_reduce = serde_json::json!({"command": "set_mode", "mode": "ReducePosition"});
        monitor.on_control_handed_over(&to_reduce);
        monitor.on_control_answered(&to_reduce, true);
        monitor.on_submit(t0, 1, &submit_req("o3", Side::Buy, 0.025, 100.0, true));
        assert!(
            monitor
                .violations()
                .iter()
                .any(|v| v.contains("increases |position|"))
        );
    }
}
