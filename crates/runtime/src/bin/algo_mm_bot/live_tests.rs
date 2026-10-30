use super::*;
use crate::tests::runtime_config_json;
use algo_mm_execution::OrderStatus;
use std::sync::{Arc, Mutex};

/// A venue whose events and failures arrive from outside the loop, as a
/// worker thread's do: the test hands them over between messages.
#[derive(Clone, Default)]
struct ThreadedVenue(Arc<Mutex<ThreadedVenueState>>);

#[derive(Default)]
struct ThreadedVenueState {
    submitted: Vec<InternalOrderId>,
    events: Vec<OrderEvent>,
    failure: Option<ExecutionError>,
}

impl ThreadedVenue {
    fn state(&self) -> std::sync::MutexGuard<'_, ThreadedVenueState> {
        self.0.lock().unwrap()
    }
}

impl ExecutionVenue for ThreadedVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.state().submitted.push(request.internal_order_id);
        Ok(())
    }

    fn cancel(&mut self, _request: CancelOrderRequest) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        std::mem::take(&mut self.state().events)
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.state().failure.clone().map_or(Ok(()), Err)
    }
}

impl LiveVenue for ThreadedVenue {
    fn venue_label(&self) -> String {
        "threaded".to_owned()
    }

    fn gas_spent_mon(&self) -> f64 {
        0.0
    }

    fn on_market_data_packet(
        _runner: &mut LiveRunner<Self>,
        _packet: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        Ok(Vec::new())
    }
}

/// A runtime quoting on a seeded book, with its submits not yet acknowledged.
fn quoting_runtime(venue: &ThreadedVenue) -> LiveRuntime<ThreadedVenue> {
    use algo_mm_engine::MarketDataUpdate;
    let mut config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
    config
        .strategy
        .pnl_monitor_params
        .pnl_mark_resume_delay_seconds = Some(0.0);
    let engine =
        build_strategy_engine_with_prod_strategy_id(&config, &SignalRegistry::with_builtins(), 0)
            .unwrap();
    let sink = open_post_trade_sink(&config).unwrap();
    let runner = StrategyRunner::new(engine, venue.clone(), sink);
    let mut runtime = LiveRuntime::new(runner, &config, Duration::ZERO).unwrap();
    runtime.apply_initial_mode(Some(StrategyMode::Normal));
    for instrument in ["OKX.XAUUSDTP", "BINANCE.XAUTUSDTP", "KURU.XAUT0USDC"] {
        let snapshot = MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            algo_mm_engine::BookSnapshot::new(
                now_timestamp_ns(),
                instrument,
                vec![algo_mm_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                vec![algo_mm_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
            ),
        ));
        runtime
            .on_market_data_packet(
                snapshot,
                now_timestamp_ns(),
                ActionLifecycleTimestamps::default(),
                None,
            )
            .unwrap();
    }
    assert!(
        !venue.state().submitted.is_empty(),
        "a seeded strategy quotes"
    );
    runtime
}

/// Acks and fills come from the venue's own threads, not with market data, so
/// the loop has to take them while the feed is quiet rather than wait for the
/// next packet.
#[test]
fn venue_events_are_taken_while_the_feed_is_quiet() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    let submitted = venue.state().submitted.clone();
    let statuses = |runtime: &LiveRuntime<ThreadedVenue>| {
        submitted
            .iter()
            .map(|id| runtime.runner.engine.order_manager.orders()[id].status)
            .collect::<Vec<_>>()
    };
    assert!(
        statuses(&runtime)
            .iter()
            .all(|status| *status == OrderStatus::PendingSubmit)
    );

    venue.state().events = submitted
        .iter()
        .enumerate()
        .map(|(index, id)| OrderEvent::Accepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{index}")),
            transaction_hash: None,
        })
        .collect();
    // No message arrives: this is the pass the loop makes on its poll timeout.
    assert_eq!(
        between_messages(&mut runtime, &comms, &mut stats).unwrap(),
        None
    );

    assert!(
        statuses(&runtime)
            .iter()
            .all(|status| *status == OrderStatus::Resting)
    );
    assert_eq!(stats.order_event_cycles, submitted.len() as u64);
}

/// A venue that fails while the feed is quiet stops the run then, not at the
/// next packet.
#[test]
fn a_venue_failure_stops_the_run_while_the_feed_is_quiet() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();

    venue.state().failure = Some(ExecutionError::new("nonce moved under the venue"));
    let error = between_messages(&mut runtime, &comms, &mut stats).unwrap_err();

    assert!(
        error.to_string().contains("nonce moved under the venue"),
        "{error}"
    );
}
