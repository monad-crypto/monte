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
    canceled: Vec<InternalOrderId>,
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

    /// Every cancel succeeds at once, as a venue's acknowledgement.
    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        let mut state = self.state();
        state.events.push(OrderEvent::CancelAccepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: request.internal_order_id.clone(),
            transaction_hash: None,
        });
        state.canceled.push(request.internal_order_id);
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
    let runtime = quoting_strategy_runtime(
        runtime_config_json(),
        venue.clone(),
        &["OKX.XAUUSDTP", "BINANCE.XAUTUSDTP", "KURU2.XAUT0USDC"],
    );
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

/// The NATS connection closing, as it does when the server restarts, stops
/// the run through the graceful shutdown: every resting quote is canceled,
/// rather than left at its last price with nothing managing it.
#[test]
fn a_lost_nats_connection_cancels_resting_orders_before_the_run_stops() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    let submitted = venue.state().submitted.clone();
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
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert_eq!(runtime.open_order_count(), submitted.len(), "quotes rest");

    let error = stop_after_feed_error(
        &mut runtime,
        &mut stats,
        anyhow::anyhow!("NATS connection closed"),
    );

    let mut canceled = venue.state().canceled.clone();
    canceled.sort();
    let mut expected = submitted.clone();
    expected.sort();
    assert_eq!(canceled, expected, "every resting quote is canceled");
    assert_eq!(runtime.open_order_count(), 0);
    let message = error.to_string();
    assert!(message.contains("NATS connection closed"), "{message}");
    assert!(
        message.contains("graceful shutdown completed")
            && message.contains("reason=nats_error open_orders=0"),
        "{message}"
    );
}

/// A run that ends logs its mode changes on the way out: the shutdown's own
/// change to `Stopped`, and any the last cycle made before the exit.
#[test]
fn shutdown_logs_pending_mode_changes() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    runtime.runner.engine.take_mode_changes();

    runtime
        .runner
        .engine
        .strategy
        .state
        .set_mode(StrategyMode::ReducePosition, "set before the failure");
    venue.state().failure = Some(ExecutionError::new("nonce moved under the venue"));
    between_messages(&mut runtime, &comms, &mut stats).unwrap_err();

    assert_eq!(
        runtime.runner.engine.strategy.state.mode,
        StrategyMode::Stopped
    );
    assert!(runtime.runner.engine.take_mode_changes().is_empty());
}

/// Markouts are scored by their own timer tick, not by packets: a packet that
/// moves the marks scores nothing, and the first tick at or after a fill's
/// horizon scores it. The shorter horizons score before the longer ones. The
/// 0s horizon is the exception: the fill scores it as it is recorded.
#[test]
fn the_markout_timer_scores_fills_and_packets_do_not() {
    // The markout timer's schedule starts once the runtime is built.
    let started_ns = now_timestamp_ns();
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    let markouts = |runtime: &LiveRuntime<ThreadedVenue>| {
        runtime
            .fill_markouts
            .snapshots()
            .into_iter()
            .map(|snapshot| snapshot.markout_quote)
            .collect::<Vec<_>>()
    };

    // Fill one resting order far enough from the mark that its markout cannot
    // round to zero, whichever side the quoter took.
    let order_id = venue.state().submitted[0].clone();
    let order = runtime.runner.engine.order_manager.orders()[&order_id].clone();
    let fill_price = match order.side {
        algo_mm_core::Side::Buy => 2300.0,
        algo_mm_core::Side::Sell => 2500.0,
    };
    venue.state().events = vec![
        OrderEvent::Accepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-0"),
            transaction_hash: None,
        },
        OrderEvent::Filled {
            timestamp: now_timestamp_ns(),
            internal_order_id: order_id.clone(),
            fill_id: "fill-0".to_owned(),
            liquidity: algo_mm_execution::FillLiquidity::Passive,
            side: order.side,
            price: fill_price,
            quantity: order.remaining_quantity,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        },
    ];
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    // The fill is timed by the wall clock when `between_messages` applied it,
    // so read the clock after: read before, a slow run can apply the fill more
    // than a tick later, and the ticks below stop short of its 1s horizon.
    let fill_ns = now_timestamp_ns();
    let at_fill = markouts(&runtime);
    assert_ne!(
        at_fill[0], 0.0,
        "the 0s horizon scored with the fill: {at_fill:?}"
    );
    assert_eq!(at_fill[1..], [0.0; 5], "no later horizon has passed yet");

    // A packet moves the marks and still scores nothing: scoring is the
    // timer's job, so the trading path never pays for it.
    for _ in 0..3 {
        let packet = MarketDataPacket::single(algo_mm_engine::MarketDataUpdate::book_snapshot(
            algo_mm_engine::BookSnapshot::new(
                now_timestamp_ns(),
                "KURU2.XAUT0USDC",
                vec![algo_mm_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                vec![algo_mm_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
            ),
        ));
        runtime
            .on_market_data_packet(
                packet,
                now_timestamp_ns(),
                ActionLifecycleTimestamps::default(),
                None,
            )
            .unwrap();
    }
    assert_eq!(
        markouts(&runtime),
        at_fill,
        "a packet must not score markouts"
    );

    // Tick past the 1s horizon but not the 2s one. Each call fires the
    // timer's next due tick, on the timer's own schedule, so call once for
    // every tick from the schedule's start through the deadline. Counting
    // ticks from the fill instead falls short whenever building the runtime
    // and applying the fill took longer than a tick.
    let one_second = 1_000_000_000;
    let deadline = fill_ns + one_second + strategy_control::MARKOUT_TIMER_INTERVAL_NS;
    for _ in 0..=(deadline - started_ns) / strategy_control::MARKOUT_TIMER_INTERVAL_NS {
        runtime.on_live_clock(deadline).unwrap();
    }

    let scored = markouts(&runtime);
    assert_eq!(scored[0], at_fill[0], "the 0s horizon scored only once");
    assert_ne!(scored[1], 0.0, "the 1s horizon scored: {scored:?}");
    assert_eq!(
        scored[2..],
        [0.0; 4],
        "only the 1s horizon has passed: {scored:?}"
    );
}

#[test]
fn a_failed_shutdown_sweep_keeps_the_cancels_summary() {
    let summary = || Ok("live graceful shutdown reason=signal open_orders=0 fills=3".to_owned());
    let error =
        shutdown_outcome(summary(), Err(CliError::Live("rpc down".to_owned()))).unwrap_err();
    assert_eq!(
        error.to_string(),
        "live graceful shutdown reason=signal open_orders=0 fills=3; shutdown sweep: rpc down"
    );
    assert_eq!(
        shutdown_outcome(
            summary(),
            Ok(Some("kuru2_shutdown_sweep_cancels=1".to_owned()))
        )
        .unwrap(),
        "live graceful shutdown reason=signal open_orders=0 fills=3 kuru2_shutdown_sweep_cancels=1"
    );
    let error = shutdown_outcome(
        Err(CliError::Live("cancel failed".to_owned())),
        Err(CliError::Live("rpc down".to_owned())),
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "cancel failed; shutdown sweep: rpc down");
}

/// A NATS client on a socket that never delivers a message.
fn silent_nats_client() -> (NatsClient, std::net::TcpStream) {
    use std::io::Write;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream.write_all(b"INFO {}\r\n").unwrap();
        stream
    });
    let client = NatsClient::connect(&addr, "test", &[]).unwrap();
    (client, server.join().unwrap())
}

/// A strategy whose identity may not subscribe to its market data gets the
/// server's permissions violation as a read error, busy-polling or not, and
/// the live loop stops on any read error (`stop_after_feed_error`): it
/// exits, cancelling its orders, so its service manager restarts or alerts,
/// rather than waiting on a live stream that never comes.
#[test]
fn a_denied_market_data_subscription_is_a_read_error() {
    use algo_mm_market_data::live_consume::PermissionsViolation;
    use std::io::Write;
    for busy_poll in [false, true] {
        let (mut client, mut server) = silent_nats_client();
        server
            .write_all(
                b"-ERR 'Permissions Violation for Subscription to \"md.kuru2.x.default\"'\r\n",
            )
            .unwrap();
        // Another test's venue wake can end a wait first; read again.
        let deadline = Instant::now() + Duration::from_secs(5);
        let error = loop {
            assert!(Instant::now() < deadline, "{busy_poll}: no error");
            if let Err(error) = next_live_message(&mut client, Duration::from_secs(1), busy_poll) {
                break error;
            }
        };
        let violation = PermissionsViolation::find(&error).expect("typed");
        assert_eq!(violation.subject(), Some("md.kuru2.x.default"));
    }
}

/// A venue thread's wake ends the wait for market data at once, sleeping or
/// spinning, instead of leaving its ack for the next message or the timeout.
#[cfg(target_os = "linux")]
#[test]
fn a_venue_wake_ends_the_wait_for_market_data() {
    use std::sync::atomic::{AtomicBool, Ordering};
    live_wake::install().unwrap();
    let (mut client, _server) = silent_nats_client();
    for busy_poll in [false, true] {
        // Other tests in this binary drain the venue, which takes the wake, so
        // keep waking until this wait has returned.
        let done = Arc::new(AtomicBool::new(false));
        let waker = {
            let done = Arc::clone(&done);
            std::thread::spawn(move || {
                while !done.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(10));
                    live_wake::wake();
                }
            })
        };
        let start = Instant::now();
        let read = next_live_message(&mut client, Duration::from_secs(10), busy_poll).unwrap();
        done.store(true, Ordering::Release);
        waker.join().unwrap();
        assert!(matches!(read, LiveRead::VenueWoke), "{busy_poll}: {read:?}");
        assert!(start.elapsed() < Duration::from_secs(2), "{busy_poll}");
    }
}
