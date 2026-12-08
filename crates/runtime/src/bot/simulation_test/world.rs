//! One run of a plan: the market, the venue, and the feed, and the bot's
//! processes trading on them one after another on a simulated clock — or, when
//! the plan selects them, `--shadow-live` (`drive_shadow_live`) or offline
//! strategy simulation (`strategy_simulation::run_simulation_with_packets`).
//!
//! In live mode, a process is the real live loop (`drive_live`) with its
//! runtime and strategy; its post-trade records and telemetry go nowhere. It
//! trades until the market data runs out or the connection fails, then shuts
//! down gracefully; or it is killed. A killed process does nothing more, and
//! the requests it sent still land. After `restart.delay_ms` the next
//! process starts up as production does: it refuses to start while
//! requests are pending, cancels what the account rests
//! (`monte_venues::resting_at_startup`), reads the account's position,
//! and starts from it, `Stopped` until an operator resumes it.

use super::feed::{Crashed, SimFeed, replay_packets};
use super::plan::{Plan, RunMode, TICK_SIZE};
use super::rng::Rng;
use super::venue::{Key, SimVenue, Venue};
use super::*;
use crate::build_strategy_engine_starting_at;
use crate::strategy_simulation::{
    ClockSpec, InMemorySimulationSpec, SimulationSummary, SimulatorSpec,
    run_simulation_with_packets,
};
use monte_core::clock::SimulatedClock;
use monte_venues::resting_at_startup::{RestingAtStartup, cancel_resting_at_startup};
use std::cell::RefCell;
use std::rc::Rc;

/// What a run left behind.
pub(super) struct Run {
    pub(super) mode: RunMode,
    /// The strategy's position as the last process left it.
    pub(super) strategy_position: f64,
    /// The account's position less fills still on their way to the last
    /// process: what it should believe.
    pub(super) venue_position: f64,
    /// Orders the account still rests.
    pub(super) resting: usize,
    pub(super) processes: usize,
    pub(super) fills: usize,
    /// Simulated time from the run's start to its end.
    pub(super) simulated_ns: u64,
    /// Everything that happened, each line stamped with when, in time
    /// order: a form two runs of the same plan must agree on.
    pub(super) record: Vec<String>,
    /// Mode-specific invariant failures collected during the run.
    pub(super) problems: Vec<String>,
}

/// A bound on restarts, so a plan that never lets a process start ends.
const MAX_PROCESSES: usize = 64;

pub(super) fn run(plan: &Plan, config: &RuntimeConfig) -> Result<Run, String> {
    match plan.run.mode()? {
        RunMode::Live => Ok(run_bot_mode(plan, config, RunMode::Live)),
        RunMode::ShadowLive => Ok(run_bot_mode(plan, config, RunMode::ShadowLive)),
        RunMode::StrategySimulation => Ok(run_strategy_simulation_mode(plan, config)),
    }
}

/// Run the bot's live (`drive_live`) or `--shadow-live` (`drive_shadow_live`)
/// loop over the simulated feed and clock. Live mode talks to `Venue` and runs
/// startup checks; shadow mode acknowledges orders locally with no venue and
/// stays flat across restarts.
fn run_bot_mode(plan: &Plan, config: &RuntimeConfig, mode: RunMode) -> Run {
    let clock = Rc::new(SimulatedClock::install(plan.run.start_ns));
    let ms = |at_ms: u64| plan.run.start_ns + at_ms * 1_000_000;
    let traded = InstrumentId::from(plan.market.traded_instrument.as_str());
    let market = Rc::new(market::generate(plan));
    let venue = (mode == RunMode::Live)
        .then(|| Rc::new(RefCell::new(Venue::new(plan, Rc::clone(&market)))));
    let mode_label = match mode {
        RunMode::Live => "live",
        RunMode::ShadowLive => "shadow_live",
        RunMode::StrategySimulation => unreachable!("strategy_simulation uses its own runner"),
    };
    let mut feed = SimFeed::new(plan, &market, Rc::clone(&clock));
    let mut crashes = plan.crashes_at_ms.iter().map(|at_ms| ms(*at_ms)).peekable();
    let restart_delay_ns = plan.restart.delay_ms * 1_000_000;
    let mut record = Vec::new();
    let seconds = |at_ns: u64| format!("{:.6}s", (at_ns - plan.run.start_ns) as f64 / 1e9);
    let crashes_at = match plan.crashes_at_ms.as_slice() {
        [] => "no crashes".to_owned(),
        at_ms => {
            let at: Vec<_> = at_ms.iter().map(|at_ms| seconds(ms(*at_ms))).collect();
            format!("crashes at {}", at.join(", "))
        }
    };
    record.push(format!(
        "{} run starts ({mode_label}): traded {} reference {}; {} over {}ms; {crashes_at}; \
         restarts after {}ms, operator resume {}; NATS disconnect {}",
        plan.run.start_ns,
        plan.market.traded_instrument,
        plan.market.reference_instrument,
        count(market.len(), "market event"),
        plan.run.duration_ms,
        plan.restart.delay_ms,
        plan.restart
            .resume_after_ms
            .map_or("none".to_owned(), |after_ms| format!(
                "{after_ms}ms after a restart"
            )),
        plan.feed
            .disconnect_at_ms
            .map_or("none".to_owned(), |at_ms| format!(
                "at {}",
                seconds(ms(at_ms))
            )),
    ));

    let registry = SignalRegistry::with_builtins();
    let mut process = 0;
    let strategy_position = loop {
        assert!(
            process < MAX_PROCESSES,
            "{MAX_PROCESSES} processes never finished the run"
        );
        if process > 0 {
            let now = clock.now_ns();
            record.push(format!(
                "{now} process {process} restart triggered: starts up after {}ms, at {}",
                plan.restart.delay_ms,
                seconds(now + restart_delay_ns)
            ));
            clock.advance_to(now + restart_delay_ns);
        }
        let position = if let Some(venue) = &venue {
            {
                let mut venue = venue.borrow_mut();
                venue.catch_up();
                record.push(format!(
                    "{} process {process} starting up: {} resting, {} pending, venue position {}",
                    clock.now_ns(),
                    count(venue.resting_count(), "order"),
                    count(venue.pending_requests(), "request"),
                    venue.position
                ));
            }
            match start_up(venue) {
                Ok(position) => position,
                Err(error) => {
                    record.push(format!(
                        "{} process {process} startup refused: {error}",
                        clock.now_ns()
                    ));
                    process += 1;
                    continue;
                }
            }
        } else {
            0.0
        };
        let ready_ns = clock.now_ns();
        if venue.is_some() {
            record.push(format!(
                "{ready_ns} process {process} starts at position {position}"
            ));
        }
        let remaining = feed.begin_process(process);
        if remaining == 0 && plan.feed.disconnect_at_ms.is_none() {
            record.push(format!(
                "{ready_ns} process {process} ended: no market data left"
            ));
            break position;
        }

        let mut comms = strategy_control::StrategyComms::offline("Strategy:simulation");
        comms.context.session_id = format!("simulation-{mode_label}-{process}");
        // An operator resumes a restarted process.
        let resume = plan
            .restart
            .resume_after_ms
            .filter(|_| process > 0)
            .map(|after_ms| {
                (
                    ready_ns + after_ms * 1_000_000,
                    serde_json::json!({"command": "set_mode", "mode": "Normal"}),
                )
            });
        let resume_ns = resume.as_ref().map(|(at_ns, _)| *at_ns);
        feed.operator
            .restart(comms.control_sender(), ready_ns, resume);
        while crashes.next_if(|at_ns| *at_ns < ready_ns).is_some() {}
        feed.crash_ns = crashes.next();

        let initial_mode = if process == 0 {
            StrategyMode::Normal
        } else {
            StrategyMode::Stopped
        };
        let settings = ShadowLiveSettings {
            // Without a disconnect, a process ends after the last message.
            max_messages: plan
                .feed
                .disconnect_at_ms
                .is_none()
                .then_some(remaining as u64),
            ..ShadowLiveSettings::default()
        };
        record.push(format!(
            "{ready_ns} process {process} runs ({mode_label}): mode {:?}, crash {}, operator \
             resume {}, {} left",
            initial_mode,
            feed.crash_ns
                .map_or("none".to_owned(), |at_ns| format!("at {}", seconds(at_ns))),
            resume_ns.map_or("none".to_owned(), |at_ns| format!("at {}", seconds(at_ns))),
            count(remaining, "message"),
        ));

        let (result, ended_position) = if let Some(venue) = &venue {
            let engine = build_strategy_engine_starting_at(
                config,
                &registry,
                0,
                BTreeMap::from([(traded.clone(), position)]),
                // The simulated venue publishes no size grid or minimums.
                BTreeMap::new(),
            )
            .expect("the plan's strategy builds");
            let sink = RuntimePostTradeSink::disconnected();
            let runner =
                StrategyRunner::new(engine, SimVenue::new(Rc::clone(venue), process), sink);
            let mut runtime = LiveRuntime::new(
                runner,
                config,
                Duration::from_millis(plan.run.shutdown_grace_ms),
            )
            .expect("the live runtime builds");
            runtime.apply_initial_mode(Some(initial_mode));
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drive_live(&mut runtime, &mut feed, &comms, &settings, "simulation")
            }));
            let pos = runtime
                .runner
                .engine
                .strategy
                .position_for_instrument(&traded);
            (result, pos)
        } else {
            let sink = RuntimePostTradeSink::disconnected();
            let mut runtime = ShadowRuntime::from_config_with_registry(config, sink, 0, &registry)
                .expect("the shadow runtime builds");
            runtime.apply_initial_mode(Some(initial_mode));
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drive_shadow_live(&mut runtime, &mut feed, &comms, &settings, "simulation")
            }));
            let pos = runtime
                .runner
                .engine
                .strategy
                .position_for_instrument(&traded);
            (result, pos)
        };

        let outcome = match result {
            Err(payload) if payload.is::<Crashed>() => {
                if let Some(venue) = &venue {
                    let venue = venue.borrow();
                    record.push(format!(
                        "{} process {process} crashed: killed by the plan with {} resting, {} in \
                         flight; strategy position {ended_position}, venue position {}",
                        clock.now_ns(),
                        count(venue.resting_count(), "order"),
                        count(venue.pending_requests(), "request"),
                        venue.position
                    ));
                } else {
                    record.push(format!(
                        "{} process {process} crashed: killed by the plan; strategy position \
                         {ended_position}",
                        clock.now_ns(),
                    ));
                }
                process += 1;
                continue;
            }
            Err(payload) => std::panic::resume_unwind(payload),
            Ok(Ok(_)) if venue.is_none() => "max_messages".to_owned(),
            Ok(Ok(summary)) => summary
                .split(" shadow-live ")
                .next()
                .unwrap_or_default()
                .to_owned(),
            Ok(Err(error)) => error.to_string(),
        };
        record.push(format!(
            "{} process {process} ended: {outcome}",
            clock.now_ns()
        ));
        break ended_position;
    };

    record.extend(feed.log);
    record.extend(feed.operator.log);
    let (venue_position, resting, fills) = if let Some(venue) = &venue {
        let mut venue = venue.borrow_mut();
        venue.catch_up();
        record.extend(venue.log.iter().cloned());
        (
            venue.position - venue.unreported_quantity(process),
            venue.resting_count(),
            venue.fills,
        )
    } else {
        (0.0, 0, 0)
    };
    // The feed's faults are planned for the whole market, but the run may
    // end first. Each source logs in its own order, and the venue only once
    // the bot next looks; a stable sort puts every line in time order.
    let end_ns = clock.now_ns();
    record.retain(|line| stamp_ns(line) <= end_ns);
    record.sort_by_key(|line| stamp_ns(line));
    if let Some(venue) = &venue {
        let venue = venue.borrow();
        record.push(format!(
            "{} run ends ({mode_label}) after {}: {} resting, strategy position \
             {strategy_position}, venue position {}, {}",
            clock.now_ns(),
            count(process + 1, "process"),
            count(venue.resting_count(), "order"),
            venue.position,
            count(venue.fills, "fill")
        ));
    } else {
        record.push(format!(
            "{} run ends ({mode_label}) after {}: strategy position {strategy_position}",
            clock.now_ns(),
            count(process + 1, "process"),
        ));
    }
    Run {
        mode,
        strategy_position,
        venue_position,
        resting,
        processes: process + 1,
        fills,
        simulated_ns: clock.now_ns() - plan.run.start_ns,
        record,
        problems: Vec::new(),
    }
}

/// Run the production offline `strategy_simulation` pipeline over the plan's
/// synthetic market encoded into per-venue packets.
fn run_strategy_simulation_mode(plan: &Plan, config: &RuntimeConfig) -> Run {
    let start_ns = plan.run.start_ns;
    let end_ns = start_ns + plan.run.duration_ms * 1_000_000;
    let traded = InstrumentId::from(plan.market.traded_instrument.as_str());
    let reference = InstrumentId::from(plan.market.reference_instrument.as_str());
    let market = market::generate(plan);
    let (packets, feed_log) = replay_packets(plan, &market);

    let latency_ms = (plan.venue.latency_ms.0 + plan.venue.latency_ms.1) / 2;
    let report_ms = (plan.venue.report_ms.0 + plan.venue.report_ms.1) / 2;
    let mut clock_rng = Rng::new(plan.seed, "strategy_simulation:clock");
    let (clock, fill_delta_vs_md_ms, response_latency_ms) =
        if monte_simulator::supports_venue_time(&traded) && clock_rng.bool(0.35) {
            (ClockSpec::Venue, 0, report_ms)
        } else if latency_ms > 0 && clock_rng.bool(0.4) {
            let lookahead = latency_ms.min(50) as i64;
            (ClockSpec::Receive, -lookahead, 0)
        } else {
            (ClockSpec::Receive, 0, 0)
        };

    let simulator = SimulatorSpec {
        instrument: traded.clone(),
        submit_latency_to_md_ms: latency_ms,
        cancel_latency_to_md_ms: latency_ms,
        modify_latency_to_md_ms: Some(latency_ms),
        fill_delta_vs_md_ms,
        level_cancel_ahead_exponent: None,
        clock,
        response_latency_ms,
    };

    let mut record = vec![format!(
        "{start_ns} run starts (strategy_simulation): traded {} reference {}; {} ({} packets) \
         over {}ms; clock {:?}, latency {}ms, fill_delta {}ms, response_latency {}ms",
        plan.market.traded_instrument,
        plan.market.reference_instrument,
        count(market.len(), "market event"),
        packets.len(),
        plan.run.duration_ms,
        clock,
        latency_ms,
        fill_delta_vs_md_ms,
        response_latency_ms,
    )];
    record.extend(feed_log);

    let registry = SignalRegistry::with_builtins();
    let validation = registry.validation_registry();
    let spec = match InMemorySimulationSpec::in_memory(
        config.strategy.clone(),
        vec![traded.clone(), reference],
        start_ns,
        end_ns,
        TICK_SIZE,
        vec![simulator],
        &validation,
    ) {
        Ok(spec) => spec,
        Err(error) => {
            record.sort_by_key(|line| stamp_ns(line));
            return Run {
                mode: RunMode::StrategySimulation,
                strategy_position: 0.0,
                venue_position: 0.0,
                resting: 0,
                processes: 1,
                fills: 0,
                simulated_ns: end_ns - start_ns,
                record,
                problems: vec![format!("strategy simulation spec failed: {error:#}")],
            };
        }
    };

    let mut problems = Vec::new();
    let (strategy_position, fills) = match run_simulation_with_packets(spec, packets, &registry) {
        Ok(summary) => {
            check_simulation_summary(&summary, &mut problems);
            let stats = summary.instr_stats.get(&traded);
            let position = stats.map_or(0.0, |stats| stats.ending_position);
            let fills = stats.map_or(0, |stats| stats.num_fills);
            let json = serde_json::to_string(&summary).expect("simulation summary serializes");
            record.push(format!("{end_ns} strategy_simulation summary {json}"));
            (position, fills)
        }
        Err(error) => {
            problems.push(format!("strategy simulation failed: {error:#}"));
            record.push(format!("{end_ns} strategy_simulation failed: {error:#}"));
            (0.0, 0)
        }
    };

    record.retain(|line| stamp_ns(line) <= end_ns);
    record.sort_by_key(|line| stamp_ns(line));
    record.push(format!(
        "{end_ns} run ends (strategy_simulation): strategy position {strategy_position}, {}",
        count(fills, "fill")
    ));
    Run {
        mode: RunMode::StrategySimulation,
        strategy_position,
        venue_position: strategy_position,
        resting: 0,
        processes: 1,
        fills,
        simulated_ns: end_ns - start_ns,
        record,
        problems,
    }
}

fn check_simulation_summary(summary: &SimulationSummary, problems: &mut Vec<String>) {
    if !summary.pnl.is_finite() {
        problems.push(format!("non-finite simulation pnl: {}", summary.pnl));
    }
    if !summary.closed_usd.is_finite() {
        problems.push(format!(
            "non-finite simulation closed_usd: {}",
            summary.closed_usd
        ));
    }
    for (instrument, stats) in &summary.instr_stats {
        for (name, value) in [
            ("ending_position", stats.ending_position),
            ("volume", stats.volume),
            ("pass_volume", stats.pass_volume),
            ("aggr_volume", stats.aggr_volume),
            ("min_position", stats.min_position),
            ("max_position", stats.max_position),
            ("ending_mark_price", stats.ending_mark_price),
        ] {
            if !value.is_finite() {
                problems.push(format!("{instrument}.{name} is not finite: {value}"));
            }
        }
        let tol = 1e-6 * stats.volume.abs().max(1.0);
        if stats.volume < -tol {
            problems.push(format!("{instrument}.volume is negative: {}", stats.volume));
        }
        if (stats.pass_volume + stats.aggr_volume - stats.volume).abs() > tol {
            problems.push(format!(
                "{instrument} volume mismatch: pass {} + aggr {} != total {}",
                stats.pass_volume, stats.aggr_volume, stats.volume
            ));
        }
        let pos_tol = 1e-9 * stats.ending_position.abs().max(1.0);
        if stats.ending_position < stats.min_position - pos_tol
            || stats.ending_position > stats.max_position + pos_tol
        {
            problems.push(format!(
                "{instrument} ending_position {} outside [{}, {}]",
                stats.ending_position, stats.min_position, stats.max_position
            ));
        }
        if stats.num_submit_successes + stats.num_submit_rejects > stats.num_submit_attempts {
            problems.push(format!(
                "{instrument} submit outcomes {} + {} exceed attempts {}",
                stats.num_submit_successes, stats.num_submit_rejects, stats.num_submit_attempts
            ));
        }
        if stats.num_cancel_successes + stats.num_cancel_rejects > stats.num_cancel_attempts {
            problems.push(format!(
                "{instrument} cancel outcomes {} + {} exceed attempts {}",
                stats.num_cancel_successes, stats.num_cancel_rejects, stats.num_cancel_attempts
            ));
        }
    }
}

/// Production startup: refuse a pending request, cancel what the account
/// rests or refuse to start, then read the position.
fn start_up(venue: &Rc<RefCell<Venue>>) -> Result<f64, String> {
    struct Startup<'a>(&'a Rc<RefCell<Venue>>);

    impl RestingAtStartup for Startup<'_> {
        type Order = Key;

        fn resting_orders(&mut self) -> Result<Vec<Key>, ExecutionError> {
            let mut venue = self.0.borrow_mut();
            venue.catch_up();
            Ok(venue.resting_keys())
        }

        fn cancel(&mut self, orders: &[Key]) -> Result<(), ExecutionError> {
            let landed_ns = self.0.borrow_mut().startup_cancels(orders);
            let now = monte_core::clock::simulated_now_ns().expect("a simulated clock");
            monte_core::clock::sleep(Duration::from_nanos(landed_ns.saturating_sub(now)));
            Ok(())
        }
    }

    {
        let mut venue = venue.borrow_mut();
        venue.catch_up();
        let pending = venue.pending_requests();
        if pending > 0 {
            return Err(format!("{pending} requests pending"));
        }
    }
    cancel_resting_at_startup(&mut Startup(venue), "simulated")
        .map_err(|error| error.to_string())?;
    let mut venue = venue.borrow_mut();
    venue.catch_up();
    Ok(venue.position)
}

/// When a record line happened: the nanoseconds it starts with.
pub(super) fn stamp_ns(line: &str) -> u64 {
    line.split_once(' ')
        .and_then(|(stamp, _)| stamp.parse().ok())
        .unwrap_or_else(|| panic!("a record line starts with its time: {line:?}"))
}

/// `n` of `noun`, plural unless one: "1 order", "2 orders".
fn count(n: usize, noun: &str) -> String {
    match (n, noun.ends_with('s')) {
        (1, _) => format!("1 {noun}"),
        (_, true) => format!("{n} {noun}es"),
        _ => format!("{n} {noun}s"),
    }
}
