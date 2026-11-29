#[cfg(feature = "profiling")]
use crate::output::SimulationOutputCounts;
#[cfg(feature = "profiling")]
use crate::profile::{SimulationProfile, profile_start, record_profile_counter};
#[cfg(feature = "profiling")]
use crate::records::SimulationStateRecord;
use crate::{
    csv::write_state_csv_log,
    handler::{MultiSimulationReplayHandler, SimulationReplayHandler, SimulationStrategyCase},
    lookahead::{
        LookaheadReplayHandler, SimulatorLookaheadCursor, run_replay_with_simulator_lookahead,
    },
    output::SimulationPostTradeSink,
    spec::{SimulationSpec, SimulationStrategyCaseSpec},
    summary::{
        SimulationRunSummary, SimulationSummary, final_pnl_marks, final_pnl_marks_from_snapshots,
    },
};
use algo_mm_config::SignalConfig;
use algo_mm_core::{InstrumentId, SignalId, Timestamp};
use algo_mm_engine::{
    EventLoopClockConfig, MarketDataEngine, VenueEventLoop, max_book_depth_bps_from_settings,
};
use algo_mm_market_data::replay::{
    CONTINUOUS_REPLAY_WINDOW_NS, HistoricalMarketDataReader, HistoricalReplayRun,
};
use algo_mm_signals::SignalRegistry;
use algo_mm_simulator::{
    DEFAULT_LEVEL_CANCEL_AHEAD_EXPONENT, MultiInstrumentOrderBookExchangeSimulator,
    OrderBookExchangeSimulatorConfig,
};
use algo_mm_strategy::{
    RuntimeBuildOptions, StrategyEngine, StrategyRunner, cancel_identifier_for_instrument,
};
use anyhow::{Context, Result, bail};
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

const DEFAULT_INIT_LOOKBACK_NS: Timestamp = 10 * 1_000_000_000;
const NS_PER_MS: Timestamp = 1_000_000;

pub(crate) fn run_simulation(
    spec: SimulationSpec,
    profile_enabled: bool,
) -> Result<SimulationRunSummary> {
    if spec.strategy_cases.len() == 1 {
        let case = &spec.strategy_cases[0];
        let summary = run_single_simulation(&spec, case, profile_enabled)?;
        write_summary_json(&case.output, &summary)?;
        return Ok(SimulationRunSummary::Single(summary));
    }

    let strategies = run_multi_simulation(&spec, profile_enabled)?;
    for case in &spec.strategy_cases {
        write_summary_json(&case.output, &strategies[&case.name])?;
    }
    Ok(SimulationRunSummary::Multi { strategies })
}

/// Writes a case's summary to its `summary_json`, if it names one: the same
/// summary the run prints, so it outlives the process that ran it.
fn write_summary_json(output: &crate::spec::OutputSpec, summary: &SimulationSummary) -> Result<()> {
    let Some(path) = &output.summary_json else {
        return Ok(());
    };
    let mut json = serde_json::to_string_pretty(summary)?;
    json.push('\n');
    std::fs::write(path, json)
        .with_context(|| format!("failed to write simulation summary {}", path.display()))
}

fn run_single_simulation(
    spec: &SimulationSpec,
    case: &SimulationStrategyCaseSpec,
    profile_enabled: bool,
) -> Result<SimulationSummary> {
    #[cfg(not(feature = "profiling"))]
    let _ = profile_enabled;
    #[cfg(feature = "profiling")]
    let mut profile = {
        let mut profile = SimulationProfile::default();
        profile.set_enabled(profile_enabled);
        profile
    };
    #[cfg(feature = "profiling")]
    let total_start = profile_start(profile.enabled());

    let init_ns = init_ns(spec);
    let options = runtime_options(spec, case);
    let registry = SignalRegistry::with_builtins();

    #[cfg(feature = "profiling")]
    let strategy_build_start = profile_start(profile.enabled());
    let engine = StrategyEngine::from_config(&case.strategy, &options, &registry)?;
    #[cfg(feature = "profiling")]
    let engine = {
        let mut engine = engine;
        record_profile_counter(&mut profile.strategy_build, strategy_build_start);
        engine.set_profiling_enabled(profile.enabled());
        engine
    };

    let fill_lookahead_groups_ns = simulator_fill_lookahead_groups_ns(spec);
    let max_fill_lookahead_ns = max_fill_lookahead_ns(&fill_lookahead_groups_ns);
    let mut simulator = simulator_from_spec(spec)?;
    simulator.set_log_retention(false);
    let post_trade_sink = SimulationPostTradeSink::create(&case.output, &engine)
        .with_context(|| "failed to open simulation post-trade CSV logs")?;
    let runner = StrategyRunner::new(engine, simulator, post_trade_sink);
    let replay = replay_from_spec(spec, init_ns, replay_end_ns(spec, max_fill_lookahead_ns))?;
    #[cfg(feature = "profiling")]
    let replay = {
        let mut replay = replay;
        replay.set_profiling_enabled(profile.enabled());
        replay
    };
    let mut event_loop = VenueEventLoop::new(
        init_ns,
        spec.end_ns,
        EventLoopClockConfig::from_signal_configs(&case.strategy.signals)?,
    )?;
    let mut handler = SimulationReplayHandler::new(runner, spec.start_ns, profile_enabled);
    let run_summary = if max_fill_lookahead_ns == 0 {
        #[cfg(feature = "profiling")]
        let replay_load_start = profile_start(profile.enabled());
        let mut packet_stream =
            replay.load_continuous_packet_stream(CONTINUOUS_REPLAY_WINDOW_NS)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.replay_load_total, replay_load_start);
        #[cfg(feature = "profiling")]
        let event_loop_start = profile_start(profile.enabled());
        let run_summary = event_loop.run_replay(&mut packet_stream, &mut handler)?;
        packet_stream.take_error()?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_loaded = packet_stream.packet_count() as u64;
            profile.updates_loaded = packet_stream.update_count() as u64;
            profile.packets_seen = run_summary.packets_seen as u64;
            profile.packets_in_window = run_summary.packets_in_window as u64;
            record_profile_counter(&mut profile.event_loop, event_loop_start);
        }

        #[cfg(feature = "profiling")]
        let final_poll_start = profile_start(profile.enabled());
        handler.runner.venue.advance_to(spec.end_ns);
        handler.poll_venue_and_record("at end", spec.end_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.final_venue_poll, final_poll_start);
        run_summary
    } else {
        #[cfg(feature = "profiling")]
        let replay_load_start = profile_start(profile.enabled());
        let packets = replay.load_packets()?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_loaded = packets.len() as u64;
            profile.updates_loaded = packets.iter().map(|packet| packet.len() as u64).sum();
            record_profile_counter(&mut profile.replay_load_total, replay_load_start);
        }
        let mut cursor = SimulatorLookaheadCursor::new(fill_lookahead_groups_ns);
        #[cfg(feature = "profiling")]
        let event_loop_start = profile_start(profile.enabled());
        let run_summary = run_replay_with_simulator_lookahead(
            &mut event_loop,
            &packets,
            &mut cursor,
            &mut handler,
        )?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_seen = run_summary.packets_seen as u64;
            profile.packets_in_window = run_summary.packets_in_window as u64;
            record_profile_counter(&mut profile.event_loop, event_loop_start);
        }

        #[cfg(feature = "profiling")]
        let final_poll_start = profile_start(profile.enabled());
        cursor.advance_simulator_to_public_time(
            &packets,
            spec.end_ns,
            packets.len(),
            &mut handler,
        )?;
        handler.poll_simulator_until("at end", spec.end_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.final_venue_poll, final_poll_start);
        run_summary
    };

    if run_summary.packets_seen == 0 {
        bail!("historical replay loaded no packets");
    }
    if handler.packets_in_window == 0 {
        bail!("historical replay loaded no packets in the requested simulation window");
    }
    ensure_feeds_seeded("the strategy", handler.runner.engine.unseeded_feeds())?;

    #[cfg(feature = "profiling")]
    let summary = summarize_single_case(&mut handler, &case.output, &mut profile)?;
    #[cfg(not(feature = "profiling"))]
    let summary = summarize_single_case(&mut handler, &case.output)?;

    #[cfg(feature = "profiling")]
    if profile.enabled() {
        record_profile_counter(&mut profile.total, total_start);
        let mut summary_text = profile.summary();
        summary_text.push_str(&replay.profiling_summary());
        summary_text.push_str(&handler.profile.summary());
        summary_text.push_str(&handler.runner.engine.profiling_summary());
        summary_text.push_str(&handler.runner.engine.market_data.profiling_summary());
        eprint!("{summary_text}");
    }

    Ok(summary)
}

fn run_multi_simulation(
    spec: &SimulationSpec,
    profile_enabled: bool,
) -> Result<BTreeMap<String, SimulationSummary>> {
    #[cfg(not(feature = "profiling"))]
    let _ = profile_enabled;
    #[cfg(feature = "profiling")]
    let mut profile = {
        let mut profile = SimulationProfile::default();
        profile.set_enabled(profile_enabled);
        profile
    };
    #[cfg(feature = "profiling")]
    let total_start = profile_start(profile.enabled());

    let init_ns = init_ns(spec);
    let registry = SignalRegistry::with_builtins();
    let signal_configs = combined_signal_configs(&spec.strategy_cases)?;
    let mut market_data = MarketDataEngine::from_signal_configs(
        &signal_configs,
        spec.instruments.clone(),
        &registry,
    )?;
    // The shared engine holds the books every case reads, so it has to keep
    // what the cases' feed configs ask it to keep.
    market_data.set_max_book_depth_bps(combined_max_book_depth_bps(&spec.strategy_cases));
    #[cfg(feature = "profiling")]
    let market_data = {
        let mut market_data = market_data;
        market_data.set_profiling_enabled(profile.enabled());
        market_data
    };

    let mut cases = Vec::with_capacity(spec.strategy_cases.len());
    for case in &spec.strategy_cases {
        let options = runtime_options(spec, case);
        let engine = StrategyEngine::from_config(&case.strategy, &options, &registry)
            .with_context(|| format!("failed to build strategy case {}", case.name))?;
        #[cfg(feature = "profiling")]
        let engine = {
            let mut engine = engine;
            engine.set_profiling_enabled(profile.enabled());
            engine
        };
        let mut simulator = simulator_from_spec(spec)?;
        simulator.set_log_retention(false);
        let post_trade_sink = SimulationPostTradeSink::create(&case.output, &engine)
            .with_context(|| format!("failed to open post-trade CSV logs for {}", case.name))?;
        let runner = StrategyRunner::new(engine, simulator, post_trade_sink);
        cases.push(SimulationStrategyCase::new(case.name.clone(), runner));
    }

    let fill_lookahead_groups_ns = simulator_fill_lookahead_groups_ns(spec);
    let max_fill_lookahead_ns = max_fill_lookahead_ns(&fill_lookahead_groups_ns);
    let replay = replay_from_spec(spec, init_ns, replay_end_ns(spec, max_fill_lookahead_ns))?;
    #[cfg(feature = "profiling")]
    let replay = {
        let mut replay = replay;
        replay.set_profiling_enabled(profile.enabled());
        replay
    };
    let mut event_loop = VenueEventLoop::new(
        init_ns,
        spec.end_ns,
        EventLoopClockConfig::from_signal_configs(&signal_configs)?,
    )?;
    let mut handler =
        MultiSimulationReplayHandler::new(market_data, cases, spec.start_ns, profile_enabled);
    let run_summary = if max_fill_lookahead_ns == 0 {
        #[cfg(feature = "profiling")]
        let replay_load_start = profile_start(profile.enabled());
        let mut packet_stream =
            replay.load_continuous_packet_stream(CONTINUOUS_REPLAY_WINDOW_NS)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.replay_load_total, replay_load_start);
        #[cfg(feature = "profiling")]
        let event_loop_start = profile_start(profile.enabled());
        let run_summary = event_loop.run_replay(&mut packet_stream, &mut handler)?;
        packet_stream.take_error()?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_loaded = packet_stream.packet_count() as u64;
            profile.updates_loaded = packet_stream.update_count() as u64;
            profile.packets_seen = run_summary.packets_seen as u64;
            profile.packets_in_window = run_summary.packets_in_window as u64;
            record_profile_counter(&mut profile.event_loop, event_loop_start);
        }

        #[cfg(feature = "profiling")]
        let final_poll_start = profile_start(profile.enabled());
        {
            let final_fair_values = handler.fair_value_snapshots();
            let final_books = handler.market_data.aggregate_books();
            for case in &mut handler.cases {
                case.runner.venue.advance_to(spec.end_ns);
            }
            for case in &mut handler.cases {
                case.poll_venue_and_record_with_context(
                    "at end",
                    spec.end_ns,
                    &final_fair_values,
                    &final_books,
                )?;
            }
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.final_venue_poll, final_poll_start);
        run_summary
    } else {
        #[cfg(feature = "profiling")]
        let replay_load_start = profile_start(profile.enabled());
        let packets = replay.load_packets()?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_loaded = packets.len() as u64;
            profile.updates_loaded = packets.iter().map(|packet| packet.len() as u64).sum();
            record_profile_counter(&mut profile.replay_load_total, replay_load_start);
        }
        let mut cursor = SimulatorLookaheadCursor::new(fill_lookahead_groups_ns);
        #[cfg(feature = "profiling")]
        let event_loop_start = profile_start(profile.enabled());
        let run_summary = run_replay_with_simulator_lookahead(
            &mut event_loop,
            &packets,
            &mut cursor,
            &mut handler,
        )?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_seen = run_summary.packets_seen as u64;
            profile.packets_in_window = run_summary.packets_in_window as u64;
            record_profile_counter(&mut profile.event_loop, event_loop_start);
        }

        #[cfg(feature = "profiling")]
        let final_poll_start = profile_start(profile.enabled());
        cursor.advance_simulator_to_public_time(
            &packets,
            spec.end_ns,
            packets.len(),
            &mut handler,
        )?;
        handler.poll_simulator_until("at end", spec.end_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.final_venue_poll, final_poll_start);
        run_summary
    };

    if run_summary.packets_seen == 0 {
        bail!("historical replay loaded no packets");
    }
    if handler.packets_in_window == 0 {
        bail!("historical replay loaded no packets in the requested simulation window");
    }

    for case in &handler.cases {
        let unseeded = case.runner.engine.unseeded_feeds_in(&handler.market_data);
        ensure_feeds_seeded(&format!("strategy case {}", case.name), unseeded)?;
    }

    let final_fair_values = handler.fair_value_snapshots();
    let mut summaries = BTreeMap::new();
    for (case_spec, case) in spec.strategy_cases.iter().zip(handler.cases.iter_mut()) {
        #[cfg(feature = "profiling")]
        let summary = summarize_multi_case(case, case_spec, &final_fair_values, &mut profile)?;
        #[cfg(not(feature = "profiling"))]
        let summary = summarize_multi_case(case, case_spec, &final_fair_values)?;
        summaries.insert(case.name.clone(), summary);
    }

    #[cfg(feature = "profiling")]
    if profile.enabled() {
        record_profile_counter(&mut profile.total, total_start);
        let mut summary_text = profile.summary();
        summary_text.push_str(&replay.profiling_summary());
        summary_text.push_str(&handler.profile.summary());
        summary_text.push_str(&handler.market_data.profiling_summary());
        for case in &handler.cases {
            summary_text.push_str(&case.runner.engine.profiling_summary());
        }
        eprint!("{summary_text}");
    }

    Ok(summaries)
}

fn summarize_single_case(
    handler: &mut SimulationReplayHandler,
    output: &crate::spec::OutputSpec,
    #[cfg(feature = "profiling")] profile: &mut SimulationProfile,
) -> Result<SimulationSummary> {
    let simulator_submitted_orders = handler.runner.venue.submitted_order_count();
    let simulator_fills = handler.runner.venue.fill_count();
    let output_counts = handler.runner.post_trade_sink.counts();
    #[cfg(feature = "profiling")]
    record_output_counts(profile, output_counts, &handler.state_records);
    #[cfg(feature = "profiling")]
    let csv_start = profile_start(profile.enabled());
    handler.runner.post_trade_sink.flush()?;
    if let Some(path) = &output.states_csv {
        write_state_csv_log(&handler.state_records, path)?;
    }
    #[cfg(feature = "profiling")]
    record_profile_counter(&mut profile.csv_write, csv_start);
    #[cfg(feature = "profiling")]
    let validation_start = profile_start(profile.enabled());
    validate_case_counts(
        "default",
        handler.submitted_orders,
        handler.cancel_requests,
        handler.filled_orders,
        simulator_submitted_orders,
        simulator_fills,
        output_counts.action_submits,
        output_counts.action_cancels,
        output_counts.post_trade_fills,
        output_counts.response_fills,
    )?;
    #[cfg(feature = "profiling")]
    record_profile_counter(&mut profile.summary_validation, validation_start);

    #[cfg(feature = "profiling")]
    let summary_start = profile_start(profile.enabled());
    let ending_mark_prices = final_pnl_marks(
        &handler.runner.engine,
        handler.last_pnl_marks.as_ref(),
        handler.last_metrics,
    )?;

    let summary = handler
        .runner
        .post_trade_sink
        .summary(&handler.runner.engine, &ending_mark_prices)?;
    #[cfg(feature = "profiling")]
    record_profile_counter(&mut profile.summary_generation, summary_start);
    Ok(summary)
}

fn summarize_multi_case(
    case: &mut SimulationStrategyCase,
    case_spec: &SimulationStrategyCaseSpec,
    final_fair_values: &BTreeMap<SignalId, algo_mm_signals::SignalSnapshot>,
    #[cfg(feature = "profiling")] profile: &mut SimulationProfile,
) -> Result<SimulationSummary> {
    let simulator_submitted_orders = case.runner.venue.submitted_order_count();
    let simulator_fills = case.runner.venue.fill_count();
    let output_counts = case.runner.post_trade_sink.counts();
    #[cfg(feature = "profiling")]
    record_output_counts(profile, output_counts, &case.state_records);
    #[cfg(feature = "profiling")]
    let csv_start = profile_start(profile.enabled());
    case.runner.post_trade_sink.flush()?;
    if let Some(path) = &case_spec.output.states_csv {
        write_state_csv_log(&case.state_records, path)?;
    }
    #[cfg(feature = "profiling")]
    record_profile_counter(&mut profile.csv_write, csv_start);
    #[cfg(feature = "profiling")]
    let validation_start = profile_start(profile.enabled());
    validate_case_counts(
        &case.name,
        case.submitted_orders,
        case.cancel_requests,
        case.filled_orders,
        simulator_submitted_orders,
        simulator_fills,
        output_counts.action_submits,
        output_counts.action_cancels,
        output_counts.post_trade_fills,
        output_counts.response_fills,
    )?;
    #[cfg(feature = "profiling")]
    record_profile_counter(&mut profile.summary_validation, validation_start);

    #[cfg(feature = "profiling")]
    let summary_start = profile_start(profile.enabled());
    let ending_mark_prices = final_pnl_marks_from_snapshots(
        &case.runner.engine,
        final_fair_values,
        case.last_pnl_marks.as_ref(),
        case.last_metrics,
    )?;

    let summary = case
        .runner
        .post_trade_sink
        .summary(&case.runner.engine, &ending_mark_prices)?;
    #[cfg(feature = "profiling")]
    record_profile_counter(&mut profile.summary_generation, summary_start);
    Ok(summary)
}

#[cfg(feature = "profiling")]
fn record_output_counts(
    profile: &mut SimulationProfile,
    counts: SimulationOutputCounts,
    states: &[SimulationStateRecord],
) {
    profile.action_records += counts.actions as u64;
    profile.responses += counts.responses as u64;
    profile.state_records += states.len() as u64;
}

#[allow(clippy::too_many_arguments)]
fn validate_case_counts(
    case_name: &str,
    submitted_orders: usize,
    cancel_requests: usize,
    filled_orders: usize,
    simulator_submitted_orders: usize,
    simulator_fills: usize,
    action_submits: usize,
    action_cancels: usize,
    post_trade_fills: usize,
    response_fills: usize,
) -> Result<()> {
    if submitted_orders != simulator_submitted_orders {
        bail!(
            "strategy case {case_name} submitted {submitted_orders} orders but simulator logged {simulator_submitted_orders}"
        );
    }
    if submitted_orders != action_submits {
        bail!(
            "strategy case {case_name} submitted {submitted_orders} orders but wrote {action_submits} submit actions"
        );
    }
    if cancel_requests != action_cancels {
        bail!(
            "strategy case {case_name} requested {cancel_requests} cancels but wrote {action_cancels} cancel actions"
        );
    }
    if filled_orders != post_trade_fills
        || simulator_fills != post_trade_fills
        || response_fills != post_trade_fills
    {
        bail!(
            "strategy case {case_name} fill count mismatch: strategy={filled_orders} simulator={simulator_fills} post_trade={post_trade_fills} responses={response_fills}"
        );
    }
    Ok(())
}

/// A feed that never seeded holds the strategy for the whole run, so the
/// result would be flat and empty rather than a failure. Either the window is
/// too quiet to reach `LEVEL_UPDATES_TO_SEED`, or an order-keyed feed's
/// archived snapshot stream does not cover it.
fn ensure_feeds_seeded(owner: &str, unseeded: Vec<&InstrumentId>) -> Result<()> {
    if unseeded.is_empty() {
        return Ok(());
    }
    bail!(
        "historical replay never seeded {} for {owner}: no snapshot before the window, and too few level updates in it",
        unseeded
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    );
}

fn init_ns(spec: &SimulationSpec) -> Timestamp {
    spec.init_ns
        .unwrap_or_else(|| spec.start_ns.saturating_sub(DEFAULT_INIT_LOOKBACK_NS))
}

fn runtime_options(
    spec: &SimulationSpec,
    case: &SimulationStrategyCaseSpec,
) -> RuntimeBuildOptions {
    let mut options = RuntimeBuildOptions::new(spec.default_tick_size);
    options.starting_positions = case.starting_positions.clone();
    for (instrument, tick_size) in &spec.tick_sizes {
        options = options.with_tick_size(instrument.clone(), *tick_size);
    }
    // Size orders by each instrument's venue rules, as live trading does
    // from the venue's startup reads.
    for (instrument, rules) in &spec.order_rules {
        options = options.with_order_rules(instrument.clone(), *rules);
    }
    // Cancel each simulated instrument the way its live venue does: Kuru,
    // KURU2 and Perpl only by the venue order ID an ack carries.
    for simulator in &spec.simulators {
        options = options.with_cancel_identifier_for_instrument(
            simulator.instrument.clone(),
            cancel_identifier_for_instrument(&simulator.instrument),
        );
    }
    options
}

fn simulator_from_spec(spec: &SimulationSpec) -> Result<MultiInstrumentOrderBookExchangeSimulator> {
    MultiInstrumentOrderBookExchangeSimulator::new(spec.simulators.iter().map(|simulator| {
        (
            simulator.instrument.clone(),
            OrderBookExchangeSimulatorConfig::new(
                simulator.submit_latency_to_md_ms,
                simulator.cancel_latency_to_md_ms,
            )
            .with_modify_latency_to_md_ms(
                simulator
                    .modify_latency_to_md_ms
                    .unwrap_or(simulator.cancel_latency_to_md_ms),
            )
            .with_fill_delta_vs_md_ms(simulator.fill_delta_vs_md_ms)
            .with_fees(spec.fees[&simulator.instrument])
            .with_level_cancel_ahead_exponent(
                simulator
                    .level_cancel_ahead_exponent
                    .unwrap_or(DEFAULT_LEVEL_CANCEL_AHEAD_EXPONENT),
            ),
        )
    }))
    .map_err(anyhow::Error::from)
}

fn replay_from_spec(
    spec: &SimulationSpec,
    init_ns: Timestamp,
    end_ns: Timestamp,
) -> Result<HistoricalReplayRun> {
    Ok(HistoricalReplayRun::new(
        HistoricalMarketDataReader::new(Some(spec.market_data_root.clone()))?,
        spec.instruments.clone(),
        init_ns,
        end_ns,
    )?
    .with_end_coverage_required())
}

fn replay_end_ns(spec: &SimulationSpec, max_fill_lookahead_ns: Timestamp) -> Timestamp {
    spec.end_ns.saturating_add(max_fill_lookahead_ns)
}

fn simulator_fill_lookahead_groups_ns(spec: &SimulationSpec) -> Vec<Timestamp> {
    spec.simulators
        .iter()
        .map(|simulator| {
            if simulator.fill_delta_vs_md_ms < 0 {
                simulator
                    .fill_delta_vs_md_ms
                    .unsigned_abs()
                    .saturating_mul(NS_PER_MS)
            } else {
                0
            }
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn max_fill_lookahead_ns(groups_ns: &[Timestamp]) -> Timestamp {
    groups_ns.iter().copied().max().unwrap_or(0)
}

/// Each instrument's `max_book_depth_bps` across the cases. Cases that
/// disagree are not merged: the tighter cap wins, so no case is handed a book
/// shallower than it asked for.
fn combined_max_book_depth_bps(
    cases: &[SimulationStrategyCaseSpec],
) -> BTreeMap<InstrumentId, Option<f64>> {
    let mut combined: BTreeMap<InstrumentId, Option<f64>> = BTreeMap::new();
    for case in cases {
        for (instrument, limit) in max_book_depth_bps_from_settings(&case.strategy.feed_settings) {
            match combined.entry(instrument) {
                Entry::Vacant(entry) => {
                    entry.insert(limit);
                }
                Entry::Occupied(mut entry) => {
                    let widest = match (*entry.get(), limit) {
                        (None, _) | (_, None) => None,
                        (Some(left), Some(right)) => Some(left.max(right)),
                    };
                    entry.insert(widest);
                }
            }
        }
    }
    combined
}

fn combined_signal_configs(cases: &[SimulationStrategyCaseSpec]) -> Result<Vec<SignalConfig>> {
    let mut keyed = BTreeMap::new();
    let mut unkeyed = Vec::new();
    for case in cases {
        for signal in &case.strategy.signals {
            let Some(id) = &signal.id else {
                unkeyed.push(signal.clone());
                continue;
            };
            match keyed.entry(id.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(signal.clone());
                }
                Entry::Occupied(entry) if entry.get() == signal => {}
                Entry::Occupied(_) => {
                    bail!(
                        "strategy case {} defines signal {id} differently from another case",
                        case.name
                    );
                }
            }
        }
    }
    let mut signals = keyed.into_values().collect::<Vec<_>>();
    signals.extend(unkeyed);
    Ok(signals)
}
