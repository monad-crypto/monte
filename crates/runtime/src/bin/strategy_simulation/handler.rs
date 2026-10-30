use crate::lookahead::LookaheadReplayHandler;
use crate::output::SimulationPostTradeSink;
#[cfg(feature = "profiling")]
use crate::profile::{SimulationHandlerProfile, profile_start, record_profile_counter};
use crate::records::{SimulationStateRecord, record_latest_metrics_and_state};
use algo_mm_core::{BookEvent, InstrumentId, SignalId, Timestamp};
use algo_mm_engine::{
    ClockTick, EventLoopHandler, MarketDataEngine, MarketDataEngineCycle, MarketDataPacket,
};
use algo_mm_execution::{ExecutionVenue, OrderEvent, OrderRequest};
use algo_mm_post_trade::ActionTriggerType;
use algo_mm_signals::{SignalNotification, SignalSnapshot};
use algo_mm_simulator::MultiInstrumentOrderBookExchangeSimulator;
use algo_mm_strategy::{
    StrategyEngineCycle, StrategyEngineOrderEventCycle, StrategyMetrics, StrategyRunner,
};
use anyhow::{Result, anyhow};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) struct SimulationReplayHandler {
    pub(crate) runner:
        StrategyRunner<MultiInstrumentOrderBookExchangeSimulator, SimulationPostTradeSink>,
    pub(crate) start_ns: Timestamp,
    pub(crate) submitted_orders: usize,
    pub(crate) cancel_requests: usize,
    pub(crate) cancelled_orders: usize,
    pub(crate) filled_orders: usize,
    pub(crate) packets_in_window: usize,
    pub(crate) last_metrics: Option<StrategyMetrics>,
    pub(crate) last_pnl_marks: Option<BTreeMap<InstrumentId, f64>>,
    pub(crate) state_records: Vec<SimulationStateRecord>,
    #[cfg(feature = "profiling")]
    pub(crate) profile: SimulationHandlerProfile,
}

impl SimulationReplayHandler {
    pub(crate) fn new(
        runner: StrategyRunner<MultiInstrumentOrderBookExchangeSimulator, SimulationPostTradeSink>,
        start_ns: Timestamp,
        profile_enabled: bool,
    ) -> Self {
        #[cfg(not(feature = "profiling"))]
        let _ = profile_enabled;
        #[cfg(feature = "profiling")]
        let mut profile = SimulationHandlerProfile::default();
        #[cfg(feature = "profiling")]
        profile.set_enabled(profile_enabled);
        Self {
            runner,
            start_ns,
            submitted_orders: 0,
            cancel_requests: 0,
            cancelled_orders: 0,
            filled_orders: 0,
            packets_in_window: 0,
            last_metrics: None,
            last_pnl_marks: None,
            state_records: Vec::new(),
            #[cfg(feature = "profiling")]
            profile,
        }
    }

    fn record_strategy_cycle(&mut self, timestamp: Timestamp, cycle: &StrategyEngineCycle) {
        #[cfg(feature = "profiling")]
        let record_start = profile_start(self.profile.enabled());
        record_latest_metrics_and_state(
            timestamp,
            cycle.metrics,
            &self.runner.engine.strategy.state,
            &mut self.last_metrics,
            &mut self.state_records,
        );
        self.record_latest_pnl_mark_signals(cycle.pnl_mark_values.as_ref());
        count_order_requests(
            &cycle.order_requests,
            &mut self.submitted_orders,
            &mut self.cancel_requests,
        );
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.record_strategy_cycle, record_start);
    }

    pub(crate) fn poll_venue_and_record(
        &mut self,
        context: &str,
        fallback_timestamp: Timestamp,
    ) -> Result<()> {
        #[cfg(feature = "profiling")]
        let poll_start = profile_start(self.profile.enabled());
        let cycles = self
            .runner
            .poll_venue()
            .map_err(|error| anyhow!("failed to poll simulator {context}: {error:?}"))?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_poll, poll_start);
        if cycles.is_empty() {
            return Ok(());
        }
        // Recording an order event reads a book only to resolve the order's
        // own BBO, so the reference feeds' books need not be built.
        #[cfg(feature = "profiling")]
        let books_start = profile_start(self.profile.enabled());
        let books = self.runner.engine.actor_books();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.order_event_books, books_start);
        for cycle in cycles {
            self.record_order_event_cycle(&cycle, fallback_timestamp, &books)?;
        }
        Ok(())
    }

    fn record_order_event_cycle(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
        fallback_timestamp: Timestamp,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<()> {
        #[cfg(feature = "profiling")]
        let record_start = profile_start(self.profile.enabled());
        #[cfg(feature = "profiling")]
        {
            self.profile.order_event_cycles += 1;
        }
        count_order_requests(
            &cycle.order_requests,
            &mut self.submitted_orders,
            &mut self.cancel_requests,
        );
        count_order_event(
            cycle.applied_order_event.as_ref(),
            &mut self.cancelled_orders,
            &mut self.filled_orders,
        );
        self.runner.post_trade_sink.write_response_for_event(
            cycle.response_order_event.as_ref(),
            cycle.fill_record.as_ref(),
            self.runner.engine.prod_strategy_id,
            books,
        )?;
        let event_timestamp = cycle
            .response_order_event
            .as_ref()
            .or(cycle.applied_order_event.as_ref())
            .map(OrderEvent::timestamp)
            .unwrap_or(fallback_timestamp);
        record_latest_metrics_and_state(
            event_timestamp,
            cycle.metrics,
            &self.runner.engine.strategy.state,
            &mut self.last_metrics,
            &mut self.state_records,
        );
        self.record_latest_pnl_marks_from_engine();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.record_order_event_cycle, record_start);
        Ok(())
    }

    /// The cycle for a PnL-mark resume that came due, unless an order event
    /// polled since already ran the mark that resumed the strategy.
    fn run_deadline_cycle(&mut self, timestamp: Timestamp) -> Result<()> {
        if !deadline_due(self.runner.engine.next_deadline_ns(), timestamp) {
            return Ok(());
        }
        let cycle = self
            .runner
            .on_deadline(timestamp, ActionTriggerType::PnlMarkResume)
            .map_err(|error| anyhow!("failed to process deadline: {error:?}"))?;
        self.record_strategy_cycle(timestamp, &cycle);
        Ok(())
    }

    fn record_latest_pnl_mark_signals(&mut self, valuations: Option<&BTreeMap<InstrumentId, f64>>) {
        if let Some(valuations) = valuations {
            self.last_pnl_marks = Some(valuations.clone());
        }
    }

    fn record_latest_pnl_marks_from_engine(&mut self) {
        if let Some(valuations) = self.runner.engine.pnl_mark_values() {
            self.last_pnl_marks = Some(valuations);
        }
    }
}

impl LookaheadReplayHandler for SimulationReplayHandler {
    fn on_simulator_market_data_packet(
        &mut self,
        lookahead_ns: Timestamp,
        packet: &MarketDataPacket,
    ) {
        #[cfg(feature = "profiling")]
        let venue_start = profile_start(self.profile.enabled());
        self.runner
            .venue
            .on_market_data_packet_for_lookahead_group(lookahead_ns, packet);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_on_market_data, venue_start);
    }

    fn advance_simulator_to(&mut self, lookahead_ns: Timestamp, timestamp: Timestamp) {
        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        self.runner
            .venue
            .advance_lookahead_group_to(lookahead_ns, timestamp);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
    }

    fn poll_simulator_until(&mut self, context: &str, timestamp: Timestamp) -> Result<()> {
        #[cfg(feature = "profiling")]
        let poll_start = profile_start(self.profile.enabled());
        let events = self.runner.venue.poll_until(timestamp);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_poll, poll_start);
        if events.is_empty() {
            return Ok(());
        }
        // Recording an order event reads a book only to resolve the order's
        // own BBO, so the reference feeds' books need not be built.
        #[cfg(feature = "profiling")]
        let books_start = profile_start(self.profile.enabled());
        let books = self.runner.engine.actor_books();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.order_event_books, books_start);
        for event in events {
            let cycle = self
                .runner
                .on_order_event(event)
                .map_err(|error| anyhow!("failed to poll simulator {context}: {error:?}"))?;
            self.record_order_event_cycle(&cycle, timestamp, &books)?;
        }
        Ok(())
    }

    fn on_public_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return Ok(());
        }
        #[cfg(feature = "profiling")]
        let tick_start = profile_start(self.profile.enabled());
        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        let cycle = self
            .runner
            .on_time_clock_with_start_time(
                tick.timestamp_ns,
                &tick.time_clock_intervals_ns,
                self.start_ns,
            )
            .map_err(|error| anyhow!("failed to process time clock: {error:?}"))?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_time_clock, strategy_start);
        self.record_strategy_cycle(tick.timestamp_ns, &cycle);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.time_clock_ticks, tick_start);
        Ok(())
    }

    fn on_public_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        #[cfg(feature = "profiling")]
        let packet_start = profile_start(self.profile.enabled());
        let timestamp = packet.timestamp();
        if timestamp >= self.start_ns {
            self.packets_in_window += 1;
        }

        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        let cycle = self
            .runner
            .on_market_data_packet_with_start_time(packet, self.start_ns)
            .map_err(|error| anyhow!("failed to process strategy packet: {error:?}"))?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_market_data, strategy_start);
        self.record_strategy_cycle(timestamp, &cycle);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.market_data_packets, packet_start);
        Ok(())
    }

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.runner.engine.next_deadline_ns()
    }

    fn on_public_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        self.run_deadline_cycle(timestamp)
    }
}

impl EventLoopHandler for SimulationReplayHandler {
    type Error = anyhow::Error;

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.runner.engine.next_deadline_ns()
    }

    fn on_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        self.runner.venue.advance_to(timestamp);
        self.poll_venue_and_record("before deadline", timestamp)?;
        self.run_deadline_cycle(timestamp)?;
        self.runner.venue.advance_to(timestamp);
        self.poll_venue_and_record("after deadline", timestamp)
    }

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return Ok(());
        }
        #[cfg(feature = "profiling")]
        let tick_start = profile_start(self.profile.enabled());
        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        self.runner.venue.advance_to(tick.timestamp_ns);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
        self.poll_venue_and_record("before time clock", tick.timestamp_ns)?;

        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        let cycle = self
            .runner
            .on_time_clock_with_start_time(
                tick.timestamp_ns,
                &tick.time_clock_intervals_ns,
                self.start_ns,
            )
            .map_err(|error| anyhow!("failed to process time clock: {error:?}"))?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_time_clock, strategy_start);
        self.record_strategy_cycle(tick.timestamp_ns, &cycle);

        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        self.runner.venue.advance_to(tick.timestamp_ns);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
        self.poll_venue_and_record("after time clock", tick.timestamp_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.time_clock_ticks, tick_start);
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        #[cfg(feature = "profiling")]
        let packet_start = profile_start(self.profile.enabled());
        let timestamp = packet.timestamp();
        if timestamp >= self.start_ns {
            self.packets_in_window += 1;
        }
        #[cfg(feature = "profiling")]
        let venue_start = profile_start(self.profile.enabled());
        self.runner.venue.on_market_data_packet(&packet);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_on_market_data, venue_start);
        self.poll_venue_and_record("before packet", timestamp)?;

        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        let cycle = self
            .runner
            .on_market_data_packet_with_start_time(packet, self.start_ns)
            .map_err(|error| anyhow!("failed to process strategy packet: {error:?}"))?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_market_data, strategy_start);
        self.record_strategy_cycle(timestamp, &cycle);

        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        self.runner.venue.advance_to(timestamp);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
        self.poll_venue_and_record("after packet", timestamp)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.market_data_packets, packet_start);
        Ok(())
    }
}

pub(crate) struct SimulationStrategyCase {
    pub(crate) name: String,
    pub(crate) runner:
        StrategyRunner<MultiInstrumentOrderBookExchangeSimulator, SimulationPostTradeSink>,
    pub(crate) submitted_orders: usize,
    pub(crate) cancel_requests: usize,
    pub(crate) cancelled_orders: usize,
    pub(crate) filled_orders: usize,
    pub(crate) last_metrics: Option<StrategyMetrics>,
    pub(crate) last_pnl_marks: Option<BTreeMap<InstrumentId, f64>>,
    pub(crate) state_records: Vec<SimulationStateRecord>,
}

impl SimulationStrategyCase {
    pub(crate) fn new(
        name: String,
        runner: StrategyRunner<MultiInstrumentOrderBookExchangeSimulator, SimulationPostTradeSink>,
    ) -> Self {
        Self {
            name,
            runner,
            submitted_orders: 0,
            cancel_requests: 0,
            cancelled_orders: 0,
            filled_orders: 0,
            last_metrics: None,
            last_pnl_marks: None,
            state_records: Vec::new(),
        }
    }

    fn record_strategy_cycle(
        &mut self,
        timestamp: Timestamp,
        cycle: &StrategyEngineCycle,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
    ) {
        record_latest_metrics_and_state(
            timestamp,
            cycle.metrics,
            &self.runner.engine.strategy.state,
            &mut self.last_metrics,
            &mut self.state_records,
        );
        self.record_latest_pnl_marks_from(fair_values);
        count_order_requests(
            &cycle.order_requests,
            &mut self.submitted_orders,
            &mut self.cancel_requests,
        );
    }

    pub(crate) fn poll_venue_and_record_with_context(
        &mut self,
        context: &str,
        fallback_timestamp: Timestamp,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<()> {
        let cycles = self.poll_venue_with_context(context, fair_values, books)?;
        for cycle in cycles {
            self.record_order_event_cycle(&cycle, fallback_timestamp, fair_values, books)?;
        }
        Ok(())
    }

    fn poll_venue_with_context(
        &mut self,
        context: &str,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>> {
        self.runner
            .poll_venue_with_context(fair_values, books)
            .map_err(|error| {
                anyhow!(
                    "failed to poll simulator {context} for strategy case {}: {error:?}",
                    self.name
                )
            })
    }

    fn poll_venue_events(&mut self) -> Vec<OrderEvent> {
        self.runner.venue.poll()
    }

    fn poll_venue_events_until(&mut self, timestamp: Timestamp) -> Vec<OrderEvent> {
        self.runner.venue.poll_until(timestamp)
    }

    fn process_order_event_with_context(
        &mut self,
        context: &str,
        event: OrderEvent,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<StrategyEngineOrderEventCycle> {
        self.runner
            .on_order_event_with_context(event, fair_values, books)
            .map_err(|error| {
                anyhow!(
                    "failed to process simulator {context} event for strategy case {}: {error:?}",
                    self.name
                )
            })
    }

    fn record_order_event_cycle(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
        fallback_timestamp: Timestamp,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<()> {
        count_order_requests(
            &cycle.order_requests,
            &mut self.submitted_orders,
            &mut self.cancel_requests,
        );
        count_order_event(
            cycle.applied_order_event.as_ref(),
            &mut self.cancelled_orders,
            &mut self.filled_orders,
        );
        self.runner.post_trade_sink.write_response_for_event(
            cycle.response_order_event.as_ref(),
            cycle.fill_record.as_ref(),
            self.runner.engine.prod_strategy_id,
            books,
        )?;
        let event_timestamp = cycle
            .response_order_event
            .as_ref()
            .or(cycle.applied_order_event.as_ref())
            .map(OrderEvent::timestamp)
            .unwrap_or(fallback_timestamp);
        record_latest_metrics_and_state(
            event_timestamp,
            cycle.metrics,
            &self.runner.engine.strategy.state,
            &mut self.last_metrics,
            &mut self.state_records,
        );
        self.record_latest_pnl_marks_from(fair_values);
        Ok(())
    }

    fn record_latest_pnl_marks_from(&mut self, fair_values: &BTreeMap<SignalId, SignalSnapshot>) {
        if let Some(valuations) = self.runner.engine.pnl_mark_values_from(fair_values) {
            self.last_pnl_marks = Some(valuations);
        }
    }
}

pub(crate) struct MultiSimulationReplayHandler {
    pub(crate) market_data: MarketDataEngine,
    pub(crate) cases: Vec<SimulationStrategyCase>,
    /// Every signal any case reads, deduped once. Cases in a sweep mostly
    /// share ids, and `snapshots()` runs on every packet and venue poll.
    fair_value_signal_ids: Vec<SignalId>,
    /// Every instrument any case's Actors quote, deduped once, for the same
    /// reason: `books()` runs just as often, and a reference feed's book is
    /// never looked up.
    actor_instruments: Vec<InstrumentId>,
    pub(crate) start_ns: Timestamp,
    pub(crate) packets_in_window: usize,
    #[cfg(feature = "profiling")]
    pub(crate) profile: SimulationHandlerProfile,
}

impl MultiSimulationReplayHandler {
    pub(crate) fn new(
        market_data: MarketDataEngine,
        cases: Vec<SimulationStrategyCase>,
        start_ns: Timestamp,
        profile_enabled: bool,
    ) -> Self {
        #[cfg(not(feature = "profiling"))]
        let _ = profile_enabled;
        #[cfg(feature = "profiling")]
        let mut profile = SimulationHandlerProfile::default();
        #[cfg(feature = "profiling")]
        profile.set_enabled(profile_enabled);
        let fair_value_signal_ids = cases
            .iter()
            .flat_map(|case| case.runner.engine.fair_value_signal_ids())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let actor_instruments = cases
            .iter()
            .flat_map(|case| case.runner.engine.actor_instruments())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        Self {
            market_data,
            cases,
            fair_value_signal_ids,
            actor_instruments,
            start_ns,
            packets_in_window: 0,
            #[cfg(feature = "profiling")]
            profile,
        }
    }

    /// Snapshots of the signals any case reads, not the whole graph.
    pub(crate) fn fair_value_snapshots(&self) -> BTreeMap<SignalId, SignalSnapshot> {
        self.market_data
            .signal_snapshots_for(&self.fair_value_signal_ids)
    }

    fn snapshots(&mut self) -> BTreeMap<SignalId, SignalSnapshot> {
        #[cfg(feature = "profiling")]
        let start = profile_start(self.profile.enabled());
        let snapshots = self.fair_value_snapshots();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.shared_signal_snapshots, start);
        snapshots
    }

    /// The books of the instruments any case's Actors quote, which is every
    /// instrument a case looks a book up by. Crossed feeds are checked on the
    /// shared feeds, so a reference feed needs no book here.
    fn books(&mut self) -> BTreeMap<InstrumentId, BookEvent> {
        #[cfg(feature = "profiling")]
        let start = profile_start(self.profile.enabled());
        let books = self
            .market_data
            .aggregate_books_for(self.actor_instruments.iter());
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.shared_books, start);
        books
    }

    fn poll_all_venues(&mut self, context: &str, fallback_timestamp: Timestamp) -> Result<()> {
        let mut events_by_case = Vec::with_capacity(self.cases.len());
        let mut has_events = false;
        for case in &mut self.cases {
            #[cfg(feature = "profiling")]
            let poll_start = profile_start(self.profile.enabled());
            let events = case.poll_venue_events();
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.venue_poll, poll_start);
            has_events |= !events.is_empty();
            events_by_case.push(events);
        }
        if !has_events {
            return Ok(());
        }

        let fair_values = self.snapshots();
        let books = self.books();
        for (case, events) in self.cases.iter_mut().zip(events_by_case.into_iter()) {
            for event in events {
                let cycle =
                    case.process_order_event_with_context(context, event, &fair_values, &books)?;
                #[cfg(feature = "profiling")]
                let record_start = profile_start(self.profile.enabled());
                #[cfg(feature = "profiling")]
                {
                    self.profile.order_event_cycles += 1;
                }
                case.record_order_event_cycle(&cycle, fallback_timestamp, &fair_values, &books)?;
                #[cfg(feature = "profiling")]
                record_profile_counter(&mut self.profile.record_order_event_cycle, record_start);
            }
        }
        Ok(())
    }

    /// The earliest deadline of any case.
    fn next_case_deadline_ns(&self) -> Option<Timestamp> {
        self.cases
            .iter()
            .filter_map(|case| case.runner.engine.next_deadline_ns())
            .min()
    }

    /// A cycle for each case whose PnL-mark resume came due by `timestamp`,
    /// against the shared engine advanced to it. The other cases run nothing,
    /// as each would alone.
    fn run_deadline_cycles(&mut self, timestamp: Timestamp) -> Result<()> {
        let due = self
            .cases
            .iter()
            .map(|case| deadline_due(case.runner.engine.next_deadline_ns(), timestamp))
            .collect::<Vec<_>>();
        if !due.contains(&true) {
            return Ok(());
        }
        let signal_notifications = self.market_data.set_now_ns(timestamp);
        let fair_values = self.snapshots();
        let books = self.books();
        for (case, due) in self.cases.iter_mut().zip(due) {
            if !due {
                continue;
            }
            let cycle = case
                .runner
                .on_shared_deadline_cycle(
                    timestamp,
                    ActionTriggerType::PnlMarkResume,
                    &signal_notifications,
                    &fair_values,
                    &books,
                    &self.market_data,
                )
                .map_err(|error| {
                    anyhow!(
                        "failed to process deadline for strategy case {}: {error:?}",
                        case.name
                    )
                })?;
            case.record_strategy_cycle(timestamp, &cycle, &fair_values);
        }
        Ok(())
    }

    fn record_strategy_cycles(
        &mut self,
        timestamp: Timestamp,
        cycles: &[StrategyEngineCycle],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
    ) {
        for (case, cycle) in self.cases.iter_mut().zip(cycles.iter()) {
            #[cfg(feature = "profiling")]
            let record_start = profile_start(self.profile.enabled());
            case.record_strategy_cycle(timestamp, cycle, fair_values);
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.record_strategy_cycle, record_start);
        }
    }
}

impl LookaheadReplayHandler for MultiSimulationReplayHandler {
    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.next_case_deadline_ns()
    }

    fn on_public_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        self.run_deadline_cycles(timestamp)
    }

    fn on_simulator_market_data_packet(
        &mut self,
        lookahead_ns: Timestamp,
        packet: &MarketDataPacket,
    ) {
        #[cfg(feature = "profiling")]
        let venue_start = profile_start(self.profile.enabled());
        for case in &mut self.cases {
            case.runner
                .venue
                .on_market_data_packet_for_lookahead_group(lookahead_ns, packet);
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_on_market_data, venue_start);
    }

    fn advance_simulator_to(&mut self, lookahead_ns: Timestamp, timestamp: Timestamp) {
        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        for case in &mut self.cases {
            case.runner
                .venue
                .advance_lookahead_group_to(lookahead_ns, timestamp);
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
    }

    fn poll_simulator_until(&mut self, context: &str, timestamp: Timestamp) -> Result<()> {
        let mut events_by_case = Vec::with_capacity(self.cases.len());
        let mut has_events = false;
        for case in &mut self.cases {
            #[cfg(feature = "profiling")]
            let poll_start = profile_start(self.profile.enabled());
            let events = case.poll_venue_events_until(timestamp);
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.venue_poll, poll_start);
            has_events |= !events.is_empty();
            events_by_case.push(events);
        }
        if !has_events {
            return Ok(());
        }

        let fair_values = self.snapshots();
        let books = self.books();
        for (case, events) in self.cases.iter_mut().zip(events_by_case.into_iter()) {
            for event in events {
                let cycle =
                    case.process_order_event_with_context(context, event, &fair_values, &books)?;
                #[cfg(feature = "profiling")]
                let record_start = profile_start(self.profile.enabled());
                #[cfg(feature = "profiling")]
                {
                    self.profile.order_event_cycles += 1;
                }
                case.record_order_event_cycle(&cycle, timestamp, &fair_values, &books)?;
                #[cfg(feature = "profiling")]
                record_profile_counter(&mut self.profile.record_order_event_cycle, record_start);
            }
        }
        Ok(())
    }

    fn on_public_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return Ok(());
        }

        #[cfg(feature = "profiling")]
        let tick_start = profile_start(self.profile.enabled());
        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        let signal_notifications = self
            .market_data
            .on_time_clock(tick.timestamp_ns, &tick.time_clock_intervals_ns);
        let fair_values = self.snapshots();
        let books = self.books();
        let mut cycles = Vec::with_capacity(self.cases.len());
        for case in &mut self.cases {
            let cycle = case
                .runner
                .on_shared_time_clock_cycle(
                    tick.timestamp_ns,
                    self.start_ns,
                    &signal_notifications,
                    &fair_values,
                    &books,
                    &self.market_data,
                )
                .map_err(|error| {
                    anyhow!(
                        "failed to process time clock for strategy case {}: {error:?}",
                        case.name
                    )
                })?;
            cycles.push(cycle);
        }

        let tail_notifications = self.market_data.on_before_end_of_packet();
        if tail_notifications.is_empty() {
            #[cfg(feature = "profiling")]
            {
                self.profile.empty_signal_tails += 1;
            }
            self.record_strategy_cycles(tick.timestamp_ns, &cycles, &fair_values);
        } else {
            let tail_fair_values = self.snapshots();
            let tail_books = self.books();
            for (case, cycle) in self.cases.iter_mut().zip(cycles.iter_mut()) {
                case.runner
                    .on_shared_signal_tail(
                        tick.timestamp_ns,
                        self.start_ns,
                        cycle,
                        &tail_notifications,
                        ActionTriggerType::TimeClock,
                        &tail_fair_values,
                        &tail_books,
                        &self.market_data,
                    )
                    .map_err(|error| {
                        anyhow!(
                            "failed to process time clock tail for strategy case {}: {error:?}",
                            case.name
                        )
                    })?;
            }
            self.record_strategy_cycles(tick.timestamp_ns, &cycles, &tail_fair_values);
        }

        self.market_data.on_time_clock_cleanup();
        self.market_data.on_after_packet();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_time_clock, strategy_start);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.time_clock_ticks, tick_start);
        Ok(())
    }

    fn on_public_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        #[cfg(feature = "profiling")]
        let packet_start = profile_start(self.profile.enabled());
        let timestamp = packet.timestamp();
        if timestamp >= self.start_ns {
            self.packets_in_window += 1;
        }

        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        let signal_notifications = flatten_signal_notifications(self.market_data.on_packet(packet));
        let fair_values = self.snapshots();
        let books = self.books();
        let mut cycles = Vec::with_capacity(self.cases.len());
        for case in &mut self.cases {
            let cycle = case
                .runner
                .on_shared_market_data_cycle(
                    timestamp,
                    self.start_ns,
                    &signal_notifications,
                    &fair_values,
                    &books,
                    &self.market_data,
                )
                .map_err(|error| {
                    anyhow!(
                        "failed to process strategy packet for strategy case {}: {error:?}",
                        case.name
                    )
                })?;
            cycles.push(cycle);
        }

        let tail_notifications = self.market_data.on_before_end_of_packet();
        if tail_notifications.is_empty() {
            #[cfg(feature = "profiling")]
            {
                self.profile.empty_signal_tails += 1;
            }
            self.record_strategy_cycles(timestamp, &cycles, &fair_values);
        } else {
            let tail_fair_values = self.snapshots();
            let tail_books = self.books();
            for (case, cycle) in self.cases.iter_mut().zip(cycles.iter_mut()) {
                case.runner
                    .on_shared_signal_tail(
                        timestamp,
                        self.start_ns,
                        cycle,
                        &tail_notifications,
                        ActionTriggerType::EndOfPacket,
                        &tail_fair_values,
                        &tail_books,
                        &self.market_data,
                    )
                    .map_err(|error| {
                        anyhow!(
                            "failed to process packet tail for strategy case {}: {error:?}",
                            case.name
                        )
                    })?;
            }
            self.record_strategy_cycles(timestamp, &cycles, &tail_fair_values);
        }

        self.market_data.on_after_packet();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_market_data, strategy_start);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.market_data_packets, packet_start);
        Ok(())
    }
}

impl EventLoopHandler for MultiSimulationReplayHandler {
    type Error = anyhow::Error;

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.next_case_deadline_ns()
    }

    fn on_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        for case in &mut self.cases {
            case.runner.venue.advance_to(timestamp);
        }
        self.poll_all_venues("before deadline", timestamp)?;
        self.run_deadline_cycles(timestamp)?;
        for case in &mut self.cases {
            case.runner.venue.advance_to(timestamp);
        }
        self.poll_all_venues("after deadline", timestamp)
    }

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return Ok(());
        }

        #[cfg(feature = "profiling")]
        let tick_start = profile_start(self.profile.enabled());
        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        for case in &mut self.cases {
            case.runner.venue.advance_to(tick.timestamp_ns);
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
        self.poll_all_venues("before time clock", tick.timestamp_ns)?;

        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        let signal_notifications = self
            .market_data
            .on_time_clock(tick.timestamp_ns, &tick.time_clock_intervals_ns);
        let fair_values = self.snapshots();
        let books = self.books();
        let mut cycles = Vec::with_capacity(self.cases.len());
        for case in &mut self.cases {
            let cycle = case
                .runner
                .on_shared_time_clock_cycle(
                    tick.timestamp_ns,
                    self.start_ns,
                    &signal_notifications,
                    &fair_values,
                    &books,
                    &self.market_data,
                )
                .map_err(|error| {
                    anyhow!(
                        "failed to process time clock for strategy case {}: {error:?}",
                        case.name
                    )
                })?;
            cycles.push(cycle);
        }

        let tail_notifications = self.market_data.on_before_end_of_packet();
        if tail_notifications.is_empty() {
            #[cfg(feature = "profiling")]
            {
                self.profile.empty_signal_tails += 1;
            }
            self.record_strategy_cycles(tick.timestamp_ns, &cycles, &fair_values);
        } else {
            let tail_fair_values = self.snapshots();
            let tail_books = self.books();
            for (case, cycle) in self.cases.iter_mut().zip(cycles.iter_mut()) {
                case.runner
                    .on_shared_signal_tail(
                        tick.timestamp_ns,
                        self.start_ns,
                        cycle,
                        &tail_notifications,
                        ActionTriggerType::TimeClock,
                        &tail_fair_values,
                        &tail_books,
                        &self.market_data,
                    )
                    .map_err(|error| {
                        anyhow!(
                            "failed to process time clock tail for strategy case {}: {error:?}",
                            case.name
                        )
                    })?;
            }
            self.record_strategy_cycles(tick.timestamp_ns, &cycles, &tail_fair_values);
        }

        self.market_data.on_time_clock_cleanup();
        self.market_data.on_after_packet();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_time_clock, strategy_start);
        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        for case in &mut self.cases {
            case.runner.venue.advance_to(tick.timestamp_ns);
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
        self.poll_all_venues("after time clock", tick.timestamp_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.time_clock_ticks, tick_start);
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        #[cfg(feature = "profiling")]
        let packet_start = profile_start(self.profile.enabled());
        let timestamp = packet.timestamp();
        if timestamp >= self.start_ns {
            self.packets_in_window += 1;
        }

        #[cfg(feature = "profiling")]
        let venue_start = profile_start(self.profile.enabled());
        for case in &mut self.cases {
            case.runner.venue.on_market_data_packet(&packet);
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_on_market_data, venue_start);
        self.poll_all_venues("before packet", timestamp)?;

        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        let signal_notifications = flatten_signal_notifications(self.market_data.on_packet(packet));
        let fair_values = self.snapshots();
        let books = self.books();
        let mut cycles = Vec::with_capacity(self.cases.len());
        for case in &mut self.cases {
            let cycle = case
                .runner
                .on_shared_market_data_cycle(
                    timestamp,
                    self.start_ns,
                    &signal_notifications,
                    &fair_values,
                    &books,
                    &self.market_data,
                )
                .map_err(|error| {
                    anyhow!(
                        "failed to process strategy packet for strategy case {}: {error:?}",
                        case.name
                    )
                })?;
            cycles.push(cycle);
        }

        let tail_notifications = self.market_data.on_before_end_of_packet();
        if tail_notifications.is_empty() {
            #[cfg(feature = "profiling")]
            {
                self.profile.empty_signal_tails += 1;
            }
            self.record_strategy_cycles(timestamp, &cycles, &fair_values);
        } else {
            let tail_fair_values = self.snapshots();
            let tail_books = self.books();
            for (case, cycle) in self.cases.iter_mut().zip(cycles.iter_mut()) {
                case.runner
                    .on_shared_signal_tail(
                        timestamp,
                        self.start_ns,
                        cycle,
                        &tail_notifications,
                        ActionTriggerType::EndOfPacket,
                        &tail_fair_values,
                        &tail_books,
                        &self.market_data,
                    )
                    .map_err(|error| {
                        anyhow!(
                            "failed to process packet tail for strategy case {}: {error:?}",
                            case.name
                        )
                    })?;
            }
            self.record_strategy_cycles(timestamp, &cycles, &tail_fair_values);
        }

        self.market_data.on_after_packet();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_market_data, strategy_start);
        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        for case in &mut self.cases {
            case.runner.venue.advance_to(timestamp);
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
        self.poll_all_venues("after packet", timestamp)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.market_data_packets, packet_start);
        Ok(())
    }
}

/// Whether a strategy's deadline has come due by `timestamp`.
fn deadline_due(deadline_ns: Option<Timestamp>, timestamp: Timestamp) -> bool {
    deadline_ns.is_some_and(|deadline_ns| deadline_ns <= timestamp)
}

fn flatten_signal_notifications(cycles: Vec<MarketDataEngineCycle>) -> Vec<SignalNotification> {
    let mut cycles = cycles.into_iter();
    let Some(first_cycle) = cycles.next() else {
        return Vec::new();
    };
    let mut notifications = cycle_signal_notifications(first_cycle);
    for cycle in cycles {
        notifications.extend(cycle_signal_notifications(cycle));
    }
    notifications
}

fn cycle_signal_notifications(cycle: MarketDataEngineCycle) -> Vec<SignalNotification> {
    match cycle {
        MarketDataEngineCycle::Book {
            signal_notifications,
            ..
        }
        | MarketDataEngineCycle::MultiLevelBook {
            signal_notifications,
            ..
        }
        | MarketDataEngineCycle::Trade {
            signal_notifications,
            ..
        } => signal_notifications,
    }
}

fn count_order_requests(
    requests: &[OrderRequest],
    submitted_orders: &mut usize,
    cancel_requests: &mut usize,
) {
    for request in requests {
        match request {
            OrderRequest::Submit(_) => *submitted_orders += 1,
            // A replace cancels its parent and submits a new order.
            OrderRequest::Replace(_) => {
                *submitted_orders += 1;
                *cancel_requests += 1;
            }
            OrderRequest::Cancel(_) => *cancel_requests += 1,
        }
    }
}

fn count_order_event(
    event: Option<&OrderEvent>,
    cancelled_orders: &mut usize,
    filled_orders: &mut usize,
) {
    match event {
        Some(OrderEvent::CancelAccepted { .. }) => *cancelled_orders += 1,
        Some(OrderEvent::Filled { .. }) => *filled_orders += 1,
        _ => {}
    }
}
