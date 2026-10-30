use crate::{MarketDataPacket, StrategyEngine, StrategyEngineCycle, StrategyEngineOrderEventCycle};
use algo_mm_core::{
    ActionLifecycleTimestamps, BookEvent, InstrumentId, InternalOrderId,
    ResponseLifecycleTimestamps, SignalId, Timestamp, wall_timestamp_ns,
};
use algo_mm_engine::MarketDataEngine;
use algo_mm_execution::{
    ExecutionError, ExecutionVenue, OrderEvent, OrderManagerError, OrderRequest, TimedOrderEvent,
};
use algo_mm_feed::{BookUpdate, TradeUpdate};
use algo_mm_post_trade::{ActionRecord, ActionTriggerType, PostTradeSink};
use algo_mm_signals::{SignalNotification, SignalSnapshot};
use std::collections::BTreeMap;

pub struct StrategyRunner<V, S> {
    pub engine: StrategyEngine,
    pub venue: V,
    pub post_trade_sink: S,
    wall_clock_lifecycle_timestamps: bool,
    current_action_lifecycle_timestamps: ActionLifecycleTimestamps,
    latest_market_data_source_ts_seen: Option<Timestamp>,
    latest_market_data_receive_ts_seen: Option<Timestamp>,
    pending_action_records: BTreeMap<InternalOrderId, ActionRecord>,
}

#[derive(Debug)]
pub enum StrategyRunnerError<SinkError> {
    Strategy(OrderManagerError),
    Venue(ExecutionError),
    PostTrade(SinkError),
}

impl<SinkError> From<OrderManagerError> for StrategyRunnerError<SinkError> {
    fn from(error: OrderManagerError) -> Self {
        Self::Strategy(error)
    }
}

impl<SinkError> From<ExecutionError> for StrategyRunnerError<SinkError> {
    fn from(error: ExecutionError) -> Self {
        Self::Venue(error)
    }
}

impl<V, S> StrategyRunner<V, S>
where
    V: ExecutionVenue,
    S: PostTradeSink,
{
    pub fn new(engine: StrategyEngine, venue: V, post_trade_sink: S) -> Self {
        Self {
            engine,
            venue,
            post_trade_sink,
            wall_clock_lifecycle_timestamps: false,
            current_action_lifecycle_timestamps: ActionLifecycleTimestamps::default(),
            latest_market_data_source_ts_seen: None,
            latest_market_data_receive_ts_seen: None,
            pending_action_records: BTreeMap::new(),
        }
    }

    pub fn enable_wall_clock_lifecycle_timestamps(&mut self) {
        self.wall_clock_lifecycle_timestamps = true;
    }

    pub fn on_book_update(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: BookUpdate,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_book_update(instrument, update)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_trade_update(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: TradeUpdate,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_trade_update(instrument, update)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_market_data_packet(packet)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_market_data_packet_with_action_lifecycle(
        &mut self,
        packet: MarketDataPacket,
        lifecycle_timestamps: ActionLifecycleTimestamps,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let previous = self.current_action_lifecycle_timestamps;
        self.current_action_lifecycle_timestamps = lifecycle_timestamps;
        self.latest_market_data_source_ts_seen = lifecycle_timestamps
            .source_event_ts
            .or(self.latest_market_data_source_ts_seen);
        self.latest_market_data_receive_ts_seen = lifecycle_timestamps
            .packet_receive_ts
            .or(self.latest_market_data_receive_ts_seen);
        let result = self.on_market_data_packet(packet);
        self.current_action_lifecycle_timestamps = previous;
        result
    }

    pub fn on_market_data_packet_with_start_time(
        &mut self,
        packet: MarketDataPacket,
        start_ns: Timestamp,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self
            .engine
            .on_market_data_packet_with_start_time(packet, start_ns)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_shared_market_data_cycle(
        &mut self,
        timestamp: Timestamp,
        start_ns: Timestamp,
        signal_notifications: &[SignalNotification],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: &MarketDataEngine,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_shared_market_data_cycle(
            timestamp,
            start_ns,
            signal_notifications,
            fair_values,
            books,
            shared_market_data,
        )?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_time_clock(
        &mut self,
        timestamp: Timestamp,
        intervals_ns: &[Timestamp],
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_time_clock(timestamp, intervals_ns)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    /// A cycle for a deadline that came due with nothing else to run one;
    /// see `StrategyEngine::on_deadline`.
    pub fn on_deadline(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_deadline(timestamp, trigger_type)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_shared_deadline_cycle(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
        signal_notifications: &[SignalNotification],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: &MarketDataEngine,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_shared_deadline_cycle(
            timestamp,
            trigger_type,
            signal_notifications,
            fair_values,
            books,
            shared_market_data,
        )?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_manual_control(
        &mut self,
        timestamp: Timestamp,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_manual_control(timestamp)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_time_clock_with_start_time(
        &mut self,
        timestamp: Timestamp,
        intervals_ns: &[Timestamp],
        start_ns: Timestamp,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self
            .engine
            .on_time_clock_with_start_time(timestamp, intervals_ns, start_ns)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_shared_time_clock_cycle(
        &mut self,
        timestamp: Timestamp,
        start_ns: Timestamp,
        signal_notifications: &[SignalNotification],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: &MarketDataEngine,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_shared_time_clock_cycle(
            timestamp,
            start_ns,
            signal_notifications,
            fair_values,
            books,
            shared_market_data,
        )?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_shared_signal_tail(
        &mut self,
        timestamp: Timestamp,
        start_ns: Timestamp,
        cycle: &mut StrategyEngineCycle,
        signal_notifications: &[SignalNotification],
        trigger_type: ActionTriggerType,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: &MarketDataEngine,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let prior_order_request_count = cycle.order_requests.len();
        let prior_action_record_count = cycle.action_records.len();
        self.engine.on_shared_signal_tail(
            timestamp,
            start_ns,
            cycle,
            signal_notifications,
            trigger_type,
            fair_values,
            books,
            shared_market_data,
        )?;
        self.send_requests_and_write_action_records(
            &cycle.order_requests[prior_order_request_count..],
            &cycle.action_records[prior_action_record_count..],
        )?;
        Ok(())
    }

    pub fn request_shutdown_cancels(
        &mut self,
        timestamp: Timestamp,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.request_shutdown_cancels(timestamp)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn cancel_all_for_invalid_feed(
        &mut self,
        timestamp: Timestamp,
        trigger: ActionTriggerType,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self
            .engine
            .cancel_all_for_invalid_feed(timestamp, trigger)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_order_event(
        &mut self,
        event: OrderEvent,
    ) -> Result<StrategyEngineOrderEventCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_order_event(event)?;
        self.handle_order_event_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_order_event_with_context(
        &mut self,
        event: OrderEvent,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<StrategyEngineOrderEventCycle, StrategyRunnerError<S::Error>> {
        let cycle = self
            .engine
            .on_order_event_with_context(event, fair_values, books)?;
        self.handle_order_event_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    fn on_timed_order_event(
        &mut self,
        timed_event: TimedOrderEvent,
    ) -> Result<StrategyEngineOrderEventCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_order_event(timed_event.event)?;
        let timing = self.complete_response_timing(timed_event.timing);
        self.handle_order_event_cycle_outputs_with_timing(&cycle, timing)?;
        Ok(cycle)
    }

    fn on_timed_order_event_with_context(
        &mut self,
        timed_event: TimedOrderEvent,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<StrategyEngineOrderEventCycle, StrategyRunnerError<S::Error>> {
        let cycle =
            self.engine
                .on_order_event_with_context(timed_event.event, fair_values, books)?;
        let timing = self.complete_response_timing(timed_event.timing);
        self.handle_order_event_cycle_outputs_with_timing(&cycle, timing)?;
        Ok(cycle)
    }

    pub fn poll_venue(
        &mut self,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
        // Before the health check: a venue that has failed can still have
        // timed requests whose records are waiting.
        self.write_ready_deferred_action_records()?;
        self.venue.check_health()?;
        let mut cycles = Vec::new();
        let timed_events = self.venue.poll_with_timing();
        // With no events there is nothing to write records ahead of and nothing
        // sent, so the read above covers this poll.
        if !timed_events.is_empty() {
            // A timing that arrived since that read can be for one of these
            // events, and its action record goes before the event's response.
            self.write_ready_deferred_action_records()?;
            for timed_event in timed_events {
                cycles.push(self.on_timed_order_event(timed_event)?);
            }
            self.write_ready_deferred_action_records()?;
        }
        self.venue.check_health()?;
        Ok(cycles)
    }

    pub fn poll_venue_with_context(
        &mut self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
        // Before the health check: a venue that has failed can still have
        // timed requests whose records are waiting.
        self.write_ready_deferred_action_records()?;
        self.venue.check_health()?;
        let mut cycles = Vec::new();
        let timed_events = self.venue.poll_with_timing();
        // With no events there is nothing to write records ahead of and nothing
        // sent, so the read above covers this poll.
        if !timed_events.is_empty() {
            // A timing that arrived since that read can be for one of these
            // events, and its action record goes before the event's response.
            self.write_ready_deferred_action_records()?;
            for timed_event in timed_events {
                cycles.push(self.on_timed_order_event_with_context(
                    timed_event,
                    fair_values,
                    books,
                )?);
            }
            self.write_ready_deferred_action_records()?;
        }
        self.venue.check_health()?;
        Ok(cycles)
    }

    fn handle_market_data_cycle_outputs(
        &mut self,
        cycle: &StrategyEngineCycle,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        self.send_requests_and_write_action_records(&cycle.order_requests, &cycle.action_records)?;
        Ok(())
    }

    fn handle_order_event_cycle_outputs(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let timing = self.complete_response_timing(ResponseLifecycleTimestamps::default());
        self.handle_order_event_cycle_outputs_with_timing(cycle, timing)
    }

    fn handle_order_event_cycle_outputs_with_timing(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
        response_timing: ResponseLifecycleTimestamps,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let timed_fill_record = cycle.fill_record.as_ref().map(|record| {
            let mut record = record.clone();
            record.response_lifecycle_timestamps = response_timing;
            record
        });
        if let Some(fill_record) = &timed_fill_record {
            self.post_trade_sink
                .write_fill(fill_record.clone())
                .map_err(StrategyRunnerError::PostTrade)?;
        }
        if let Some(event) = cycle.response_order_event.as_ref() {
            self.post_trade_sink
                .write_order_response_with_timing(
                    event,
                    timed_fill_record.as_ref(),
                    self.engine.prod_strategy_id,
                    cycle.response_bbo,
                    response_timing,
                )
                .map_err(StrategyRunnerError::PostTrade)?;
        }
        self.send_requests_and_write_action_records(&cycle.order_requests, &cycle.action_records)?;
        Ok(())
    }

    fn send_requests_and_write_action_records(
        &mut self,
        requests: &[OrderRequest],
        records: &[ActionRecord],
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let mut records = records.to_vec();
        if self.wall_clock_lifecycle_timestamps
            || self.current_action_lifecycle_timestamps != ActionLifecycleTimestamps::default()
        {
            let decision_ts = wall_timestamp_ns();
            for record in &mut records {
                record.lifecycle_timestamps = self.current_action_lifecycle_timestamps;
                record.lifecycle_timestamps.decision_ts = Some(decision_ts);
            }
        }
        let defer_action_records = self.venue.defers_action_records_until_timing();
        for request in requests {
            if let Some(record) = records.iter_mut().find(|record| {
                record.internal_order_id.as_ref() == Some(request.internal_order_id())
            }) {
                if self.wall_clock_lifecycle_timestamps {
                    record.lifecycle_timestamps.action_enqueue_ts = Some(wall_timestamp_ns());
                }
                if defer_action_records {
                    if let Some(internal_order_id) = record.internal_order_id.clone() {
                        self.pending_action_records
                            .insert(internal_order_id, record.clone());
                    }
                }
            }
        }
        if let Err(error) = self.venue.send_batch(requests) {
            for request in requests {
                if !error
                    .sent_internal_order_ids
                    .contains(request.internal_order_id())
                {
                    self.pending_action_records
                        .remove(request.internal_order_id());
                }
            }
            return Err(error.error.into());
        }
        if defer_action_records {
            self.write_ready_deferred_action_records()?;
        } else {
            self.write_action_records(&records)?;
        }
        Ok(())
    }

    fn write_ready_deferred_action_records(&mut self) -> Result<(), StrategyRunnerError<S::Error>> {
        let mut ready_records = Vec::new();
        for timed_action in self.venue.poll_action_lifecycle_timestamps() {
            let Some(mut record) = self
                .pending_action_records
                .remove(&timed_action.internal_order_id)
            else {
                continue;
            };
            merge_action_lifecycle_timestamps(
                &mut record.lifecycle_timestamps,
                timed_action.timing,
            );
            ready_records.push(record);
        }
        self.write_action_records(&ready_records)
    }

    fn complete_response_timing(
        &self,
        mut timing: ResponseLifecycleTimestamps,
    ) -> ResponseLifecycleTimestamps {
        if self.wall_clock_lifecycle_timestamps {
            timing.response_apply_ts = Some(wall_timestamp_ns());
        }
        timing.latest_market_data_source_ts_seen = self.latest_market_data_source_ts_seen;
        timing.latest_market_data_receive_ts_seen = self.latest_market_data_receive_ts_seen;
        timing
    }

    fn write_action_records(
        &mut self,
        records: &[ActionRecord],
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        for record in records {
            self.post_trade_sink
                .write_action(record.clone())
                .map_err(StrategyRunnerError::PostTrade)?;
        }
        Ok(())
    }
}

fn merge_action_lifecycle_timestamps(
    target: &mut ActionLifecycleTimestamps,
    source: ActionLifecycleTimestamps,
) {
    if source.source_event_ts.is_some() {
        target.source_event_ts = source.source_event_ts;
    }
    if source.feed_receive_ts.is_some() {
        target.feed_receive_ts = source.feed_receive_ts;
    }
    if source.packet_publish_ts.is_some() {
        target.packet_publish_ts = source.packet_publish_ts;
    }
    if source.packet_receive_ts.is_some() {
        target.packet_receive_ts = source.packet_receive_ts;
    }
    if source.decision_ts.is_some() {
        target.decision_ts = source.decision_ts;
    }
    if source.action_enqueue_ts.is_some() {
        target.action_enqueue_ts = source.action_enqueue_ts;
    }
    if source.rpc_submit_start_ts.is_some() {
        target.rpc_submit_start_ts = source.rpc_submit_start_ts;
    }
    if source.rpc_submit_done_ts.is_some() {
        target.rpc_submit_done_ts = source.rpc_submit_done_ts;
    }
    if source.receipt_poll_start_ts.is_some() {
        target.receipt_poll_start_ts = source.receipt_poll_start_ts;
    }
}

#[cfg(test)]
#[path = "runner_batch_tests.rs"]
mod batch_tests;
