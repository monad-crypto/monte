//! Order entry off the strategy thread, shared by every venue whose I/O blocks
//! (Crystal's RPC) or runs async (HelloTrade's websocket).
//!
//! The venue's own client runs on a worker thread. [`WorkerVenue`] is the
//! strategy's side: it only enqueues requests and drains events, so the
//! strategy never waits on the network. The worker reports order events as
//! they arrive, when each request went out, and, at most once, a fatal error
//! that latches the venue unhealthy. Every report wakes the live loop
//! (`live_wake`), so it is taken without waiting for market data, and each
//! event carries when the worker had it as its `receipt_observed_ts`.

use crate::evm::gas_spent::GasSpent;
use algo_mm_core::{
    ActionLifecycleTimestamps, InternalOrderId, ResponseLifecycleTimestamps, Timestamp,
};
use algo_mm_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest, TimedActionLifecycle, TimedOrderEvent, live_wake,
};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{SystemTime, UNIX_EPOCH};

/// Requests queued ahead of the worker; a full queue is an error, never a block.
pub(crate) const COMMAND_CAPACITY: usize = 1024;

/// A request for the worker. Dropping the [`WorkerVenue`] closes the queue,
/// which tells the worker to stop.
pub(crate) enum WorkerCommand {
    Submit(SubmitOrderRequest),
    Replace(ReplaceOrderRequest),
    Cancel(CancelOrderRequest),
}

impl WorkerCommand {
    /// The order the strategy's action record for this request is keyed by:
    /// for a replace, the new order.
    pub(crate) fn internal_order_id(&self) -> &InternalOrderId {
        match self {
            Self::Submit(request) => &request.internal_order_id,
            Self::Replace(request) => &request.submit.internal_order_id,
            Self::Cancel(request) => &request.internal_order_id,
        }
    }

    /// The events the order manager expects when the venue refuses this
    /// request before sending it. A refused replace leaves the parent resting
    /// and rejects the new order.
    pub(crate) fn rejected(&self, timestamp: Timestamp, reason: RejectReason) -> Vec<OrderEvent> {
        match self {
            Self::Submit(request) => vec![OrderEvent::Rejected {
                timestamp,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            }],
            Self::Replace(request) => request
                .replacement()
                .rejected(timestamp, reason, None)
                .into(),
            Self::Cancel(request) => vec![OrderEvent::CancelRejected {
                timestamp,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            }],
        }
    }
}

pub(crate) enum QueueError {
    Full,
    Disconnected,
}

/// The worker's inbound queue, as the strategy thread fills it: a std channel
/// for a blocking worker, a tokio channel for an async one.
pub(crate) trait CommandQueue: Send {
    fn try_push(&self, command: WorkerCommand) -> Result<(), QueueError>;
}

impl CommandQueue for SyncSender<WorkerCommand> {
    fn try_push(&self, command: WorkerCommand) -> Result<(), QueueError> {
        self.try_send(command).map_err(|error| match error {
            TrySendError::Full(_) => QueueError::Full,
            TrySendError::Disconnected(_) => QueueError::Disconnected,
        })
    }
}

impl CommandQueue for tokio::sync::mpsc::Sender<WorkerCommand> {
    fn try_push(&self, command: WorkerCommand) -> Result<(), QueueError> {
        use tokio::sync::mpsc::error::TrySendError;
        self.try_send(command).map_err(|error| match error {
            TrySendError::Full(_) => QueueError::Full,
            TrySendError::Closed(_) => QueueError::Disconnected,
        })
    }
}

/// What a worker reports back to the strategy thread.
pub(crate) struct WorkerOutput {
    events: Sender<TimedOrderEvent>,
    timings: Sender<TimedActionLifecycle>,
    fatal: Sender<ExecutionError>,
    stopped: bool,
}

impl WorkerOutput {
    /// Report `event`, stamped with now as the moment the venue's answer was
    /// seen: a sync send's return, a log poll's find, an API reply.
    pub(crate) fn emit(&self, event: OrderEvent) {
        self.send_event(event, now_timestamp_ns());
        live_wake::wake();
    }

    /// Report `events`, all seen now, with one wake.
    pub(crate) fn emit_all(&self, events: impl IntoIterator<Item = OrderEvent>) {
        let observed = now_timestamp_ns();
        for event in events {
            self.send_event(event, observed);
        }
        live_wake::wake();
    }

    fn send_event(&self, event: OrderEvent, observed: Timestamp) {
        let timing = ResponseLifecycleTimestamps {
            receipt_observed_ts: Some(observed),
            ..ResponseLifecycleTimestamps::default()
        };
        let _ = self.events.send(TimedOrderEvent { event, timing });
    }

    /// Report when the request for `internal_order_id` went out. A venue that
    /// defers action records must time every request, including one answered
    /// without a send (with default timing), or its record is never written.
    pub(crate) fn time(
        &self,
        internal_order_id: InternalOrderId,
        timing: ActionLifecycleTimestamps,
    ) {
        let _ = self
            .timings
            .send(TimedActionLifecycle::new(internal_order_id, timing));
        // A deferred action record is written when its timing is taken.
        live_wake::wake();
    }

    /// Report `fatal` and stop acting on requests. Only the first is reported.
    pub(crate) fn stop(&mut self, fatal: ExecutionError) {
        if !self.stopped {
            self.stopped = true;
            let _ = self.fatal.send(fatal);
            live_wake::wake();
        }
    }

    /// Set once a fatal is reported; the worker then only drains commands.
    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped
    }
}

/// A venue whose client runs on its own thread. See the module docs.
pub struct WorkerVenue {
    name: &'static str,
    /// `None` only while dropping, so the worker sees the queue close.
    commands: Option<Box<dyn CommandQueue>>,
    events: Receiver<TimedOrderEvent>,
    timings: Receiver<TimedActionLifecycle>,
    /// Whether the strategy holds each action record until its request is
    /// timed. Only a worker that times every request may set it.
    defers_action_records: bool,
    fatal: Receiver<ExecutionError>,
    health: Option<ExecutionError>,
    /// What the worker's sends have spent on gas; zero on a venue without gas.
    gas_spent: GasSpent,
    worker: Option<JoinHandle<()>>,
}

impl WorkerVenue {
    /// Start `run` on a thread named `thread_name`. `commands` is the sending
    /// half of the queue `run` reads from; `name` labels errors and logs.
    pub(crate) fn spawn(
        name: &'static str,
        thread_name: &str,
        commands: impl CommandQueue + 'static,
        run: impl FnOnce(WorkerOutput) + Send + 'static,
    ) -> Result<Self, ExecutionError> {
        let (event_tx, events) = mpsc::channel();
        let (timing_tx, timings) = mpsc::channel();
        let (fatal_tx, fatal) = mpsc::channel();
        let output = WorkerOutput {
            events: event_tx,
            timings: timing_tx,
            fatal: fatal_tx,
            stopped: false,
        };
        let worker = thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || run(output))
            .map_err(|_| ExecutionError::new(format!("cannot start the {name} venue thread")))?;
        Ok(Self {
            name,
            commands: Some(Box::new(commands)),
            events,
            timings,
            defers_action_records: false,
            fatal,
            health: None,
            gas_spent: GasSpent::default(),
            worker: Some(worker),
        })
    }

    /// Hold each action record until the worker times its request, so the
    /// record carries the send times. The worker must then time every request.
    pub(crate) fn deferring_action_records(mut self) -> Self {
        self.defers_action_records = true;
        self
    }

    /// Report `gas_spent`, which the worker's sends add to.
    pub(crate) fn with_gas_spent(mut self, gas_spent: GasSpent) -> Self {
        self.gas_spent = gas_spent;
        self
    }

    /// What the worker's sends have spent on gas so far.
    pub fn gas_spent(&self) -> &GasSpent {
        &self.gas_spent
    }

    /// The venue's name, e.g. `Crystal`.
    pub fn name(&self) -> &'static str {
        self.name
    }

    fn enqueue(&mut self, command: WorkerCommand) -> Result<(), ExecutionError> {
        self.check_health()?;
        let Some(commands) = &self.commands else {
            return Err(self.error("venue thread has stopped"));
        };
        commands.try_push(command).map_err(|error| match error {
            QueueError::Full => self.error("request queue is full"),
            QueueError::Disconnected => self.error("venue thread has stopped"),
        })
    }

    fn error(&self, message: &str) -> ExecutionError {
        ExecutionError::new(format!("{} {message}", self.name))
    }
}

impl ExecutionVenue for WorkerVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.enqueue(WorkerCommand::Submit(request))
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.enqueue(WorkerCommand::Replace(request))
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.enqueue(WorkerCommand::Cancel(request))
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.events.try_iter().map(|timed| timed.event).collect()
    }

    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        self.events.try_iter().collect()
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.defers_action_records
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.timings.try_iter().collect()
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        if self.health.is_none() {
            self.health = self.fatal.try_recv().ok();
        }
        self.health.clone().map_or(Ok(()), Err)
    }
}

impl Drop for WorkerVenue {
    fn drop(&mut self) {
        self.commands = None;
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub(crate) fn now_timestamp_ns() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_core::{ActorId, InstrumentId, OrderType, Side, TimeInForce};

    fn submit(internal_order_id: &str) -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: InternalOrderId::from(internal_order_id),
            actor_id: ActorId::from("test"),
            instrument: InstrumentId::from("TEST.TEST"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 1.0,
            quantity: 1.0,
            post_only: true,
        }
    }

    /// The worker times each request it handles; the strategy side reports
    /// those timings and, when asked to, holds action records for them.
    #[test]
    fn timings_from_the_worker_reach_the_strategy() {
        let (commands, command_rx) = mpsc::sync_channel(COMMAND_CAPACITY);
        let venue = WorkerVenue::spawn("Test", "test-venue", commands, move |output| {
            while let Ok(command) = command_rx.recv() {
                let timing = ActionLifecycleTimestamps {
                    rpc_submit_start_ts: Some(7),
                    ..ActionLifecycleTimestamps::default()
                };
                output.time(command.internal_order_id().clone(), timing);
            }
        })
        .unwrap();
        assert!(!venue.defers_action_records_until_timing());
        let mut venue = venue.deferring_action_records();
        assert!(venue.defers_action_records_until_timing());

        venue.submit(submit("a")).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let timings = loop {
            let timings = venue.poll_action_lifecycle_timestamps();
            if !timings.is_empty() {
                break timings;
            }
            assert!(std::time::Instant::now() < deadline, "no timing");
            thread::sleep(std::time::Duration::from_millis(2));
        };

        assert_eq!(timings.len(), 1);
        assert_eq!(timings[0].internal_order_id.as_str(), "a");
        assert_eq!(timings[0].timing.rpc_submit_start_ts, Some(7));
    }

    /// Each event carries when the worker had it, through the timed poll the
    /// strategy uses.
    #[test]
    fn events_carry_when_the_worker_saw_them() {
        let (commands, command_rx) = mpsc::sync_channel::<WorkerCommand>(COMMAND_CAPACITY);
        let mut venue = WorkerVenue::spawn("Test", "test-venue", commands, move |output| {
            while let Ok(command) = command_rx.recv() {
                output.emit(OrderEvent::Rejected {
                    timestamp: 1,
                    internal_order_id: command.internal_order_id().clone(),
                    reason: RejectReason::NotSent("test".to_owned()),
                    transaction_hash: None,
                });
            }
        })
        .unwrap();
        let before = now_timestamp_ns();
        venue.submit(submit("a")).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let events = loop {
            let events = venue.poll_with_timing();
            if !events.is_empty() {
                break events;
            }
            assert!(std::time::Instant::now() < deadline, "no event");
            thread::sleep(std::time::Duration::from_millis(2));
        };
        let observed = events[0].timing.receipt_observed_ts.expect("observed");
        assert!(observed >= before && observed <= now_timestamp_ns());
    }
}
