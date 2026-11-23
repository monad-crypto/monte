//! On-chain order entry off the strategy thread, shared by Crystal and Perpl.
//!
//! An on-chain venue signs on the calling thread, sends each transaction on
//! its own thread, and makes several blocking RPC calls per poll. A live venue
//! owns it on a worker thread, so the strategy only enqueues requests and
//! drains events, as it does with Kuru's async client. Polling's reads run on
//! a thread of their own, so a request never waits behind a poll's round trips
//! to the node. The worker polls when a send returns or a read is answered, so
//! a receipt is applied as soon as polling reaches its block, and otherwise on
//! an interval for other users' fills. It times every
//! request, so the strategy's action records carry the send times.
//!
//! A request the venue refuses before sending (off tick, below minimum size,
//! order not live) comes back as a rejection event, not an error (for a
//! replace, a rejected new order and a parent left resting): the transport
//! guarantees a send error means nothing was submitted, so the order manager
//! can safely treat it as rejected. Only an unhealthy venue is fatal, and so is
//! a run of consecutive poll failures.

use super::gas_spent::GasSpent;
use super::transport::SendWaker;
use crate::worker::{
    COMMAND_CAPACITY, CommandQueue, QueueError, WorkerCommand, WorkerOutput, WorkerVenue,
    now_timestamp_ns,
};
use algo_mm_core::{ActionLifecycleTimestamps, InternalOrderId};
use algo_mm_execution::{ExecutionError, ExecutionVenue, OrderEvent, TimedActionLifecycle};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

/// How soon to poll again when the last poll left blocks it could load.
const CATCH_UP_INTERVAL: Duration = Duration::from_millis(25);

#[derive(Clone, Copy, Debug)]
pub struct LiveSettings {
    /// How often the worker polls for other users' fills of this account's
    /// orders, when no send has returned.
    pub poll_interval: Duration,
    /// Consecutive failed polls tolerated before the venue reports fatal. The
    /// transport rereads the same blocks after a failure, so nothing is lost
    /// while it retries; the bound keeps a dead RPC from going unnoticed.
    pub max_consecutive_poll_failures: u32,
}

impl Default for LiveSettings {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(250),
            max_consecutive_poll_failures: 20,
        }
    }
}

/// An on-chain venue the worker drives: requests go out through
/// [`ExecutionVenue`], and their outcomes and other users' fills come back
/// from polling the chain.
pub trait PolledVenue: ExecutionVenue {
    /// Poll without treating a transport failure as fatal. The transport
    /// leaves its block cursor in place when a poll fails, so the next poll
    /// rereads the same blocks.
    fn try_poll(&mut self) -> Result<Vec<OrderEvent>, ExecutionError>;
    /// When each sent action's call started and returned.
    fn take_action_timings(&mut self) -> Vec<TimedActionLifecycle>;
    /// The order was resting and has since left the book with nothing pending
    /// for it: a confirmed terminal state the strategy may not have seen yet.
    fn has_left_book(&self, id: &InternalOrderId) -> bool;
    /// The last poll left something it could load right away.
    fn behind(&self) -> bool;
    /// Call `waker` whenever a send returns.
    fn on_send_done(&mut self, waker: SendWaker);
    /// Make polling's RPC reads off the worker thread, waking it with each
    /// answer, so that requests never wait behind a poll.
    fn read_off_thread(&mut self) -> Result<(), ExecutionError>;
    /// What the venue's sends have spent on gas so far.
    fn gas_spent(&self) -> GasSpent;
}

/// Start `venue` on a worker thread named `thread_name`; `name` labels its
/// errors and logs, e.g. `Crystal`.
pub(crate) fn spawn_live_venue<V>(
    name: &'static str,
    thread_name: &str,
    mut venue: V,
    settings: LiveSettings,
) -> Result<WorkerVenue, ExecutionError>
where
    V: PolledVenue + Send + 'static,
{
    let (inputs, input_rx) = mpsc::sync_channel(COMMAND_CAPACITY);
    let inputs = Arc::new(inputs);
    // Weak, so dropping the venue still closes the queue and stops the worker.
    let waker: Weak<SyncSender<Input>> = Arc::downgrade(&inputs);
    let gas_spent = venue.gas_spent();
    venue.on_send_done(Arc::new(move || {
        if let Some(inputs) = waker.upgrade() {
            // A full queue already keeps the worker busy; its next poll
            // collects the send.
            let _ = inputs.try_send(Input::SendDone);
        }
    }));
    venue.read_off_thread()?;
    WorkerVenue::spawn(name, thread_name, Inbox(inputs), move |output| {
        Worker {
            name,
            venue,
            settings,
            output,
            poll_failures: 0,
        }
        .run(input_rx)
    })
    .map(|worker| worker.deferring_action_records().with_gas_spent(gas_spent))
}

enum Input {
    Command(Box<WorkerCommand>),
    /// A send returned; its receipt may be ready to apply.
    SendDone,
}

/// The strategy's end of the worker's queue.
struct Inbox(Arc<SyncSender<Input>>);

impl CommandQueue for Inbox {
    fn try_push(&self, command: WorkerCommand) -> Result<(), QueueError> {
        self.0
            .try_send(Input::Command(Box::new(command)))
            .map_err(|error| match error {
                TrySendError::Full(_) => QueueError::Full,
                TrySendError::Disconnected(_) => QueueError::Disconnected,
            })
    }
}

struct Worker<V> {
    name: &'static str,
    venue: V,
    settings: LiveSettings,
    output: WorkerOutput,
    poll_failures: u32,
}

impl<V: PolledVenue> Worker<V> {
    fn run(mut self, inputs: Receiver<Input>) {
        let mut next_poll = Instant::now();
        loop {
            let wait = next_poll.saturating_duration_since(Instant::now());
            match inputs.recv_timeout(wait) {
                Err(RecvTimeoutError::Disconnected) => return,
                Ok(Input::Command(command)) => self.handle(*command),
                Ok(Input::SendDone) => next_poll = Instant::now(),
                Err(RecvTimeoutError::Timeout) => {}
            }
            if Instant::now() >= next_poll {
                self.poll();
                let interval = if self.venue.behind() {
                    CATCH_UP_INTERVAL.min(self.settings.poll_interval)
                } else {
                    self.settings.poll_interval
                };
                next_poll = Instant::now() + interval;
            }
        }
    }

    fn report_timings(&mut self) {
        for timed in self.venue.take_action_timings() {
            self.output.time(timed.internal_order_id, timed.timing);
        }
    }

    /// Time a request answered without a send, so the strategy writes its
    /// action record.
    fn answered_locally(&self, command: &WorkerCommand) {
        self.output.time(
            command.internal_order_id().clone(),
            ActionLifecycleTimestamps::default(),
        );
    }

    fn handle(&mut self, command: WorkerCommand) {
        if self.output.is_stopped() {
            self.answered_locally(&command);
            return;
        }
        if let WorkerCommand::Replace(request) = &command {
            let replacement = request.replacement();
            // The parent's fill can be confirmed here before the strategy
            // sees it; that is not a problem with the new order.
            if self.venue.has_left_book(&replacement.parent) {
                self.output
                    .emit(replacement.parent_gone(now_timestamp_ns(), None));
                self.answered_locally(&command);
                return;
            }
        }
        let result = match &command {
            WorkerCommand::Submit(request) => self.venue.submit(request.clone()),
            WorkerCommand::Replace(request) => self.venue.replace(request.clone()),
            WorkerCommand::Cancel(request) => self.venue.cancel(request.clone()),
        };
        let Err(reason) = result else {
            return;
        };
        if let Err(fatal) = self.venue.check_health() {
            self.output.stop(fatal);
        } else {
            self.output
                .emit_all(command.rejected(now_timestamp_ns(), reason.reject_reason()));
        }
        // Nothing was sent either way.
        self.answered_locally(&command);
    }

    fn poll(&mut self) {
        if self.output.is_stopped() {
            // Sends in flight at the fatal still return; time them so their
            // action records are written.
            self.report_timings();
            return;
        }
        let polled = self.venue.try_poll();
        self.report_timings();
        match polled {
            Ok(events) => {
                self.poll_failures = 0;
                self.output.emit_all(events);
            }
            Err(failure) => {
                self.poll_failures += 1;
                eprintln!(
                    "{} poll failed ({} in a row): {failure}",
                    self.name.to_ascii_lowercase(),
                    self.poll_failures
                );
                if self.poll_failures >= self.settings.max_consecutive_poll_failures {
                    self.output.stop(ExecutionError::new(format!(
                        "{} polling failed {} times in a row: {failure}",
                        self.name, self.poll_failures
                    )));
                    return;
                }
            }
        }
        if let Err(fatal) = self.venue.check_health() {
            self.output.stop(fatal);
        }
    }
}
