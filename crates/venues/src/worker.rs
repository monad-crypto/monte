//! Order entry off the strategy thread, shared by every venue whose I/O blocks
//! (Crystal's RPC) or runs async (HelloTrade's websocket).
//!
//! The venue's own client runs on a worker thread. [`WorkerVenue`] is the
//! strategy's side: it only enqueues requests and drains events, so the
//! strategy never waits on the network. The worker reports order events as
//! they arrive and, at most once, a fatal error that latches the venue
//! unhealthy.

use algo_mm_core::Timestamp;
use algo_mm_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, OrderEvent, ReplaceOrderRequest,
    SubmitOrderRequest,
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
    /// The events the order manager expects when the venue refuses this
    /// request before sending it. A refused replace leaves the parent resting
    /// and rejects the new order.
    pub(crate) fn rejected(&self, timestamp: Timestamp, reason: String) -> Vec<OrderEvent> {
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
    events: Sender<OrderEvent>,
    fatal: Sender<ExecutionError>,
    stopped: bool,
}

impl WorkerOutput {
    pub(crate) fn emit(&self, event: OrderEvent) {
        let _ = self.events.send(event);
    }

    pub(crate) fn emit_all(&self, events: impl IntoIterator<Item = OrderEvent>) {
        for event in events {
            self.emit(event);
        }
    }

    /// Report `fatal` and stop acting on requests. Only the first is reported.
    pub(crate) fn stop(&mut self, fatal: ExecutionError) {
        if !self.stopped {
            self.stopped = true;
            let _ = self.fatal.send(fatal);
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
    events: Receiver<OrderEvent>,
    fatal: Receiver<ExecutionError>,
    health: Option<ExecutionError>,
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
        let (fatal_tx, fatal) = mpsc::channel();
        let output = WorkerOutput {
            events: event_tx,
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
            fatal,
            health: None,
            worker: Some(worker),
        })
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
        self.events.try_iter().collect()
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
