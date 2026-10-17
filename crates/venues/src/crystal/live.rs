//! Crystal order entry off the strategy thread.
//!
//! [`CrystalExecutionVenue`] makes blocking RPC calls: three per order sent and
//! several per poll. [`CrystalLiveVenue`] owns it on a worker thread, so the
//! strategy only enqueues requests and drains events, as it does with Kuru's
//! async client.
//!
//! A request the venue refuses before broadcasting (off tick, below minimum
//! size, order not live, preflight revert) comes back as a rejection event, not
//! an error: the transport guarantees a send error means nothing was submitted,
//! so the order manager can safely treat it as rejected. Only an unhealthy venue
//! is fatal, and so is a run of consecutive poll failures.

use super::{CrystalExecutionVenue, CrystalTransport, Result, error};
use algo_mm_core::{ClientOrderId, Timestamp};
use algo_mm_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, ModifyOrderRequest, OrderEvent,
    SubmitOrderRequest,
};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Requests queued ahead of the worker; a full queue is an error, never a block.
const COMMAND_CAPACITY: usize = 1024;

#[derive(Clone, Copy, Debug)]
pub struct CrystalLiveSettings {
    /// How often the worker polls for confirmed receipts and fills.
    pub poll_interval: Duration,
    /// Consecutive failed polls tolerated before the venue reports fatal. The
    /// transport rereads the same blocks after a failure, so nothing is lost
    /// while it retries; the bound keeps a dead RPC from going unnoticed.
    pub max_consecutive_poll_failures: u32,
}

impl Default for CrystalLiveSettings {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(250),
            max_consecutive_poll_failures: 20,
        }
    }
}

enum Command {
    Submit(SubmitOrderRequest),
    Modify(ModifyOrderRequest),
    Cancel(CancelOrderRequest),
    Shutdown,
}

/// A Crystal venue whose RPC runs on its own thread. See the module docs.
pub struct CrystalLiveVenue {
    commands: SyncSender<Command>,
    events: Receiver<OrderEvent>,
    fatal: Receiver<ExecutionError>,
    health: Option<ExecutionError>,
    worker: Option<JoinHandle<()>>,
}

impl CrystalLiveVenue {
    pub fn spawn<T>(venue: CrystalExecutionVenue<T>, settings: CrystalLiveSettings) -> Result<Self>
    where
        T: CrystalTransport + Send + 'static,
    {
        let (commands, command_rx) = mpsc::sync_channel(COMMAND_CAPACITY);
        let (event_tx, events) = mpsc::channel();
        let (fatal_tx, fatal) = mpsc::channel();
        let worker = thread::Builder::new()
            .name("crystal-venue".to_owned())
            .spawn(move || {
                Worker {
                    venue,
                    settings,
                    events: event_tx,
                    fatal: fatal_tx,
                    poll_failures: 0,
                    stopped: false,
                }
                .run(command_rx)
            })
            .map_err(|_| error("cannot start the Crystal venue thread"))?;
        Ok(Self {
            commands,
            events,
            fatal,
            health: None,
            worker: Some(worker),
        })
    }

    fn enqueue(&mut self, command: Command) -> Result<()> {
        self.check_health()?;
        match self.commands.try_send(command) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(error("Crystal request queue is full")),
            Err(TrySendError::Disconnected(_)) => Err(error("Crystal venue thread has stopped")),
        }
    }
}

impl ExecutionVenue for CrystalLiveVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<()> {
        self.enqueue(Command::Submit(request))
    }

    fn modify(&mut self, request: ModifyOrderRequest) -> Result<()> {
        self.enqueue(Command::Modify(request))
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<()> {
        self.enqueue(Command::Cancel(request))
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.events.try_iter().collect()
    }

    fn check_health(&mut self) -> Result<()> {
        if self.health.is_none() {
            self.health = self.fatal.try_recv().ok();
        }
        self.health.clone().map_or(Ok(()), Err)
    }
}

impl Drop for CrystalLiveVenue {
    fn drop(&mut self) {
        let _ = self.commands.send(Command::Shutdown);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

struct Worker<T> {
    venue: CrystalExecutionVenue<T>,
    settings: CrystalLiveSettings,
    events: mpsc::Sender<OrderEvent>,
    fatal: mpsc::Sender<ExecutionError>,
    poll_failures: u32,
    /// Set once a fatal is reported; the worker then only drains commands.
    stopped: bool,
}

impl<T: CrystalTransport> Worker<T> {
    fn run(mut self, commands: Receiver<Command>) {
        let mut next_poll = Instant::now();
        loop {
            let wait = next_poll.saturating_duration_since(Instant::now());
            match commands.recv_timeout(wait) {
                Ok(Command::Shutdown) | Err(RecvTimeoutError::Disconnected) => return,
                Ok(command) => self.handle(command),
                Err(RecvTimeoutError::Timeout) => {}
            }
            if Instant::now() >= next_poll {
                self.poll();
                next_poll = Instant::now() + self.settings.poll_interval;
            }
        }
    }

    fn handle(&mut self, command: Command) {
        if self.stopped {
            return;
        }
        let (action, client_order_id, result) = match command {
            Command::Submit(request) => {
                let id = request.client_order_id.clone();
                (Action::Submit, id, self.venue.submit(request))
            }
            Command::Modify(request) => {
                let id = request.client_order_id.clone();
                (Action::Modify, id, self.venue.modify(request))
            }
            Command::Cancel(request) => {
                let id = request.client_order_id.clone();
                (Action::Cancel, id, self.venue.cancel(request))
            }
            Command::Shutdown => return,
        };
        let Err(reason) = result else {
            return;
        };
        if let Err(fatal) = self.venue.check_health() {
            self.stop(fatal);
            return;
        }
        let _ = self.events.send(action.rejected(
            now_timestamp_ns(),
            client_order_id,
            reason.message().to_owned(),
        ));
    }

    fn poll(&mut self) {
        if self.stopped {
            return;
        }
        match self.venue.try_poll() {
            Ok(events) => {
                self.poll_failures = 0;
                for event in events {
                    let _ = self.events.send(event);
                }
            }
            Err(failure) => {
                self.poll_failures += 1;
                eprintln!(
                    "crystal-live poll failed ({} in a row): {failure}",
                    self.poll_failures
                );
                if self.poll_failures >= self.settings.max_consecutive_poll_failures {
                    self.stop(error(format!(
                        "Crystal polling failed {} times in a row: {failure}",
                        self.poll_failures
                    )));
                    return;
                }
            }
        }
        if let Err(fatal) = self.venue.check_health() {
            self.stop(fatal);
        }
    }

    fn stop(&mut self, fatal: ExecutionError) {
        self.stopped = true;
        let _ = self.fatal.send(fatal);
    }
}

#[derive(Clone, Copy)]
enum Action {
    Submit,
    Modify,
    Cancel,
}

impl Action {
    /// The rejection the order manager expects for this action.
    fn rejected(
        self,
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        reason: String,
    ) -> OrderEvent {
        match self {
            Self::Submit => OrderEvent::Rejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash: None,
            },
            Self::Modify => OrderEvent::ModifyRejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash: None,
            },
            Self::Cancel => OrderEvent::CancelRejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash: None,
            },
        }
    }
}

fn now_timestamp_ns() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
mod tests;
