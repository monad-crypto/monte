//! Perpl order entry off the strategy thread, on the shared on-chain worker
//! (see [`crate::evm::live`]).

use super::{ChainTransport, PerplExecutionVenue};
use crate::evm::gas_spent::GasSpent;
use crate::evm::live::{PolledVenue, spawn_live_venue};
use crate::evm::transport::SendWaker;
use crate::worker::WorkerVenue;
use algo_mm_core::InternalOrderId;
use algo_mm_execution::{ExecutionError, OrderEvent, TimedActionLifecycle};

pub use crate::evm::live::LiveSettings as PerplLiveSettings;

/// A Perpl venue whose RPC runs on its own thread.
pub type PerplLiveVenue = WorkerVenue;

/// Start `venue` on a worker thread.
pub fn spawn_perpl_live_venue<T>(
    venue: PerplExecutionVenue<T>,
    settings: PerplLiveSettings,
) -> Result<PerplLiveVenue, ExecutionError>
where
    T: ChainTransport + Send + 'static,
{
    spawn_live_venue("Perpl", "perpl-oe", venue, settings)
}

impl<T: ChainTransport> PolledVenue for PerplExecutionVenue<T> {
    fn try_poll(&mut self) -> Result<Vec<OrderEvent>, ExecutionError> {
        PerplExecutionVenue::try_poll(self)
    }

    fn take_action_timings(&mut self) -> Vec<TimedActionLifecycle> {
        PerplExecutionVenue::take_action_timings(self)
    }

    fn has_left_book(&self, id: &InternalOrderId) -> bool {
        PerplExecutionVenue::has_left_book(self, id)
    }

    fn behind(&self) -> bool {
        self.transport().behind()
    }

    fn on_send_done(&mut self, waker: SendWaker) {
        self.transport_mut().on_send_done(waker);
    }

    fn read_off_thread(&mut self) -> Result<(), ExecutionError> {
        self.transport_mut().read_off_thread()
    }

    fn gas_spent(&self) -> GasSpent {
        self.transport().gas_spent()
    }
}
