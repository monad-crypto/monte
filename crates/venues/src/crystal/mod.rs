//! Crystal order entry through the singleton router. No calls target the market
//! implementation directly.
mod abi;
mod events;
mod live;
mod rpc;
mod venue;

pub use abi::{CrystalCall, CrystalMarketParams};
pub use events::{CrystalEvent, CrystalLog};
pub use live::{CrystalLiveSettings, CrystalLiveVenue, spawn_crystal_live_venue};
pub use rpc::{CrystalRpcConfig, CrystalRpcTransport};
pub use venue::CrystalExecutionVenue;

use algo_mm_core::{ActionLifecycleTimestamps, Timestamp};
use algo_mm_execution::ExecutionError;
use std::sync::Arc;

pub const MONAD_CHAIN_ID: u64 = 143;
pub const DEFAULT_ROUTER: &str = "0x508254c838B2e936B0631440c5C6E3AB3a4a98BD";
pub const MON_USDC_MARKET: &str = "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc";
type Result<T> = std::result::Result<T, ExecutionError>;
fn error(message: impl Into<String>) -> ExecutionError {
    ExecutionError::new(message)
}

#[derive(Clone, Debug)]
pub struct CrystalReceipt {
    pub transaction_hash: String,
    pub timestamp: Timestamp,
    pub success: bool,
    pub logs: Vec<CrystalLog>,
}

/// Called from a send's own thread when the send returns.
pub type SendWaker = Arc<dyn Fn() + Send + Sync>;

/// Transports must return executed transactions once, in chain order, including
/// transactions from other users that fill this account's resting orders.
/// A send error must mean no transaction was submitted. An uncertain send must
/// return its locally computed hash and retain the nonce until reconciled.
pub trait CrystalTransport {
    /// Sign and send a router call with `gas_limit`, returning its hash.
    fn send(&mut self, data: Vec<u8>, gas_limit: u64) -> Result<String>;
    fn poll(&mut self) -> Result<Vec<CrystalReceipt>>;
    /// A condition that must stop the venue, such as another sender on this
    /// account, rather than count as a retryable poll failure.
    fn fault(&self) -> Option<ExecutionError> {
        None
    }
    /// When each send's call started and returned, by transaction hash, since
    /// the last call.
    fn send_timings(&mut self) -> Vec<(String, ActionLifecycleTimestamps)> {
        Vec::new()
    }
    /// Call `waker` whenever a send returns, so the owner polls for its
    /// receipt instead of waiting out its poll interval.
    fn on_send_done(&mut self, _waker: SendWaker) {}
    /// The last poll left something it could load right away.
    fn behind(&self) -> bool {
        false
    }
}

impl CrystalExecutionVenue<CrystalRpcTransport> {
    /// Build a venue whose event owner and router are tied to the RPC signer.
    /// This performs read-only startup checks; it does not submit transactions.
    pub fn from_rpc(
        config: CrystalRpcConfig,
        params: CrystalMarketParams,
        deposited_balances: bool,
    ) -> Result<Self> {
        let router = config.router_address.clone();
        let transport = CrystalRpcTransport::new(config, &params)?;
        let owner = transport.address();
        Self::new(transport, params, router, owner, deposited_balances)
    }
}

#[cfg(test)]
mod tests;
