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

use algo_mm_core::Timestamp;
use algo_mm_execution::ExecutionError;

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

/// Transports must return confirmed transactions once, in chain order, including
/// transactions from other users that fill this account's resting orders.
/// A send error must mean no transaction was submitted. An uncertain send must
/// return its locally computed hash and retain the nonce until reconciled.
pub trait CrystalTransport {
    fn send(&mut self, data: Vec<u8>) -> Result<String>;
    fn poll(&mut self) -> Result<Vec<CrystalReceipt>>;
    /// A condition that must stop the venue, such as another sender on this
    /// account, rather than count as a retryable poll failure.
    fn fault(&self) -> Option<ExecutionError> {
        None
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
