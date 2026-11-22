//! Crystal order entry through the singleton router. No calls target the market
//! implementation directly.
mod abi;
pub mod definition;
mod events;
mod live;
mod rpc;
mod venue;

pub use abi::{CrystalCall, CrystalMarketParams};
pub use events::CrystalEvent;
pub use live::{CrystalLiveSettings, CrystalLiveVenue, spawn_crystal_live_venue};
pub use rpc::{CrystalRpcConfig, CrystalRpcTransport};
pub use venue::CrystalExecutionVenue;

#[cfg(test)]
use crate::evm::transport::ChainLog;
pub use crate::evm::transport::MONAD_CHAIN_ID;
use crate::evm::transport::{ChainReceipt, ChainTransport};
use crate::resting_at_startup::cancel_resting_at_startup;
use algo_mm_execution::{ExecutionError, RejectReason};

pub const DEFAULT_ROUTER: &str = "0x508254c838B2e936B0631440c5C6E3AB3a4a98BD";
pub const MON_USDC_MARKET: &str = "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc";
type Result<T> = std::result::Result<T, ExecutionError>;
fn error(message: impl Into<String>) -> ExecutionError {
    ExecutionError::new(message)
}

/// A request refused before it was sent, for breaking a rule of the venue's.
fn invalid_order(message: impl Into<String>) -> ExecutionError {
    ExecutionError::rejecting(RejectReason::InvalidOrder(message.into()))
}

/// A cancel or replace of an order that is no longer resting.
fn not_live(message: impl Into<String>) -> ExecutionError {
    ExecutionError::rejecting(RejectReason::OrderNotLive(message.into()))
}

impl CrystalExecutionVenue<CrystalRpcTransport> {
    /// Build a venue whose event owner and router are tied to the RPC signer,
    /// after cancelling the orders the account already rests in this market.
    pub fn from_rpc(
        config: CrystalRpcConfig,
        params: CrystalMarketParams,
        deposited_balances: bool,
    ) -> Result<Self> {
        let router = config.router_address.clone();
        let mut transport = rpc::connect(config, &params)?;
        cancel_resting_at_startup(
            &mut rpc::RestingCloids {
                transport: &mut transport,
                market: &params.market_address,
                deposited_balances,
            },
            "Crystal",
        )?;
        let owner = transport.address();
        Self::new(transport, params, router, owner, deposited_balances)
    }
}

#[cfg(test)]
mod tests;
