//! Perpl order entry for one perpetual, through the exchange contract.
//!
//! Orders are post-only limits and IOCs that open or add to a position on
//! their side (and so reduce or flip the other side's); a replace changes the
//! resting order in place. Each request is one `execOrders` transaction that
//! logs its failure instead of reverting.
mod abi;
pub mod definition;
mod events;
mod live;
mod rpc;
mod venue;

pub use abi::{PerplCall, PerplMarketParams};
pub use live::{PerplLiveSettings, PerplLiveVenue, spawn_perpl_live_venue};
pub use rpc::{PerplMinimumAmounts, PerplRpcConfig, PerplRpcTransport};
pub use venue::PerplExecutionVenue;

use crate::evm::transport::{ChainReceipt, ChainTransport};
use crate::resting_at_startup::cancel_resting_at_startup;
use algo_mm_execution::{ExecutionError, RejectReason};

/// The mainnet exchange, an upgradeable proxy.
pub const DEFAULT_EXCHANGE: &str = "0x34B6552d57a35a1D042CcAe1951BD1C370112a6F";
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

impl PerplExecutionVenue<PerplRpcTransport> {
    /// Build a venue for the RPC signer's exchange account, with orders at
    /// `leverage_hdths` (the leverage in hundredths), after cancelling the
    /// orders the account already rests on this perpetual.
    pub fn from_rpc(
        config: PerplRpcConfig,
        params: PerplMarketParams,
        leverage_hdths: u128,
    ) -> Result<Self> {
        let exchange = config.exchange_address.clone();
        let (mut transport, account_id) = rpc::connect(config, &params)?;
        cancel_resting_at_startup(
            &mut rpc::RestingPerplOrders {
                transport: &mut transport,
                perp_id: params.perp_id,
                account_id,
                leverage_hdths,
            },
            "Perpl",
        )?;
        rpc::check_unlocked(&transport, &exchange)?;
        Self::new(transport, params, exchange, account_id, leverage_hdths)
    }
}

#[cfg(test)]
mod live_tests;
#[cfg(test)]
mod simulate_tests;
#[cfg(test)]
mod tests;
