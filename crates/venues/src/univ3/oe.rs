//! Uniswap v3 live order entry on Monad via `MonteClmmExecutor`.

use crate::clmm::abi::ClmmTarget;
use crate::clmm::live::{
    ClmmLiveSettings, ClmmLiveVenue, ClmmRpcConfig, connect_clmm_venue, spawn_clmm_live_venue,
};
use crate::clmm::venue::{ClmmExecutionVenue, ClmmPoolParams};
use crate::evm::hex::parse_contract_address;
use crate::evm::rpc::JsonRpc;
use crate::evm::transport::{MONAD_CHAIN_ID, RPC_TIMEOUT, RpcTransport};
use crate::univ3::{MONAD_FACTORY, definition};
use monte_core::InstrumentId;
use monte_execution::ExecutionError;

pub type Univ3RpcConfig = ClmmRpcConfig;
pub type Univ3LiveSettings = ClmmLiveSettings;
pub type Univ3LiveVenue = ClmmLiveVenue;

/// Read a Uniswap v3 pool's on-chain parameters via `definition::fetch_definition`
/// and build [`ClmmPoolParams`].
pub fn fetch_params(
    rpc_url: &str,
    pool_address: &str,
    executor_address: &str,
    instrument: InstrumentId,
    range_tick_spacings: u32,
) -> Result<ClmmPoolParams, ExecutionError> {
    let pool = parse_contract_address(pool_address).map_err(|e| ExecutionError::new(e.to_string()))?;
    let executor =
        parse_contract_address(executor_address).map_err(|e| ExecutionError::new(e.to_string()))?;
    let rpc = JsonRpc::new(rpc_url, Some(RPC_TIMEOUT))?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|e| ExecutionError::new(format!("tokio runtime: {e}")))?;
    let call = |to: String, data: Vec<u8>| {
        let res = rpc.eth_call(&to, &data).map_err(|e| e.to_string());
        async move { res }
    };
    let def = rt
        .block_on(definition::fetch_definition(
            &call,
            MONAD_CHAIN_ID,
            MONAD_FACTORY,
            pool_address,
        ))
        .map_err(ExecutionError::new)?;
    if def.instrument != instrument.as_str() {
        return Err(ExecutionError::new(format!(
            "UNIV3 pool {pool_address} resolves to {}, not configured {instrument}",
            def.instrument
        )));
    }
    let params = ClmmPoolParams {
        instrument,
        target: ClmmTarget::V3 { pool },
        executor,
        base_decimals: def.base_decimals,
        quote_decimals: def.quote_decimals,
        fee_pips: def.fee,
        tick_spacing: def.tick_spacing,
        range_tick_spacings,
        inverted: false,
    };
    params.validate()?;
    Ok(params)
}

pub fn connect_univ3(
    config: Univ3RpcConfig,
    params: ClmmPoolParams,
) -> Result<ClmmExecutionVenue<RpcTransport>, ExecutionError> {
    connect_clmm_venue("UNIV3", config, params)
}

pub fn spawn_univ3_live_venue(
    venue: ClmmExecutionVenue<RpcTransport>,
    settings: Univ3LiveSettings,
) -> Result<Univ3LiveVenue, ExecutionError> {
    spawn_clmm_live_venue("UNIV3", "univ3-oe", venue, settings)
}
