//! Uniswap v4 live order entry on Monad via `MonteClmmExecutor`.

use crate::clmm::abi::ClmmTarget;
use crate::clmm::live::{
    ClmmLiveSettings, ClmmLiveVenue, ClmmRpcConfig, connect_clmm_venue, spawn_clmm_live_venue,
};
use crate::clmm::venue::{ClmmExecutionVenue, ClmmPoolParams};
use crate::evm::hex::parse_contract_address;
use crate::evm::rpc::JsonRpc;
use crate::evm::transport::{MONAD_CHAIN_ID, RPC_TIMEOUT, RpcTransport};
use crate::univ4::{MONAD_POOL_MANAGER, PoolKey, definition};
use futures_util::FutureExt;
use monte_core::InstrumentId;
use monte_execution::ExecutionError;

pub type Univ4RpcConfig = ClmmRpcConfig;
pub type Univ4LiveSettings = ClmmLiveSettings;
pub type Univ4LiveVenue = ClmmLiveVenue;

/// Read a Uniswap v4 pool's on-chain parameters via `definition::fetch_definition`
/// and build [`ClmmPoolParams`].
pub fn fetch_params(
    rpc_url: &str,
    pool_manager_address: &str,
    key: PoolKey,
    executor_address: &str,
    instrument: InstrumentId,
    range_tick_spacings: u32,
) -> Result<ClmmPoolParams, ExecutionError> {
    let pool_manager = parse_contract_address(pool_manager_address)
        .map_err(|e| ExecutionError::new(e.to_string()))?;
    let executor =
        parse_contract_address(executor_address).map_err(|e| ExecutionError::new(e.to_string()))?;
    let rpc = JsonRpc::new(rpc_url, Some(RPC_TIMEOUT))?;
    // Each view is a blocking call made before its future is built, so the
    // definition resolves on its first poll. Blocking `reqwest` inside a
    // tokio runtime panics, so none is used.
    let call = |to: String, data: Vec<u8>| {
        let res = rpc.eth_call(&to, &data).map_err(|e| e.to_string());
        async move { res }
    };
    let def = definition::fetch_definition(&call, MONAD_CHAIN_ID, pool_manager_address, &key)
        .now_or_never()
        .ok_or_else(|| ExecutionError::new("UNIV4 pool definition did not resolve"))?
        .map_err(ExecutionError::new)?;
    // An inverted pool names `currency1` its base, but execution sizes,
    // prices, and reconciles in `currency0` units. Trading one would size the
    // wrong token, so it is recorded only.
    refuse_inverted(&def, &key)?;
    if def.instrument != instrument.as_str() {
        return Err(ExecutionError::new(format!(
            "UNIV4 pool {} resolves to {}, not configured {instrument}",
            key.id_hex(),
            def.instrument
        )));
    }
    let params = ClmmPoolParams {
        instrument,
        target: ClmmTarget::V4 { pool_manager, key },
        executor,
        base_decimals: def.base_decimals,
        quote_decimals: def.quote_decimals,
        fee_pips: def.fee,
        tick_spacing: def.tick_spacing,
        range_tick_spacings,
    };
    params.validate()?;
    Ok(params)
}

pub fn default_pool_manager() -> &'static str {
    MONAD_POOL_MANAGER
}

/// Order entry trades a pool only when its named base is `currency0`.
pub(crate) fn refuse_inverted(
    def: &definition::MarketDefinition,
    key: &PoolKey,
) -> Result<(), ExecutionError> {
    if def.inverted {
        return Err(ExecutionError::new(format!(
            "UNIV4 pool {} ({}) is inverted: its base is currency1, which order entry does not support",
            key.id_hex(),
            def.instrument
        )));
    }
    Ok(())
}

pub fn connect_univ4(
    config: Univ4RpcConfig,
    params: ClmmPoolParams,
) -> Result<ClmmExecutionVenue<RpcTransport>, ExecutionError> {
    connect_clmm_venue("UNIV4", config, params)
}

pub fn spawn_univ4_live_venue(
    venue: ClmmExecutionVenue<RpcTransport>,
    settings: Univ4LiveSettings,
) -> Result<Univ4LiveVenue, ExecutionError> {
    spawn_clmm_live_venue("UNIV4", "univ4-oe", venue, settings)
}
