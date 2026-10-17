//! Crystal live trading on the shared loop in `live.rs`.

use super::live::{LiveRunner, LiveRuntime, LiveVenue};
use super::*;
use algo_mm_runtime::crystal::{
    CrystalLiveExecutionVenue, build_crystal_live_venue, crystal_shutdown_grace,
    crystal_venue_config,
};

/// Build the Crystal runtime: market parameters from chain, startup checks on
/// the account, and the off-thread venue behind the configured limits.
pub(super) fn crystal_live_runtime(
    config: &RuntimeConfig,
    sink: RuntimePostTradeSink,
    prod_strategy_id: u64,
) -> Result<LiveRuntime<CrystalLiveExecutionVenue>, CliError> {
    let grace = crystal_shutdown_grace(crystal_venue_config(config)?);
    let engine = build_strategy_engine_with_prod_strategy_id(
        config,
        &SignalRegistry::with_builtins(),
        prod_strategy_id,
    )?;
    let venue = build_crystal_live_venue(config)?;
    LiveRuntime::new(StrategyRunner::new(engine, venue, sink), config, grace)
}

impl LiveVenue for CrystalLiveExecutionVenue {
    const LABEL: &'static str = "crystal-live";

    /// Nothing to do. Crystal's venue reports maker fills from its own log
    /// polling, filtered to our account, so deriving fills from market data as
    /// Kuru does would count each one twice.
    fn on_market_data_packet(
        _runner: &mut LiveRunner<Self>,
        _packet: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        Ok(Vec::new())
    }
}
