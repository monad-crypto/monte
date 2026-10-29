//! Live trading on the shared loop in `live.rs` for venues whose order entry
//! runs on a worker thread: Crystal, Perpl, and HelloTrade.

use super::live::{LiveRunner, LiveRuntime, LiveVenue};
use super::*;
use algo_mm_runtime::venue_position::with_venue_position;
use algo_mm_runtime::worker_venue::{WorkerLiveExecutionVenue, build_worker_live_venue};

/// Build the runtime: the venue's startup checks, its worker thread, and the
/// configured limits around it. The strategy is built after the startup
/// checks, from the position they leave the account holding on a perpetual.
pub(super) fn worker_live_runtime(
    config: &RuntimeConfig,
    sink: RuntimePostTradeSink,
    prod_strategy_id: u64,
) -> Result<LiveRuntime<WorkerLiveExecutionVenue>, CliError> {
    let (venue, grace) = build_worker_live_venue(config)?;
    let config = &with_venue_position(config).map_err(CliError::Live)?;
    let engine = build_strategy_engine_with_prod_strategy_id(
        config,
        &SignalRegistry::with_builtins(),
        prod_strategy_id,
    )?;
    LiveRuntime::new(StrategyRunner::new(engine, venue, sink), config, grace)
}

impl LiveVenue for WorkerLiveExecutionVenue {
    fn venue_label(&self) -> String {
        self.inner().name().to_ascii_lowercase()
    }

    fn gas_spent_mon(&self) -> f64 {
        self.inner().gas_spent().mon()
    }

    /// Nothing to do. These venues report maker fills themselves (Crystal and
    /// Perpl from their own log polling, HelloTrade from execution reports), so
    /// deriving fills from market data as Kuru does would count each twice.
    fn on_market_data_packet(
        _runner: &mut LiveRunner<Self>,
        _packet: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        Ok(Vec::new())
    }
}
