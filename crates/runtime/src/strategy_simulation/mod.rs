//! Library entrypoint for the `strategy_simulation` CLI.
//!
//! Downstream crates with custom signals can register them on a
//! [`SignalRegistry`] and call [`run_cli`] from a thin binary wrapper.

mod cli;
mod csv;
mod gas;
mod handler;
mod lookahead;
mod output;
mod profile;
mod records;
mod run;
mod spec;
mod summary;

use anyhow::Result;
use cli::CliArgs;
use monte_signals::SignalRegistry;
use run::run_simulation;
#[cfg(test)]
pub(crate) use run::run_simulation_with_packets;
use spec::SimulationSpec;
#[cfg(test)]
pub(crate) use spec::{ClockSpec, SimulationSpec as InMemorySimulationSpec, SimulatorSpec};
#[cfg(test)]
pub(crate) use summary::SimulationSummary;

/// Run the `strategy_simulation` CLI using the provided [`SignalRegistry`].
///
/// Strategy configs are validated against `registry.validation_registry()`, so
/// any custom signal types registered on `registry` are accepted alongside the
/// built-in signals.
pub fn run_cli(args: impl IntoIterator<Item = String>, registry: &SignalRegistry) -> Result<()> {
    let args = CliArgs::parse(args)?;
    #[cfg(not(feature = "profiling"))]
    if args.profile {
        anyhow::bail!("--profile requires building strategy_simulation with --features profiling");
    }
    let validation = registry.validation_registry();
    let spec = SimulationSpec::from_path_with_registry(&args.config_path, &validation)?;
    let summary = run_simulation(spec, args.profile, registry)?;
    println!("{}", serde_json::to_string(&summary)?);
    Ok(())
}
