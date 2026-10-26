mod cli;
mod csv;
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
use run::run_simulation;
use spec::SimulationSpec;
use std::env;

// Replay allocates and frees many small objects, which jemalloc handles much
// faster than glibc's allocator. Set here, not in a library, so the live bot
// keeps the system allocator.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() -> Result<()> {
    let args = CliArgs::parse(env::args().skip(1))?;
    #[cfg(not(feature = "profiling"))]
    if args.profile {
        anyhow::bail!("--profile requires building strategy_simulation with --features profiling");
    }
    let spec = SimulationSpec::from_path(&args.config_path)?;
    let summary = run_simulation(spec, args.profile)?;
    println!("{}", serde_json::to_string(&summary)?);
    Ok(())
}
