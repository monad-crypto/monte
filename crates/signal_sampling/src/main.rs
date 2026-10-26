mod cli;
mod formatting;
mod lookaheads;
mod process;
mod profile;
mod run;
mod samplers;
mod trace;
mod util;

use algo_mm_config::SignalSamplingConfig;
use anyhow::{Context, Result};
use cli::{Args, create_output_parent, resolve_output_path};
use run::HistoricalSignalSamplingRun;
use std::{
    env, fs,
    fs::File,
    io::{BufWriter, Write as _},
};
use trace::HistoricalSignalTraceRun;

const CSV_WRITE_BUFFER_BYTES: usize = 1024 * 1024;

// Replay allocates and frees many small objects, which jemalloc handles much
// faster than glibc's allocator. Set here, not in a library, so the live bot
// keeps the system allocator.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    let args = Args::parse(env::args().skip(1))?;
    let spec_json = args.read_spec()?;
    let config = SignalSamplingConfig::from_json(&spec_json)?;
    let output_path = resolve_output_path(args.output_path, &config)?;
    create_output_parent(&output_path)?;

    if args.trace_json {
        let mut run = HistoricalSignalTraceRun::new(
            config,
            args.market_data_root,
            args.market_data_config,
            args.viewer_instruments,
        )?;
        let output = run.run_json(args.book_depth, args.viewer_instrument_depths)?;
        fs::write(&output_path, output)
            .with_context(|| format!("failed to write {}", output_path.display()))?;
    } else {
        let mut run = HistoricalSignalSamplingRun::new(
            config,
            args.market_data_root,
            args.market_data_config,
        )?;
        let file = File::create(&output_path)
            .with_context(|| format!("failed to create {}", output_path.display()))?;
        let mut writer = BufWriter::with_capacity(CSV_WRITE_BUFFER_BYTES, file);
        run.write_csv(&mut writer)?;
        writer
            .flush()
            .with_context(|| format!("failed to write {}", output_path.display()))?;
        #[cfg(feature = "profiling")]
        if let Some(summary) = run.profiling_summary() {
            eprintln!("{summary}");
        }
    };
    Ok(())
}

#[cfg(test)]
mod tests;
