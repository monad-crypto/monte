use algo_mm_config::SignalSamplingConfig;
use algo_mm_core::InstrumentId;
use anyhow::{Context, Result, anyhow, bail};
use std::collections::BTreeMap;
use std::{
    env, fs,
    io::{self, Read},
    path::{Component, Path, PathBuf},
};

const SIGNAL_SAMPLING_ROOT_ENV: &str = "SIGNAL_SAMPLING_ROOT";

pub(crate) fn resolve_output_path(
    cli_output_path: Option<PathBuf>,
    config: &SignalSamplingConfig,
) -> Result<PathBuf> {
    if let Some(output_path) = cli_output_path {
        return Ok(output_path);
    }
    if let Some(output_path) = &config.output_path {
        return Ok(PathBuf::from(output_path));
    }

    let name = config.name.as_deref().context(
        "output_path is required in the spec or as --output-path unless name is provided",
    )?;
    sampling_output_path(name)
}

fn sampling_output_path(name: &str) -> Result<PathBuf> {
    validate_sampling_name(name)?;
    let sampling_root = env::var_os(SIGNAL_SAMPLING_ROOT_ENV).with_context(|| {
        format!("{SIGNAL_SAMPLING_ROOT_ENV} is required when name is provided without output_path")
    })?;
    Ok(PathBuf::from(sampling_root).join(name).join("samples.csv"))
}

fn validate_sampling_name(name: &str) -> Result<()> {
    if name.is_empty() || name.contains('/') || name.contains('\\') {
        bail!("name must be a single directory name");
    }

    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(_)), None) => Ok(()),
        _ => bail!("name must be a single directory name"),
    }
}

pub(crate) fn create_output_parent(output_path: &Path) -> Result<()> {
    if let Some(parent) = output_path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct Args {
    pub(crate) spec_path: Option<PathBuf>,
    pub(crate) output_path: Option<PathBuf>,
    pub(crate) market_data_root: Option<PathBuf>,
    pub(crate) market_data_config: Option<PathBuf>,
    pub(crate) trace_json: bool,
    pub(crate) viewer_instruments: Vec<InstrumentId>,
    pub(crate) book_depth: usize,
    pub(crate) viewer_instrument_depths: BTreeMap<InstrumentId, usize>,
}

impl Args {
    pub(crate) fn parse<I>(mut args: I) -> Result<Self>
    where
        I: Iterator<Item = String>,
    {
        let mut parsed = Self::default();

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--spec" => {
                    parsed.spec_path = Some(PathBuf::from(required_arg(&mut args, "--spec")?))
                }
                "--output-path" => {
                    parsed.output_path =
                        Some(PathBuf::from(required_arg(&mut args, "--output-path")?))
                }
                "--market-data-root" => {
                    parsed.market_data_root = Some(PathBuf::from(required_arg(
                        &mut args,
                        "--market-data-root",
                    )?))
                }
                "--market-data-config" => {
                    parsed.market_data_config = Some(PathBuf::from(required_arg(
                        &mut args,
                        "--market-data-config",
                    )?))
                }
                "--trace-json" => parsed.trace_json = true,
                "--viewer-instrument" => {
                    parsed
                        .viewer_instruments
                        .push(InstrumentId::from(required_arg(
                            &mut args,
                            "--viewer-instrument",
                        )?))
                }
                "--book-depth" => {
                    let value = required_arg(&mut args, "--book-depth")?;
                    parsed.book_depth = value
                        .parse::<usize>()
                        .with_context(|| format!("invalid --book-depth {value}"))?;
                    if parsed.book_depth == 0 {
                        bail!("--book-depth must be positive");
                    }
                }
                "--viewer-instrument-depth" => {
                    let value = required_arg(&mut args, "--viewer-instrument-depth")?;
                    let (instrument, depth) = parse_viewer_instrument_depth(&value)?;
                    parsed.viewer_instrument_depths.insert(instrument, depth);
                }
                "--help" | "-h" => {
                    print_usage();
                    std::process::exit(0);
                }
                other => bail!("unknown argument {other}"),
            }
        }

        if parsed.book_depth == 0 {
            parsed.book_depth = 10;
        }
        Ok(parsed)
    }

    pub(crate) fn read_spec(&self) -> Result<String> {
        if let Some(path) = &self.spec_path {
            return fs::read_to_string(path)
                .with_context(|| format!("failed to read spec {}", path.display()));
        }

        let mut input = String::new();
        io::stdin()
            .read_to_string(&mut input)
            .context("failed to read spec from stdin")?;
        Ok(input)
    }
}

fn parse_viewer_instrument_depth(value: &str) -> Result<(InstrumentId, usize)> {
    let (instrument, depth) = value
        .split_once('=')
        .ok_or_else(|| anyhow!("--viewer-instrument-depth must be INSTRUMENT=DEPTH"))?;
    if instrument.is_empty() {
        bail!("--viewer-instrument-depth instrument must be non-empty");
    }
    let depth = depth
        .parse::<usize>()
        .with_context(|| format!("invalid --viewer-instrument-depth {value}"))?;
    if depth == 0 {
        bail!("--viewer-instrument-depth depth must be positive");
    }
    Ok((InstrumentId::from(instrument), depth))
}

fn required_arg<I>(args: &mut I, flag: &str) -> Result<String>
where
    I: Iterator<Item = String>,
{
    args.next()
        .ok_or_else(|| anyhow!("{flag} requires a value"))
}

fn print_usage() {
    eprintln!(
        "usage: signal_sampling [--spec <PATH>] [--output-path <PATH>] [--market-data-root <PATH>] [--market-data-config <PATH>] [--trace-json [--viewer-instrument <INSTRUMENT>]... [--book-depth <N>] [--viewer-instrument-depth <INSTRUMENT=DEPTH>]...]"
    );
}
