use anyhow::{Context, Result, anyhow, bail};
use std::env;

const DEFAULT_BIND_ADDR: &str = "127.0.0.1:8787";
const DEFAULT_NATS_ADDR: &str = "127.0.0.1:4222";
const DEFAULT_SUBJECT: &str = "md.*.*.*";
const DEFAULT_STRATEGY_SUBJECTS: &[&str] = &["strategy.*.status", "strategy.*.log"];
const DEFAULT_BOOK_DEPTH: usize = 50;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ViewerConfig {
    pub(crate) bind_addr: String,
    pub(crate) nats_addr: String,
    pub(crate) nats_label: String,
    pub(crate) subjects: Vec<String>,
    pub(crate) strategy_subjects: Vec<String>,
    pub(crate) book_depth: usize,
    pub(crate) allowed_origins: Vec<String>,
    /// Serve the page from the source tree on every load, for UI development.
    pub(crate) ui_from_source: bool,
    /// Refuse strategy control requests, so a viewer on a production NATS
    /// cannot change a live strategy.
    pub(crate) read_only: bool,
    pub(crate) show_help: bool,
}

impl ViewerConfig {
    pub(crate) fn from_env_and_args(args: impl IntoIterator<Item = String>) -> Result<Self> {
        reject_renamed_env()?;
        let mut config = Self {
            bind_addr: env::var("LIVE_VIEWER_BIND")
                .unwrap_or_else(|_| DEFAULT_BIND_ADDR.to_owned()),
            nats_label: env::var("NATS_URL")
                .or_else(|_| env::var("NATS_ADDR"))
                .unwrap_or_else(|_| DEFAULT_NATS_ADDR.to_owned()),
            nats_addr: String::new(),
            subjects: parse_subjects_env().unwrap_or_else(|| vec![DEFAULT_SUBJECT.to_owned()]),
            strategy_subjects: parse_strategy_subjects_env().unwrap_or_else(|| {
                DEFAULT_STRATEGY_SUBJECTS
                    .iter()
                    .map(|subject| (*subject).to_owned())
                    .collect()
            }),
            book_depth: env::var("LIVE_VIEWER_BOOK_DEPTH")
                .ok()
                .map(|value| parse_book_depth(&value))
                .transpose()?
                .unwrap_or(DEFAULT_BOOK_DEPTH),
            allowed_origins: parse_allowed_origins_env().unwrap_or_default(),
            ui_from_source: false,
            read_only: false,
            show_help: false,
        };
        config.nats_addr = nats_addr_from_url(&config.nats_label)?;

        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--bind" => {
                    config.bind_addr = next_arg(&mut args, "--bind")?;
                }
                "--nats-url" | "--nats-addr" => {
                    config.nats_label = next_arg(&mut args, arg.as_str())?;
                    config.nats_addr = nats_addr_from_url(&config.nats_label)?;
                }
                "--subject" => {
                    config.subjects.push(next_arg(&mut args, "--subject")?);
                }
                "--strategy-subject" => {
                    config
                        .strategy_subjects
                        .push(next_arg(&mut args, "--strategy-subject")?);
                }
                "--clear-subjects" => {
                    config.subjects.clear();
                }
                "--clear-strategy-subjects" => {
                    config.strategy_subjects.clear();
                }
                "--book-depth" => {
                    config.book_depth = parse_book_depth(&next_arg(&mut args, "--book-depth")?)?;
                }
                "--allowed-origin" => {
                    config
                        .allowed_origins
                        .push(next_arg(&mut args, "--allowed-origin")?);
                }
                "--ui-from-source" => {
                    config.ui_from_source = true;
                }
                "--read-only" => {
                    config.read_only = true;
                }
                "--help" | "-h" => {
                    config.show_help = true;
                }
                unknown => {
                    bail!("unknown argument {unknown}\n{}", usage());
                }
            }
        }
        if config.subjects.is_empty() && !config.show_help {
            bail!("at least one --subject is required");
        }
        Ok(config)
    }
}

/// The variables were `MARKET_DATA_VIEWER_*` before the viewer was renamed.
/// Ignoring an old one would quietly fall back to a default, such as no
/// allowed origins, so a stale env file fails at startup instead.
fn reject_renamed_env() -> Result<()> {
    if let Some((name, _)) = env::vars().find(|(name, _)| name.starts_with("MARKET_DATA_VIEWER_")) {
        let renamed = name.replacen("MARKET_DATA_VIEWER_", "LIVE_VIEWER_", 1);
        bail!("{name} was renamed to {renamed}");
    }
    Ok(())
}

fn parse_subjects_env() -> Option<Vec<String>> {
    env::var("LIVE_VIEWER_SUBJECTS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>()
        })
        .filter(|items| !items.is_empty())
}

fn parse_strategy_subjects_env() -> Option<Vec<String>> {
    parse_csv_env("LIVE_VIEWER_STRATEGY_SUBJECTS")
}

fn parse_allowed_origins_env() -> Option<Vec<String>> {
    parse_csv_env("LIVE_VIEWER_ALLOWED_ORIGINS")
}

fn parse_csv_env(name: &str) -> Option<Vec<String>> {
    env::var(name)
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>()
        })
        .filter(|items| !items.is_empty())
}

fn next_arg(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String> {
    args.next()
        .ok_or_else(|| anyhow!("{flag} requires a value"))
}

fn parse_book_depth(value: &str) -> Result<usize> {
    let depth = value
        .parse::<usize>()
        .with_context(|| format!("invalid book depth {value}"))?;
    if depth == 0 {
        bail!("book depth must be positive");
    }
    Ok(depth)
}

fn nats_addr_from_url(value: &str) -> Result<String> {
    let raw = value.trim();
    if raw.is_empty() {
        bail!("NATS address must be non-empty");
    }
    let stripped = raw
        .strip_prefix("nats://")
        .or_else(|| raw.strip_prefix("tcp://"))
        .unwrap_or(raw);
    if stripped.starts_with("tls://") {
        bail!("tls:// NATS URLs are not supported by the built-in viewer client");
    }
    let without_path = stripped.split('/').next().unwrap_or(stripped);
    if without_path.is_empty() {
        bail!("NATS address must include host:port");
    }
    Ok(without_path.to_owned())
}

pub(crate) fn usage() -> &'static str {
    "usage: live_viewer [--bind HOST:PORT] [--nats-url nats://HOST:PORT] [--clear-subjects] [--subject SUBJECT] [--clear-strategy-subjects] [--strategy-subject SUBJECT] [--book-depth N] [--allowed-origin ORIGIN] [--ui-from-source] [--read-only]"
}
