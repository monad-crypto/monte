use algo_mm_market_data::nats_auth::redact_nats_url;
use anyhow::{Context, Result, anyhow, bail};
use std::env;

const DEFAULT_BIND_ADDR: &str = "127.0.0.1:8787";
const DEFAULT_NATS_ADDR: &str = "127.0.0.1:4222";
const DEFAULT_SUBJECT: &str = "md.*.*.*";
const DEFAULT_STRATEGY_SUBJECTS: &[&str] = &["strategy.*.status", "strategy.*.log"];
const DEFAULT_BOOK_DEPTH: usize = 50;

/// `Debug` is written out to redact `nats_addr`, which carries the NATS
/// credentials.
#[derive(Clone, PartialEq, Eq)]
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
    /// Optional default query string to redirect bare `/` requests to (for
    /// example, to pre-open specific ladders and charts in a local sandbox).
    pub(crate) default_query: Option<String>,
    pub(crate) show_help: bool,
}

impl std::fmt::Debug for ViewerConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ViewerConfig")
            .field("bind_addr", &self.bind_addr)
            .field("nats_addr", &redact_nats_url(&self.nats_addr))
            .field("nats_label", &self.nats_label)
            .field("subjects", &self.subjects)
            .field("strategy_subjects", &self.strategy_subjects)
            .field("book_depth", &self.book_depth)
            .field("allowed_origins", &self.allowed_origins)
            .field("ui_from_source", &self.ui_from_source)
            .field("read_only", &self.read_only)
            .field("default_query", &self.default_query)
            .field("show_help", &self.show_help)
            .finish()
    }
}

impl ViewerConfig {
    fn set_nats_url(&mut self, url: &str) -> Result<()> {
        self.nats_addr = nats_addr_from_url(url)?;
        self.nats_label = redact_nats_url(url);
        Ok(())
    }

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
            default_query: env::var("LIVE_VIEWER_DEFAULT_QUERY")
                .ok()
                .map(|value| parse_default_query(&value))
                .transpose()?
                .flatten(),
            show_help: false,
        };
        config.set_nats_url(&config.nats_label.clone())?;

        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--bind" => {
                    config.bind_addr = next_arg(&mut args, "--bind")?;
                }
                "--nats-url" | "--nats-addr" => {
                    config.nats_label = next_arg(&mut args, arg.as_str())?;
                    config.set_nats_url(&config.nats_label.clone())?;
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
                "--default-query" => {
                    config.default_query =
                        parse_default_query(&next_arg(&mut args, "--default-query")?)?;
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

/// Credentials stay on the address for `CONNECT`; the label, which the
/// viewer prints and serves to the browser, has them redacted.
fn nats_addr_from_url(value: &str) -> Result<String> {
    if value.trim().is_empty() {
        bail!("NATS address must be non-empty");
    }
    algo_mm_market_data::live_publish::nats_addr_from_url(value)
        .map_err(|error| anyhow!("invalid NATS address {}: {error}", redact_nats_url(value)))
}

fn parse_default_query(value: &str) -> Result<Option<String>> {
    let trimmed = value.trim().trim_start_matches('?');
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.contains('\r') || trimmed.contains('\n') {
        bail!("default query must not contain CR or LF");
    }
    Ok(Some(trimmed.to_owned()))
}

pub(crate) fn usage() -> &'static str {
    "usage: live_viewer [--bind HOST:PORT] [--nats-url nats://HOST:PORT] [--clear-subjects] [--subject SUBJECT] [--clear-strategy-subjects] [--strategy-subject SUBJECT] [--book-depth N] [--allowed-origin ORIGIN] [--ui-from-source] [--read-only] [--default-query QUERY]"
}
